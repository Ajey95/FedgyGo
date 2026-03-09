# Technical Review — Viva Speaking Scripts
## Fog-Based Distributed Task Processing System
### Team Split: Roll 18 | 55 | 56 | 58 | 60

---

> **How to use this file:**
> Each section is a self-contained script. Read your section aloud before the review.
> Lines marked **[SHOW CODE]** mean open that file and point at that exact function.
> Lines marked **[LIKELY Q]** are questions the reviewer will probably ask — answer them naturally.

---

---

# ROLL 18 — Consistent Hashing + Redis Shared Memory Layer

**Your file:** `shared_memory/redis_store.go`
**Your DS concept:** Consistent Hashing (Karger 1997) + Distributed Mutex + Lease-Based Reliable Queue

---

## Opening Statement

> "My contribution is the entire Redis-backed shared memory abstraction — the `RedisStore` in `redis_store.go`. This is the most fundamental file in the shared memory model because everything else — the fog workers, the edge nodes, the leader election — all call into this layer. I mapped OS-level shared memory primitives directly onto Redis data structures. `shm_open` and a shared buffer become a Redis List. `sem_wait` becomes `BLMOVE`. `pthread_mutex_lock` becomes `SET NX` with a TTL."

---

## Consistent Hashing — `GetShardKey`

**[SHOW CODE: `GetShardKey` function]**

> "The first DS algorithm I implemented is Consistent Hashing, from Karger et al. 1997 — the same paper that Dynamo and Cassandra are based on. The problem it solves is write bottleneck. If all three edge nodes push to a single Redis list called `sm:tasks`, you get head-of-line blocking at high load. So instead, I hash the task ID using CRC32, then take modulo 3, and that gives me a shard index — zero, one, or two."

> "The line is: `shardID := crc32.ChecksumIEEE([]byte(taskID)) % numShards`. This is O(1) — no lookup table, no coordination needed between edge nodes. Just compute the hash and write to `sm:tasks:shard-0`, `shard-1`, or `shard-2`. In production Dynamo, this is done on a virtual ring. We simplified it to modulo-3 because we have a fixed number of shards, but the principle is identical."

---

## Reliable Queue — `PopTask` with BLMOVE

**[SHOW CODE: `PopTask` function]**

> "The second algorithm is Lease-Based Reliable Queuing, from Gray and Cheriton 1989. The problem: if you use a plain destructive pop — like BLPOP — and the fog worker crashes after popping but before writing the result, that task is permanently gone from Redis. You lose data. That is the `ErrLostTask` fault we simulate."

> "My solution: instead of BLPOP, I use `BLMOVE`. The call is `BLMove(ctx, shardKey, processingKey, LEFT, RIGHT, 1*time.Second)`. This atomically removes the task from `sm:tasks:shard-X` and simultaneously appends it to `sm:processing:<workerID>`. The task now exists in a private per-worker queue. The worker only deletes it — via `AckTask` — after it successfully writes the result. If the worker crashes, the task stays in `sm:processing` and the leader reclaims it."

---

## Distributed Mutex — `Lock` / `Unlock`

**[SHOW CODE: `Lock` and `TryAcquireLeader` functions]**

> "The third thing I implemented is the distributed mutex using Redis `SET NX`. `NX` means Set if Not eXists — it is an atomic conditional write. If the key already exists, the command fails silently and returns false. This is exactly what `pthread_mutex_trylock` does in POSIX threads, but across different machines. I also give it a TTL — 5 seconds — so if the process holding the lock crashes, the lock expires automatically. That prevents deadlocks, which is why our `ErrDeadlock` fault injection only simulates the symptom rather than actually hanging the process."

> "`TryAcquireLeader` builds leader election on top of this. Any fog worker can call it every 3 seconds. The first one wins the `sm:leader` key. If it already holds the key, it just extends the TTL — that is lease renewal. The leader then runs `ReclaimLostTasks`."

---

## Lost Task Recovery — `ReclaimLostTasks`

**[SHOW CODE: `ReclaimLostTasks` function]**

> "The recovery logic: I SCAN for all keys matching `sm:processing:*`. For each one I extract the worker ID and check whether `sm:worker_heartbeat:<workerID>` exists in Redis. If the heartbeat key is missing — it has a 5-second TTL — that worker is presumed dead. I then LPOP every task from its processing queue and call `PushTask` again, which re-hashes via consistent hashing and puts it back in the correct shard."

---

## Likely Questions

**[LIKELY Q] Why CRC32 and not SHA256 or MD5 for hashing?**
> "CRC32 is a non-cryptographic checksum — it is extremely fast, has good distribution for short strings like task IDs, and is available in Go's standard library. SHA256 would be overkill. We don't need collision resistance here — we just need uniform distribution across 3 shards."

**[LIKELY Q] What happens if you add a 4th shard?**
> "If we change `numShards` from 3 to 4, the hash changes and all existing tasks in the old shards would map differently. That's the limitation of simple modulo hashing vs. a true ring. In production you'd use virtual nodes and move only 1/N of the data — that's the key advantage of consistent hashing on a ring."

**[LIKELY Q] Is Redis actually shared memory?**
> "No — and our report explicitly calls this out. Redis communicates over TCP, so at the network level it is message passing. But architecturally, it behaves like shared memory: multiple processes read and write the same data structure without sending messages to each other. The abstraction we built — RPUSH, BLMOVE, SET NX — maps exactly to shm, sem_wait, and pthread_mutex_lock."

---

---

# ROLL 55 — SM Fog Worker + Reliable Queue Consumer + Leader Election Runtime

**Your files:** `shared_memory/fog_node.go`, `shared_memory/runner.go`
**Your DS concept:** Reliable Queue consumer, ErrLostTask intentional no-ack, Heartbeat daemon, Leader Election daemon

---

## Opening Statement

> "My contribution is the fog worker runtime — `fog_node.go` and `runner.go`. While Roll 18 built the Redis primitives, I built the workers that actually use them. The fog worker is where all the distributed systems algorithms come alive at runtime. It runs three concurrent goroutines: the main BLMOVE polling loop, a heartbeat daemon, and a leader election daemon. All three run simultaneously in the background."

---

## The Main BLMOVE Loop — `Run()`

**[SHOW CODE: `Run()` function, the `if w.store != nil` branch]**

> "When a fog worker starts in Redis mode, it immediately spawns two background goroutines — heartbeat and leader election — then enters the main task loop. The loop calls `w.store.PopTask(30*time.Second, w.ID)`. That 30 seconds is the idle timeout — if no task arrives for 30 seconds, the worker concludes the queue is empty and exits cleanly. Each iteration of the inner shard polling uses a 1-second window per shard, so the worker cycles through all 3 shards plus the legacy queue every 4 seconds in the worst case."

---

## ErrLostTask — Intentional No-Ack

**[SHOW CODE: `processTaskRedis` — the `ErrLostTask` branch]**

> "This is the most important behaviour I implemented. When the fault injector returns `ErrLostTask`, I do NOT call `AckTask`. I just return. That is intentional. This simulates a worker process crashing mid-computation — the task is still sitting in `sm:processing:<workerID>` in Redis. The key point is: with BLMOVE, the task is not lost. It survives in the processing queue. When the heartbeat key expires after 5 seconds, the leader will find it and reclaim it. Without BLMOVE — with the old BLPOP — that task would have been destroyed at the moment of pop, and no recovery would be possible."

---

## Heartbeat Daemon — `startHeartbeat()`

**[SHOW CODE: `startHeartbeat()` function]**

> "Every 2 seconds, this daemon calls `store.Heartbeat(w.ID)`, which writes `sm:worker_heartbeat:<id>` with a 5-second TTL into Redis. Why 2 seconds interval with a 5-second TTL? Because we want at least 2 successful heartbeats to arrive before the key expires. If the process hangs or dies, the key expires after 5 seconds, and the leader detects this within its next 3-second cycle. So worst case, a dead worker is detected within 8 seconds — 5s TTL expiry + 3s leader cycle."

---

## Leader Election Daemon — `startLeaderElection()`

**[SHOW CODE: `startLeaderElection()` function]**

> "Every 3 seconds, every fog worker calls `TryAcquireLeader`. Only one of them can hold the `sm:leader` key at a time — SET NX is atomic, so there is no race condition. Whoever wins becomes the leader. The leader then calls `ReclaimLostTasks`, which scans all `sm:processing:*` queues and checks whether the corresponding heartbeat key exists. If not, the worker is dead and its tasks are reclaimed. If several workers are alive and one crashes, the remaining workers will compete for the leader role every 3 seconds and the new leader will recover the orphaned tasks within one polling cycle."

---

## Runner — Mode Selection

**[SHOW CODE: `Run()` in runner.go, the Redis vs local fallback]**

> "The runner in `runner.go` handles mode selection. It first tries to connect to Redis. If the connection succeeds, it uses Redis distributed mode. If Redis is not reachable, it falls back to in-process goroutine mode — edge nodes send tasks through a Go buffered channel and fog workers read from it. This is important for demonstrations on a single machine without Redis."

---

## Likely Questions

**[LIKELY Q] What is the difference between local mode and Redis mode in fog_node.go?**
> "In local mode, the fog worker reads from a Go channel `taskCh`. The channel is a Go runtime construct — tasks never leave the process. In Redis mode, the worker calls BLMOVE over TCP to a Redis server, which could be on a different physical machine. The processing logic — `processTaskLocal` vs `processTaskRedis` — is identical except for how the result is stored and whether AckTask is called."

**[LIKELY Q] What happens if two leaders both try to reclaim the same task simultaneously?**
> "It cannot happen. Only one worker can hold the `sm:leader` key at a time — SET NX is atomic at the Redis server. Even if two workers call SET NX at the exact same millisecond, Redis processes commands sequentially. One wins, one gets false. The leader is the only one running `ReclaimLostTasks`."

**[LIKELY Q] Why 30 seconds for the worker idle timeout?**
> "We set 30 seconds because edge nodes can take time to push all their tasks, especially at high task counts. If the idle timeout is too short — like our original 2 seconds — workers exit before tasks arrive. 30 seconds is conservative and ensures no premature exit."

---

---

# ROLL 56 — Vector Clocks + Both Edge Node Producers

**Your files:** `common/vector_clock.go`, `message_passing/edge_node.go`, `shared_memory/edge_node.go`
**Your DS concept:** Fidge/Mattern Vector Clocks (1988), happens-before partial order, SEND rule, at-least-once retry

---

## Opening Statement

> "My contribution covers the vector clock implementation and both edge node producers — shared memory and message passing. The vector clock is the academic core of the message passing model. It solves a fundamental problem in distributed systems: without a shared clock, you cannot tell whether two events are causally related or concurrent. Lamport timestamps tell you ordering, but not causality. Vector clocks give you the full picture."

---

## Vector Clock Algorithm — `vector_clock.go`

**[SHOW CODE: `Increment`, `Merge`, `HappenedBefore` functions]**

> "The `VectorClock` struct holds a map of node ID to integer counter. There are two rules from Fidge and Mattern's 1988 paper. The SEND rule: before a node sends a message, it increments its own counter — `vc.clocks[nodeID]++`. The RECEIVE rule: when a node receives a message, it takes the element-wise maximum of its own clock and the received clock, then increments its own counter. The element-wise maximum merges the knowledge of both nodes."

> "`HappenedBefore(a, b)` returns true if event A causally preceded event B. The condition is: for every node key K, `a[K] <= b[K]`, and at least one is strictly less. If `a[K] > b[K]` for any K, then A did not happen before B. If neither `a <= b` nor `b <= a`, then the events are concurrent — neither caused the other."

---

## SEND Rule in Action — `message_passing/edge_node.go`

**[SHOW CODE: `Run()` function in mp/edge_node.go — the vc.Increment and task.VC = lines]**

> "In the message passing edge node, every task carries a vector clock. Before sending task `i`, I call `e.vc.Increment(e.ID)` — that's the SEND rule. Then I do `task.VC = e.vc.Copy()` to attach a deep copy of the clock to the task payload. The task is then POSTed as JSON to the fog server. The fog server receives it, calls `Merge` — that's the RECEIVE rule — and the vector clock state propagates through the system."

---

## At-Least-Once Delivery — `sendTask` with exponential backoff

**[SHOW CODE: `sendTask` function — the retry loop]**

> "The edge node uses exponential backoff retry — up to 5 attempts. On first failure, wait 50ms. Then 100ms, 200ms, 400ms, 800ms. This implements at-least-once delivery semantics — if the fog is temporarily overloaded or restarting, the task is retried rather than dropped. This is why the aggregator's deduplication is necessary — a task could be delivered more than once if an early attempt succeeded but the edge did not receive the acknowledgement."

---

## Shared Memory Edge Node — `shared_memory/edge_node.go`

**[SHOW CODE: `Run()` in sm/edge_node.go — the PushTask call]**

> "The shared memory edge node is simpler. It calls `store.PushTask(task)`, which computes `GetShardKey` and does RPUSH into the correct shard. The edge node does not manage vector clocks because the shared memory model doesn't need them — all communication goes through a single shared Redis store, so causal ordering is implicitly provided by Redis's sequential command processing."

---

## Likely Questions

**[LIKELY Q] What is the difference between Lamport timestamps and Vector Clocks?**
> "Lamport timestamps give you a total order — if A happened before B, then `L(A) < L(B)`. But the inverse is not true — if `L(A) < L(B)`, A does not necessarily happen before B. Vector Clocks give you the inverse too. If `VC(A) < VC(B)`, then A causally preceded B. And if neither dominates, events are concurrent. Vector clocks capture causality; Lamport timestamps only give you ordering."

**[LIKELY Q] Why do we need causal ordering in this system?**
> "In our system, an edge node sends a task, a fog worker processes it and sends the result, and the aggregator collects it. If we're debugging a failure, we need to know: was the result written before or after the task was submitted? With vector clocks, we can look at the VC attached to each event and determine the causal chain — who sent what, when, and in what order relative to other events."

**[LIKELY Q] What does `Copy()` return and why is it necessary?**
> "It returns a deep copy of the internal `clocks` map. Maps in Go are reference types — if we pass a reference, the receiver can mutate our internal state. We deep-copy so that the clock attached to the task payload is frozen at the moment of sending. Any future increments on the edge node don't affect the already-sent task's clock."

---

---

# ROLL 58 — Failure Detector + MP Aggregator (Dedup + VC Receive + DS Report)

**Your files:** `common/heartbeat.go`, `message_passing/aggregator_server.go`
**Your DS concept:** Chandra-Toueg Failure Detector (JACM 1996), SUSPECT/RECOVER state machine, Idempotent deduplication

---

## Opening Statement

> "My contribution covers two things that are inseparable in the message passing model: the failure detector and the aggregator server. The aggregator is where three major distributed systems mechanisms converge — Chandra-Toueg failure detection, idempotent deduplication for exactly-once semantics, and the Vector Clock receive rule. Every single result that arrives in the system passes through the aggregator's `/result` handler."

---

## Failure Detector — `heartbeat.go`

**[SHOW CODE: `FailureDetector` struct, `RecordHeartbeat`, `CheckNodes`]**

> "Our failure detector is based on Chandra and Toueg's 1996 JACM paper — the paper that formally proved you cannot solve consensus in an eventually synchronous system without failure detectors. Their model defines properties like eventually perfect and eventually strong. We implement a timeout-based detector, which is eventually perfect — it may temporarily suspect alive nodes, but eventually stops doing so if the network stabilises."

> "`RecordHeartbeat` stores `time.Now()` as the `LastSeen` time and clears the `Suspected` flag if it was set — that transition is logged as a RECOVER event. `CheckNodes` runs every second in a background goroutine. It checks whether `time.Since(ns.LastSeen) > SuspectTimeout`. Our timeout is 6 seconds — that's 3 missed heartbeats at 2-second intervals. If the threshold is crossed, the node is marked SUSPECT and a SUSPECT event is logged."

---

## Aggregator — Idempotent Deduplication

**[SHOW CODE: `handleResult` — the `a.seen[result.TaskID]` check]**

> "Because the edge nodes use at-least-once retry, the fog can receive the same task more than once and deliver the same result more than once. Without deduplication, the aggregator would double-count tasks and produce incorrect metrics. My solution is a `seen` map keyed on `TaskID`. The map acts as a set of processed task IDs. When a result arrives, I check `a.seen[result.TaskID]` first — if true, it's a duplicate. I increment `dupCount`, respond with `{status: duplicate}` and return without storing. Only novel task IDs proceed to be stored."

---

## Aggregator — Vector Clock Receive Rule

**[SHOW CODE: `handleResult` — the `a.vc.Merge` lines]**

> "After dedup, I apply the Vector Clock RECEIVE rule: `a.vc.Merge(result.VC, aggregator)`. This takes the element-wise max of the aggregator's own VC and the VC embedded in the incoming result, then increments the aggregator's own counter. I then do `aggVC := a.vc.Copy()` and attach that merged VC back onto the result before appending it to the results slice. Finally, I log a string like `task=mp-edge-0-task-0  vc={e0:1, f8081:3, agg:7}` — that log is the causal trace of the entire system."

---

## Aggregator — DS Report

**[SHOW CODE: `DsReport()` function (or description if not fully visible)]**

> "On shutdown, `DsReport()` prints three sections: the Vector Clock causal ordering log — every task's VC trace — the Failure Detector event log — every SUSPECT and RECOVER event — and the deduplication summary — how many duplicate results were dropped. This is the empirical evidence that all three distributed systems mechanisms functioned correctly during the run."

---

## Heartbeat Integration

**[SHOW CODE: `handleHeartbeat` and the Start() goroutine calling fd.CheckNodes()]**

> "The aggregator exposes a `/heartbeat` HTTP endpoint. The fog server posts to it every 2 seconds with a `HeartbeatMsg` containing its node ID and tasks-processed count. My `/heartbeat` handler decodes it and calls `fd.RecordHeartbeat`. Meanwhile, a separate goroutine in `Start()` calls `fd.CheckNodes()` every second. These two goroutines run concurrently and are synchronised by a `sync.RWMutex` inside `FailureDetector`."

---

## Likely Questions

**[LIKELY Q] What is the difference between a perfect failure detector and an eventually perfect one?**
> "A perfect failure detector never makes mistakes — it never suspects an alive node and never misses a dead one. That's impossible in an asynchronous network. An eventually perfect detector may temporarily suspect alive nodes when the network is slow, but eventually the suspicion is cleared if the node is actually alive. Our detector is eventually perfect — if a fog is under load and misses heartbeats, it gets suspected, then recovers when heartbeats resume."

**[LIKELY Q] Why is the SuspectTimeout 6 seconds?**
> "Heartbeats are sent every 2 seconds. We want to tolerate at least 2 missed heartbeats before suspecting — one could just be a slow network. So 3 missed heartbeats × 2 seconds = 6 seconds. Below that threshold you'd get false positives on any network hiccup."

**[LIKELY Q] Why is the `seen` map keyed on TaskID and not on the result itself?**
> "TaskID is the idempotency key — it uniquely identifies the unit of work. Even if the result content changes between retries due to non-determinism, we still want to deduplicate by which task was processed. Using the full result as a key would miss duplicates where the result varies slightly."

---

---

# ROLL 60 — Fault Injection Framework + MP Fog Server + MP Runner + SM Aggregator

**Your files:** `common/fault_schedule.go`, `message_passing/fog_server.go`, `message_passing/runner.go`, `shared_memory/aggregator.go`
**Your DS concept:** Probabilistic fault injection, VC RECEIVE rule at fog, heartbeat sender, MP orchestration

---

## Opening Statement

> "My contribution ties together four core components. The fault injection framework — which is the backbone of all fault simulation in both models. The message passing fog server — which is the processing hub of the entire MP pipeline and where the Vector Clock RECEIVE rule is applied at the fog level. The MP runner — which orchestrates and sequences all MP components. And the shared memory aggregator — which collects and computes metrics from Redis."

---

## Fault Injection — `fault_schedule.go`

**[SHOW CODE: `FaultSchedule`, `NewSharedMemoryFaultSchedule`, `NewMessagePassingFaultSchedule`, `Next()`]**

> "The `FaultSchedule` is a thread-safe probabilistic fault injector. It holds a `rate` — our default is 0.15, meaning 15% probability — a random number generator seeded from the current nanosecond timestamp, and a `schedule` slice of error type strings. The two models have different fault types. Shared memory faults are: Race Condition, Deadlock, Data Corruption, and Lost Task. Message passing faults are: Message Delivery Failure, Message Timeout, Malformed Message, and Result Delivery Failure."

> "The `Next()` method is called by every fog worker before processing each task. It calls `rng.Float64()` — a uniform random value between 0 and 1. If that value is less than the configured rate, a fault is injected. The fault type is chosen by `rng.Intn(len(schedule))` — uniformly random from the schedule. This is thread-safe because of the `sync.Mutex` protecting the RNG — multiple fog workers call `Next()` concurrently."

> "Why probabilistic rather than deterministic? Because we want to simulate the unpredictability of real distributed system failures. A deterministic fault every N tasks would be too predictable and would not exercise the recovery mechanisms under realistic conditions."

---

## MP Fog Server — Vector Clock RECEIVE + Heartbeat Sender

**[SHOW CODE: `fog_server.go` — `handleTask`, the `f.vc.Merge` line, and the heartbeat goroutine in `Start()`]**

> "The MP fog server has two concurrent responsibilities. First, it handles incoming tasks from edge nodes at the `/task` endpoint. When a task arrives, I decode it, apply the Vector Clock RECEIVE rule — `f.vc.Merge(task.VC, f.nodeID)` — and enqueue the task into `taskCh`. The worker pool goroutines pick up tasks from the channel and process them. This decoupling prevents the HTTP handler from blocking on computation."

> "Second, in `Start()`, I launch a dedicated heartbeat goroutine that fires every 2 seconds. It constructs a `HeartbeatMsg` with the fog's node ID and current `tasksProcessed` count, marshals it to JSON, and POSTs it to the aggregator's `/heartbeat` endpoint. This is the liveness signal that feeds Roll 58's failure detector. Without this goroutine, the aggregator would immediately suspect the fog as dead."

---

## Fault Handling in MP Fog

**[SHOW CODE: `runWorker` in fog_server.go — the `faults.Next()` branch]**

> "Inside each worker goroutine, before computing the task, I call `w.faults.Next()`. If a fault is injected, I set `result.HasError = true` and assign the fault type. The four MP faults simulate: message delivery failure means the result never reaches the aggregator; timeout means the HTTP POST blocks past the client timeout; malformed message means the JSON payload is corrupted; result delivery failure means the fog cannot reach the aggregator's `/result` endpoint. These are realistic failure modes in any HTTP-based distributed system."

---

## MP Runner — Orchestration

**[SHOW CODE: `runner.go` in message_passing — startup sequence]**

> "The MP runner handles the sequencing problem — you cannot start edge nodes before the fog server is listening, and you cannot start the fog before the aggregator is ready. My runner starts the aggregator first, waits for it to be healthy via the `/health` endpoint, then starts the fog server, waits for it to be healthy, then starts edge node goroutines. This avoids connection refused errors at startup. After all edge nodes finish sending, the runner waits for the fog to drain its task channel, then signals the aggregator to shut down and compute the final report."

---

## SM Aggregator — `shared_memory/aggregator.go`

**[SHOW CODE: `Aggregate()` function]**

> "The shared memory aggregator collects all results from `store.GetAllResults()` — which does a Redis `LRANGE sm:results 0 -1` — and computes the metrics. It does a per-type breakdown: for each task type — square, factorial, prime, sort, max, min, hash, matrix, prime_gen — it counts how many were processed and how many had errors. This is useful for verifying that the consistent hashing distributed tasks fairly across shards and that no task type was disproportionately affected by faults."

---

## Likely Questions

**[LIKELY Q] Why does the fault injector use `time.Now().UnixNano()` as the seed?**
> "We want different fault patterns on every run to simulate the non-determinism of real distributed failures. If we used a fixed seed, the same tasks would always fail, which would not be a valid test. `UnixNano()` gives us a unique seed per process start."

**[LIKELY Q] Why separate fault schedules for shared memory and message passing?**
> "Because the failure modes are architecturally different. In shared memory, failures manifest as race conditions on the shared queue, deadlocks on mutexes, data corruption in the shared buffer, or lost tasks during transfer. In message passing, failures manifest as network-level failures — dropped packets, timeouts, malformed payloads. Using model-specific fault sets makes the simulation realistic and the comparison meaningful."

**[LIKELY Q] What is the task channel in fog_server.go and why is it buffered?**
> "The `taskCh` is a Go buffered channel sized to `cfg.TotalTasks()`. HTTP handlers enqueue incoming tasks into it, and worker goroutines read from it. Buffering it to the total task count means the HTTP handler never blocks — it can accept all incoming tasks immediately even if workers are slower. Without buffering, the handler would block on each enqueue, causing HTTP timeout on the edge node side."

---

---

## Quick Reference — Who Owns What

| Roll | Core Files | Key Algorithm |
|------|-----------|---------------|
| 18 | `sm/redis_store.go` | Consistent Hashing (CRC32), BLMOVE Reliable Queue, SET NX Mutex, Leader Election |
| 55 | `sm/fog_node.go`, `sm/runner.go` | BLMOVE consumer loop, ErrLostTask no-ack, Heartbeat daemon, Leader daemon |
| 56 | `common/vector_clock.go`, `mp/edge_node.go`, `sm/edge_node.go` | Fidge/Mattern VC, Increment/Merge/HappenedBefore, SEND rule, at-least-once retry |
| 58 | `common/heartbeat.go`, `mp/aggregator_server.go` | Chandra-Toueg FD, SUSPECT/RECOVER, Idempotent dedup, VC RECEIVE at aggregator |
| 60 | `common/fault_schedule.go`, `mp/fog_server.go`, `mp/runner.go`, `sm/aggregator.go` | Probabilistic fault injection, VC RECEIVE at fog, heartbeat sender, MP orchestration |
