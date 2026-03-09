# Fog-Based Distributed Task Processing System

A Go implementation of a **Fog/Edge Computing** distributed task processing system that demonstrates and compares two interprocess communication models:

| Model            | Communication     | Synchronization    |
|-----------------|-------------------|--------------------|
| Shared Memory   | Buffered Channels | `sync.Mutex` / WaitGroup |
| Message Passing | HTTP REST API     | HTTP protocol      |

---

## Prerequisites

- **Go 1.21+** — [Download here](https://go.dev/dl/)
- Verify: `go version`

---

## Project Structure

```
DS_PROJECT/
├── main.go                          # CLI entry point
├── go.mod
├── README.md
├── common/
│   ├── task.go                      # Task & Result types
│   ├── processor.go                 # Task execution logic (shared by both models)
│   ├── metrics.go                   # Metrics computation & reporting
│   ├── logger.go                    # Color-coded logger
│   └── processor_test.go            # Unit tests
├── config/
│   └── config.go                    # Runtime configuration
├── shared_memory/
│   ├── edge_node.go                 # Generates tasks → buffered channel
│   ├── fog_node.go                  # Worker goroutines, reads from channel
│   ├── aggregator.go                # Reads results, computes metrics
│   └── runner.go                    # Wires everything together
└── message_passing/
    ├── edge_node.go                 # Sends tasks via HTTP POST
    ├── fog_server.go                # HTTP server + internal worker pool
    ├── aggregator_server.go         # HTTP server, collects results
    └── runner.go                    # Orchestrates startup & shutdown
```

---

## How to Run

### 1. Go to the project directory

```bash
cd DS_PROJECT
```

### 2. Run both models (default — recommended)

```bash
go run main.go
```

This runs the **Shared Memory** model first, then the **Message Passing** model, and prints a **side-by-side comparison table**.

---

### 3. Run individual models

```bash
# Shared Memory model only
go run main.go -model=shared

# Message Passing model only
go run main.go -model=message
```

---

### 4. Available CLI flags

| Flag          | Default | Description                                      |
|---------------|---------|--------------------------------------------------|
| `-model`      | `both`  | `shared`, `message`, or `both`                   |
| `-edges`      | `3`     | Number of edge nodes                             |
| `-workers`    | `5`     | Number of fog worker goroutines                  |
| `-tasks`      | `10`    | Tasks generated per edge node                    |
| `-fog-port`   | `8081`  | Fog server HTTP port (message passing only)      |
| `-agg-port`   | `8082`  | Aggregator HTTP port (message passing only)      |
| `-verbose`    | `false` | Enable detailed per-task logging                 |

**Example with custom parameters:**
```bash
go run main.go -model=both -edges=5 -workers=8 -tasks=20 -verbose
```

---

### 5. Run unit tests

```bash
go test ./...
```

**With race detector (catches concurrency bugs):**
```bash
go test -race ./...
```

**With verbose output:**
```bash
go test -v ./common/...
```

---

### 6. Build a standalone binary

```bash
go build -o ds_project.exe .
```

Then run:
```bash
./ds_project.exe -model=both
```

---

## Task Types Supported

| Task       | Input       | Computation                        |
|------------|-------------|------------------------------------|
| `square`   | integer     | n²                                 |
| `factorial`| integer     | n! (0–20 exact; >20 returns error) |
| `prime`    | integer     | Miller-style primality check       |
| `sort`     | int list    | Sorted list (ascending)            |
| `max`      | int list    | Maximum value                      |
| `min`      | int list    | Minimum value                      |

---

## Edge Cases Handled

- **Negative factorial / prime** → returned as task error (no crash)
- **Factorial overflow (n > 20)** → error result, not infinity
- **Square overflow** → error result
- **Empty list for sort/max/min** → error result
- **Worker panic** → recovered via `defer recover()`, logged as error
- **Fog server not ready** → edge nodes retry with **exponential backoff**
- **Task queue full** → HTTP 503 returned; edge node retries
- **Zero tasks configured** → graceful zero-metric report
- **Concurrent result writes** → mutex-protected (no data races)
- **HTTP server timeout** → `ReadTimeout`/`WriteTimeout` set on all servers

---

## Performance Metrics Reported

Each model prints:
- Total tasks submitted / completed / errors
- Error rate (%)
- Average processing time
- Average / Min / Max latency (end-to-end from task creation)
- Throughput (tasks/second)
- Wall clock time

When running `--model=both`, a **side-by-side comparison table** is printed at the end.

---

## Architecture Diagrams

### Shared Memory Model
```
Edge-0 ──┐
Edge-1 ──┼──► [Buffered Chan Task] ──► FogWorker-0 ──┐
Edge-2 ──┘                                            │ (mutex-protected)
          FogWorker-1 ──► FogWorker-2 ──► ... ───────► [Results Slice]
                                                              │
                                                        Aggregator
                                                        (reads slice)
```

### Message Passing Model
```
Edge-0 ──HTTP POST──┐
Edge-1 ──HTTP POST──┼──► [Fog HTTP Server :8081]
Edge-2 ──HTTP POST──┘          │
                          Internal Chan
                               │
                     FogWorker-0..N
                               │
                         HTTP POST result
                               │
                    [Aggregator HTTP Server :8082]
                               │
                         Metrics Report
```

---

## 🌐 Running Across Multiple Laptops (WiFi / Hotspot)

All laptops must be on the **same WiFi or hotspot**.

> **Replace `A_IP`, `B_IP` with the actual IPv4 address shown by `ipconfig` → WiFi adapter.**

> ⚠️ **PowerShell quirk**: When passing IP addresses as flags, **quote each flag**:
> `"-agg-host=10.50.105.145"` ← correct ✅
> `-agg-host=10.50.105.145` ← PowerShell strips to `10` ❌

---

### Step 0 — Firewall (run once on EACH laptop as Admin)

```powershell
netsh advfirewall firewall add rule name="DS-Fog"   protocol=TCP dir=in action=allow localport=8081
netsh advfirewall firewall add rule name="DS-Agg"   protocol=TCP dir=in action=allow localport=8082
netsh advfirewall firewall add rule name="DS-Redis"  protocol=TCP dir=in action=allow localport=6379
```

---

## 📡 Model 1 — Message Passing (HTTP)

**Run in this order: Aggregator first → Fog → Edge.**

**Laptop A — Aggregator** (no IP needed, just runs locally):
```powershell
go run main.go -role=aggregator -model=message
```

**Laptop B — Fog Server** (replace `A_IP` with Laptop A's IP):
```powershell
go run main.go -role=fog -model=message "-agg-host=A_IP"
```

**Laptop C — Edge Nodes** (replace `B_IP` with Laptop B's IP):
```powershell
go run main.go -role=edge -model=message "-fog-host=B_IP" -edges=3 -tasks=20
```

After Edge finishes → press **Ctrl+C on Laptop A** to print the final metrics report.

---

## 🗄️ Model 2 — Shared Memory (Redis)

**Laptop A runs Redis** (acts as shared memory for all machines):

```powershell
# Start Redis on Laptop A first
docker run -p 6379:6379 redis
```

**Laptop A — Fog Workers** (reads from Redis):
```powershell
go run main.go -role=fog -model=shared -redis=localhost:6379 -workers=5
```

**Laptop B — Edge Nodes** (replace `A_IP` with Laptop A's IP):
```powershell
go run main.go -role=edge -model=shared "-redis=A_IP:6379" -edges=3 -tasks=20
```

**After Edge finishes + Fog auto-exits → Laptop A — Aggregator** (reads all results from Redis):
```powershell
go run main.go -role=aggregator -model=shared -redis=localhost:6379
```
Press **Ctrl+C immediately** after starting aggregator — it reads Redis and prints the final report.

> **2-laptop version**: Run Redis + Fog + Aggregator on Laptop A. Run Edge on Laptop B.

---

### Architecture Diagrams

#### Message Passing (HTTP)
```
Laptop C (Edge)
  └─ HTTP POST /task ──► Laptop B :8081 (Fog)
                              └─ HTTP POST /result ──► Laptop A :8082 (Aggregator)
```

#### Shared Memory (Redis)
```
                    Laptop A — Redis :6379
                    ┌─────────────────────┐
                    │  sm:tasks  (List)   │ ← RPUSH by Edge
                    │  sm:results (List)  │ → LRANGE by Aggregator
                    └─────────────────────┘
                          ▲ RPUSH        ▼ BLMOVE
                     Laptop B (Edge)   Laptop A (Fog Workers)
```

