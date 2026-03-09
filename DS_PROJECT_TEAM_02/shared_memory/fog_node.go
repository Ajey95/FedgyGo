package shared_memory

import (
	"ds_project/common"
	"ds_project/config"
	"fmt"
	"sync"
	"time"
)

// FogWorker reads tasks from the shared queue, processes them,
// and writes results to the shared result store.
//
// Local mode  → reads from Go channel, writes to mutex-protected slice.
// Redis mode  → BLMOVEs from Redis "sm:tasks", RPUSHes to "sm:results".
type FogWorker struct {
	ID     string
	cfg    *config.Config
	log    *common.Logger
	faults *common.FaultSchedule

	// local mode fields
	taskCh    <-chan common.Task
	results   *[]common.Result
	resultsMu *sync.Mutex
	wg        *sync.WaitGroup

	// redis mode (nil in local mode)
	store *RedisStore
}

// NewFogWorker creates a fog worker for in-process (local) mode.
func NewFogWorker(id int, cfg *config.Config, taskCh <-chan common.Task,
	results *[]common.Result, mu *sync.Mutex, wg *sync.WaitGroup,
	faults *common.FaultSchedule) *FogWorker {
	return &FogWorker{
		ID:        fmt.Sprintf("fog-worker-%d", id),
		cfg:       cfg,
		log:       common.NewLogger(fmt.Sprintf("Fog-%d", id), "green"),
		taskCh:    taskCh,
		results:   results,
		resultsMu: mu,
		wg:        wg,
		faults:    faults,
	}
}

// NewFogWorkerRedis creates a fog worker that uses Redis as shared memory.
func NewFogWorkerRedis(id int, cfg *config.Config, store *RedisStore,
	faults *common.FaultSchedule) *FogWorker {
	return &FogWorker{
		ID:     fmt.Sprintf("fog-worker-%d", id),
		cfg:    cfg,
		log:    common.NewLogger(fmt.Sprintf("Fog-%d", id), "green"),
		store:  store,
		faults: faults,
	}
}

// Run continuously reads from the task queue until it is drained or closed.
func (w *FogWorker) Run() {
	w.log.Info("Worker started — listening for tasks")

	if w.store != nil {
		// Start background daemon for worker heartbeat
		go w.startHeartbeat()

		// Start background daemon for Leader Election & Lost Task Reclaimer
		go w.startLeaderElection()

		// ── Redis mode: BLMOVE loop ─────────────────────────────────────────
		// BLMOVE blocks (like sem_wait) until a task is available or timeout.
		// Workers stop when there's nothing left to pop for a full timeout duration.
		for {
			task, shard, ok := w.store.PopTask(30*time.Second, w.ID)
			if !ok {
				// No task for 30s — queue is empty, worker is done
				break
			}
			w.log.Debug("Popped %s from %s", task.ID, shard)
			w.processTaskRedis(task)
		}
	} else {
		// ── Local mode: channel range ───────────────────────────────────────
		for task := range w.taskCh {
			w.processTaskLocal(task)
		}
	}
	w.log.Info("Worker stopped")
}

// startHeartbeat periodically pings Redis to indicate this worker is alive.
func (w *FogWorker) startHeartbeat() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		w.store.Heartbeat(w.ID)
		<-ticker.C
	}
}

// startLeaderElection periodically attempts to become the Leader.
// If it succeeds, it runs the Lost Task Reclaimer.
func (w *FogWorker) startLeaderElection() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		if w.store.TryAcquireLeader(w.ID) {
			reclaimed := w.store.ReclaimLostTasks(w.ID)
			if reclaimed > 0 {
				w.log.Success("LEADER %s: Successfully reclaimed %d lost tasks!", w.ID, reclaimed)
			}
		}
		<-ticker.C
	}
}

// processTaskLocal handles a task in local (in-process) channel mode.
func (w *FogWorker) processTaskLocal(task common.Task) {
	defer w.wg.Done()

	result := common.Result{
		TaskID:      task.ID,
		TaskType:    task.Type,
		IntPayload:  task.IntPayload,
		ListPayload: task.ListPayload,
		ProcessedBy: w.ID,
		StartTime:   time.Now(),
	}

	// Panic recovery
	defer func() {
		if r := recover(); r != nil {
			result.EndTime = time.Now()
			result.Duration = result.EndTime.Sub(result.StartTime)
			result.Latency = result.EndTime.Sub(task.CreatedAt)
			result.HasError = true
			result.ErrorType = common.ErrRaceCondition
			result.ErrorMessage = fmt.Sprintf("PANIC recovered: %v", r)
			w.log.Error("PANIC recovered processing task %s: %v", task.ID, r)
			w.storeLocal(result)
		}
	}()

	// Probabilistic fault injection
	if errType, inject := w.faults.Next(); inject {
		if errType == common.ErrLostTask {
			w.log.Error("[FAULT] Lost Task Error: worker dies before writing result")
			return
		}
		result.HasError = true
		result.ErrorType = errType
		switch errType {
		case common.ErrRaceCondition:
			result.ErrorMessage = "concurrent unsynchronized access to the shared queue"
		case common.ErrDeadlock:
			result.ErrorMessage = "worker crashes while holding a Lock, freezing all other workers"
		case common.ErrDataCorruption:
			result.ErrorMessage = "partial write to Shared Result Store (process crash mid-write)"
		}
		w.log.Error("[FAULT] %s on Task %s", errType, task.ID)
		w.storeLocal(result)
		return
	}

	if w.cfg.Verbose {
		w.log.Info("Processing task %s (type=%s) from %s", task.ID, task.Type, task.SourceNode)
	}

	intRes, listRes, boolRes, stringRes, matrixRes, err := common.ProcessTask(task)
	result.EndTime = time.Now()
	result.Duration = result.EndTime.Sub(result.StartTime)
	result.Latency = result.EndTime.Sub(task.CreatedAt)

	if err != nil {
		result.HasError = true
		result.ErrorType = common.ErrTaskProcessing
		result.ErrorMessage = err.Error()
		w.log.Warn("Task %s Task Processing Exception: %v", task.ID, err)
	} else {
		result.IntResult = intRes
		result.ListResult = listRes
		result.BoolResult = boolRes
		result.StringResult = stringRes
		result.MatrixResult = matrixRes
		if w.cfg.Verbose {
			w.log.Success("Task %s done in %v (latency: %v)", task.ID, result.Duration, result.Latency)
		}
	}
	w.storeLocal(result)
}

// processTaskRedis handles a task in Redis distributed mode.
func (w *FogWorker) processTaskRedis(task common.Task) {
	result := common.Result{
		TaskID:      task.ID,
		TaskType:    task.Type,
		IntPayload:  task.IntPayload,
		ListPayload: task.ListPayload,
		ProcessedBy: w.ID,
		StartTime:   time.Now(),
	}

	// Panic recovery
	defer func() {
		if r := recover(); r != nil {
			result.EndTime = time.Now()
			result.Duration = result.EndTime.Sub(result.StartTime)
			result.Latency = result.EndTime.Sub(task.CreatedAt)
			result.HasError = true
			result.ErrorType = common.ErrRaceCondition
			result.ErrorMessage = fmt.Sprintf("PANIC recovered: %v", r)
			w.log.Error("PANIC recovered processing task %s: %v", task.ID, r)
			w.storeRedis(result)
		}
	}()

	// Probabilistic fault injection
	if errType, inject := w.faults.Next(); inject {
		if errType == common.ErrLostTask {
			// Simulates: worker dies before writing result to shared store
			// We intentionally DO NOT call AckTask here, simulating a crash
			// while the task is still in the sm:processing queue!
			w.log.Error("[FAULT] Lost Task Error: worker dies, result never written to Redis")
			return
		}
		result.HasError = true
		result.ErrorType = errType
		switch errType {
		case common.ErrRaceCondition:
			result.ErrorMessage = "two workers BLMOVEd the same task (race on queue)"
		case common.ErrDeadlock:
			result.ErrorMessage = "worker holds Redis lock and crashes without releasing"
		case common.ErrDataCorruption:
			result.ErrorMessage = "partial JSON written to Redis result store"
		}
		w.log.Error("[FAULT] %s on Task %s", errType, task.ID)
		w.storeRedis(result)
		return
	}

	if w.cfg.Verbose {
		w.log.Info("Processing task %s (type=%s) from %s", task.ID, task.Type, task.SourceNode)
	}

	intRes, listRes, boolRes, stringRes, matrixRes, err := common.ProcessTask(task)
	result.EndTime = time.Now()
	result.Duration = result.EndTime.Sub(result.StartTime)
	result.Latency = result.EndTime.Sub(task.CreatedAt)

	if err != nil {
		result.HasError = true
		result.ErrorType = common.ErrTaskProcessing
		result.ErrorMessage = err.Error()
		w.log.Warn("Task %s Task Processing Exception: %v", task.ID, err)
	} else {
		result.IntResult = intRes
		result.ListResult = listRes
		result.BoolResult = boolRes
		result.StringResult = stringRes
		result.MatrixResult = matrixRes
		if w.cfg.Verbose {
			w.log.Success("Task %s done in %v (latency: %v)", task.ID, result.Duration, result.Latency)
		}
	}
	w.storeRedis(result)

	// Acknowledge the task: successfully delete it from the processing list!
	w.store.AckTask(w.ID, task)
}

// storeLocal safely appends to the in-process result slice (mutex-protected).
func (w *FogWorker) storeLocal(r common.Result) {
	w.resultsMu.Lock()
	*w.results = append(*w.results, r)
	w.resultsMu.Unlock()
}

// storeRedis writes a result to the Redis Shared Result Store (RPUSH, atomic).
func (w *FogWorker) storeRedis(r common.Result) {
	if err := w.store.PushResult(r); err != nil {
		w.log.Error("Failed to write result %s to Redis: %v", r.TaskID, err)
	}
}
