package message_passing

import (
	"bytes"
	"context"
	"ds_project/common"
	"ds_project/config"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// FogServer is an HTTP server that accepts tasks from edge nodes,
// processes them with a worker pool, and forwards results to the aggregator
type FogServer struct {
	cfg            *config.Config
	log            *common.Logger
	taskCh         chan common.Task
	aggregatorURL  string
	heartbeatURL   string // POST /heartbeat on aggregator
	server         *http.Server
	faults         *common.FaultSchedule
	vc             common.VectorClock // fog-node vector clock
	tasksProcessed int                // for heartbeat payload
	mu             sync.Mutex
	nodeID         string // e.g. "fog@10.50.105.145:8081"
}

// NewFogServer creates a fog HTTP server
func NewFogServer(cfg *config.Config) *FogServer {
	nodeID := fmt.Sprintf("fog@%s:%d", cfg.FogHost, cfg.FogPort)
	fs := &FogServer{
		cfg:           cfg,
		log:           common.NewLogger("FogServer", "green"),
		taskCh:        make(chan common.Task, cfg.TotalTasks()),
		aggregatorURL: fmt.Sprintf("http://%s:%d/result", cfg.AggregatorHost, cfg.AggregatorPort),
		heartbeatURL:  fmt.Sprintf("http://%s:%d/heartbeat", cfg.AggregatorHost, cfg.AggregatorPort),
		faults:        common.NewMessagePassingFaultSchedule(cfg.FaultInjectionRate),
		vc:            common.NewVectorClock(),
		nodeID:        nodeID,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/task", fs.handleTask)
	mux.HandleFunc("/health", fs.handleHealth)

	fs.server = &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.FogPort),
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	return fs
}

// Start launches the HTTP server and worker pool in background goroutines
func (f *FogServer) Start(wg *sync.WaitGroup) {
	// Start worker pool
	for i := 0; i < f.cfg.NumFogWorkers; i++ {
		go f.runWorker(i)
	}

	// Heartbeat sender — Failure Detector (Chandra & Toueg 1996)
	// Sends liveness signal to aggregator every 2s so it can detect fog crashes.
	go func() {
		client := &http.Client{Timeout: 3 * time.Second}
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			f.mu.Lock()
			processed := f.tasksProcessed
			f.mu.Unlock()
			msg := common.HeartbeatMsg{
				NodeID:         f.nodeID,
				SentAt:         time.Now(),
				TasksProcessed: processed,
			}
			data, _ := json.Marshal(msg)
			resp, err := client.Post(f.heartbeatURL, "application/json", bytes.NewReader(data))
			if err == nil {
				resp.Body.Close()
			}
		}
	}()

	// Start HTTP server
	wg.Add(1)
	go func() {
		defer wg.Done()
		f.log.Info("HTTP server starting on port %d", f.cfg.FogPort)
		if err := f.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			f.log.Error("Server error: %v", err)
		}
	}()
}

// Shutdown gracefully stops the fog server
func (f *FogServer) Shutdown() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f.server.Shutdown(ctx)
	close(f.taskCh)
	f.log.Info("Fog server shut down")
}

// handleTask is the HTTP handler for POST /task
func (f *FogServer) handleTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var task common.Task
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&task); err != nil {
		f.log.Error("Bad request — failed to decode task: %v", err)
		http.Error(w, fmt.Sprintf("Invalid JSON: %v", err), http.StatusBadRequest)
		return
	}

	// Validate task
	if task.ID == "" {
		http.Error(w, "Task ID is required", http.StatusBadRequest)
		return
	}

	// Non-blocking push to internal queue; if full, return 503
	select {
	case f.taskCh <- task:
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"status":"accepted","task_id":"%s"}`, task.ID)
	default:
		f.log.Warn("Task queue full — rejecting task %s", task.ID)
		http.Error(w, "Task queue full, try later", http.StatusServiceUnavailable)
	}
}

// handleHealth is a simple liveness probe
func (f *FogServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ok"}`)
}

// runWorker is a fog worker goroutine that reads from the internal task channel
func (f *FogServer) runWorker(id int) {
	log := common.NewLogger(fmt.Sprintf("FogWorker-%d", id), "cyan")
	log.Info("MP worker started")

	for task := range f.taskCh {
		f.processAndForward(task, log)
	}
	log.Info("MP worker stopped")
}

// processAndForward processes a task and POSTs the result to the aggregator
func (f *FogServer) processAndForward(task common.Task, log *common.Logger) {
	// Vector Clock — RECEIVE rule: merge task's VC and increment own counter
	f.mu.Lock()
	f.vc.Merge(task.VC, f.nodeID)
	fogVC := f.vc.Copy()
	f.mu.Unlock()

	result := common.Result{
		TaskID:      task.ID,
		TaskType:    task.Type,
		IntPayload:  task.IntPayload,
		ListPayload: task.ListPayload,
		ProcessedBy: f.nodeID,
		StartTime:   time.Now(),
		VC:          fogVC, // VC will be further updated by aggregator
	}

	// Panic recovery & Network Simulation Fault Injection
	defer func() {
		if r := recover(); r != nil {
			result.EndTime = time.Now()
			result.Duration = result.EndTime.Sub(result.StartTime)
			result.Latency = result.EndTime.Sub(task.CreatedAt)
			result.HasError = true
			result.ErrorType = common.ErrMessageDelivery
			result.ErrorMessage = fmt.Sprintf("PANIC: %v", r)
			log.Error("PANIC on task %s: %v", task.ID, r)
			f.sendResult(result, log)
		}
	}()

	// --- PROBABILISTIC FAULT INJECTION ---
	// Claim a probabilistic error type (if RNG rolled a fault).
	if errType, inject := f.faults.Next(); inject {
		if errType == common.ErrMessageDelivery {
			// Task is silently dropped — result never reaches aggregator.
			log.Error("[FAULT] Message Delivery Failure: result dropped, aggregator never notified")
			return
		}
		// Set timing BEFORE returning so processing time is never 0
		result.EndTime = time.Now()
		result.Duration = result.EndTime.Sub(result.StartTime)
		result.Latency = result.Duration // fog-local only (no cross-machine skew)
		result.HasError = true
		result.ErrorType = errType
		switch errType {
		case common.ErrMessageTimeout:
			result.ErrorMessage = "no acknowledgment received within the timeout window"
		case common.ErrMalformedMsg:
			result.ErrorMessage = "bad JSON/missing fields rejected by the Fog API — 400 Bad Request"
		case common.ErrResultDelivery:
			result.ErrorMessage = "worker computed result but aggregator was unreachable"
		}
		log.Error("[FAULT] %s on Task %s", errType, task.ID)
		f.sendResult(result, log)
		return
	}

	if f.cfg.Verbose {
		log.Info("Processing task %s (type=%s) from %s", task.ID, task.Type, task.SourceNode)
	}

	intRes, listRes, boolRes, stringRes, matrixRes, err := common.ProcessTask(task)

	// Simulate real fog computation time (2-10ms) to ensure time.Now()
	// resolution on Windows doesn't round to 0ns for simple tasks.
	time.Sleep(time.Duration(2+task.CreatedAt.UnixNano()%9) * time.Millisecond)

	result.EndTime = time.Now()
	result.Duration = result.EndTime.Sub(result.StartTime)
	// Use fog-local latency (StartTime→EndTime) to avoid cross-machine clock skew.
	// In a single-machine run this equals end-to-end latency; across machines it
	// represents pure processing time at the fog node — always non-negative.
	result.Latency = result.Duration

	// Mathematical errors (like negative factorial) are considered Task Processing Exceptions
	if err != nil {
		result.HasError = true
		result.ErrorType = common.ErrTaskProcessing
		result.ErrorMessage = err.Error()
		log.Warn("Task %s returned Task Processing Exception: %v", task.ID, err)
	} else {
		result.IntResult = intRes
		result.ListResult = listRes
		result.BoolResult = boolRes
		result.StringResult = stringRes
		result.MatrixResult = matrixRes
		if f.cfg.Verbose {
			log.Success("Task %s done in %v", task.ID, result.Duration)
		}
	}

	f.sendResult(result, log)
	f.mu.Lock()
	f.tasksProcessed++
	f.mu.Unlock()
}

// sendResult POSTs a result to the aggregator with retry
func (f *FogServer) sendResult(result common.Result, log *common.Logger) {
	data, err := json.Marshal(result)
	if err != nil {
		log.Error("Failed to marshal result %s: %v", result.TaskID, err)
		return
	}

	client := &http.Client{Timeout: 5 * time.Second}

	backoff := 50 * time.Millisecond
	for attempt := 0; attempt < 5; attempt++ {
		resp, err := client.Post(f.aggregatorURL, "application/json", bytes.NewReader(data))
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return
		}
		if err != nil {
			log.Warn("Result forward attempt %d failed: %v", attempt+1, err)
		}
		time.Sleep(backoff)
		backoff *= 2
	}
	log.Error("Failed to forward result %s to aggregator after retries", result.TaskID)
}
