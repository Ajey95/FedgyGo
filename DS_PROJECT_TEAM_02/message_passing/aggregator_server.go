package message_passing

import (
	"context"
	"ds_project/common"
	"ds_project/config"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// AggregatorServer is an HTTP server that collects results from fog workers
type AggregatorServer struct {
	cfg           *config.Config
	log           *common.Logger
	results       []common.Result
	mu            sync.RWMutex
	server        *http.Server
	firstResultAt time.Time
	lastResultAt  time.Time
	// DS Mechanisms
	fd       *common.FailureDetector // Chandra-Toueg failure detector
	seen     map[string]bool         // idempotent deduplication (at-least-once → exactly-once)
	dupCount int                     // number of duplicate results dropped
	vc       common.VectorClock      // aggregator-side vector clock
	vcLog    []string                // causal ordering log
}

// NewAggregatorServer creates the aggregator HTTP server
func NewAggregatorServer(cfg *config.Config) *AggregatorServer {
	as := &AggregatorServer{
		cfg:     cfg,
		log:     common.NewLogger("Aggregator", "yellow"),
		results: make([]common.Result, 0, cfg.TotalTasks()),
		fd:      common.NewFailureDetector(6 * time.Second),
		seen:    make(map[string]bool),
		vc:      common.NewVectorClock(),
		vcLog:   make([]string, 0),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/result", as.handleResult)
	mux.HandleFunc("/metrics", as.handleMetrics)
	mux.HandleFunc("/health", as.handleHealth)
	mux.HandleFunc("/count", as.handleCount)
	mux.HandleFunc("/heartbeat", as.handleHeartbeat)

	as.server = &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.AggregatorPort),
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	return as
}

// Start launches the aggregator server in the background
func (a *AggregatorServer) Start(wg *sync.WaitGroup) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		a.log.Info("Aggregator server starting on port %d", a.cfg.AggregatorPort)
		if err := a.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			a.log.Error("Aggregator server error: %v", err)
		}
	}()
	// Background failure detection checker
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			a.fd.CheckNodes()
		}
	}()
}

// Shutdown gracefully stops the aggregator server
func (a *AggregatorServer) Shutdown() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.server.Shutdown(ctx)
	a.log.Info("Aggregator server shut down")
}

// handleResult accepts POST /result from fog workers
func (a *AggregatorServer) handleResult(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var result common.Result
	if err := json.NewDecoder(r.Body).Decode(&result); err != nil {
		a.log.Error("Failed to decode result: %v", err)
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	// ─── Idempotent Deduplication (At-Least-Once → Exactly-Once) ───────────────
	if a.seen[result.TaskID] {
		a.dupCount++
		a.mu.Unlock()
		a.log.Warn("Duplicate result for task %s — dropped (dedup #%d)", result.TaskID, a.dupCount)
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"status":"duplicate"}`)
		return
	}
	a.seen[result.TaskID] = true

	// ─── Vector Clock — RECEIVE rule ────────────────────────────────────────────
	a.vc.Merge(result.VC, "aggregator")
	aggVC := a.vc.Copy()
	result.VC = aggVC
	entry := fmt.Sprintf("task=%-20s vc=%s", result.TaskID, common.FormatVC(aggVC))
	a.vcLog = append(a.vcLog, entry)

	// ─── Wall Clock Tracking ────────────────────────────────────────────────────
	if a.firstResultAt.IsZero() {
		a.firstResultAt = time.Now()
	}
	a.results = append(a.results, result)
	a.lastResultAt = time.Now()
	count := len(a.results)
	a.mu.Unlock()

	if a.cfg.Verbose {
		a.log.Success("Received result for task %s (%d total)", result.TaskID, count)
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"stored"}`)
}

// handleHeartbeat accepts POST /heartbeat from fog workers (failure detection)
func (a *AggregatorServer) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var msg common.HeartbeatMsg
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}
	a.fd.RecordHeartbeat(msg)
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ok"}`)
}

// handleCount returns current result count as JSON — used for polling
func (a *AggregatorServer) handleCount(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	count := len(a.results)
	a.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"count":%d}`, count)
}

// LiveCount returns the current number of stored results — used by standalone aggregator role.
func (a *AggregatorServer) LiveCount() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return len(a.results)
}

// handleMetrics returns computed metrics as JSON
func (a *AggregatorServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	results := make([]common.Result, len(a.results))
	copy(results, a.results)
	a.mu.RUnlock()

	metrics := common.ComputeMetrics(results, a.cfg.TotalTasks(), 0, "message")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metrics)
}

// handleHealth is a liveness probe
func (a *AggregatorServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ok"}`)
}

// GetResults returns a snapshot of collected results (thread-safe)
func (a *AggregatorServer) GetResults() []common.Result {
	a.mu.RLock()
	defer a.mu.RUnlock()
	snapshot := make([]common.Result, len(a.results))
	copy(snapshot, a.results)
	return snapshot
}

// WallClock returns the elapsed time between the first and last received result.
// This gives a real-world throughput baseline that works across machines.
func (a *AggregatorServer) WallClock() time.Duration {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.firstResultAt.IsZero() || a.lastResultAt.IsZero() {
		return 0
	}
	return a.lastResultAt.Sub(a.firstResultAt)
}

// WaitForResults polls until the expected number of results are collected or timeout
func (a *AggregatorServer) WaitForResults(expected int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		a.mu.RLock()
		count := len(a.results)
		a.mu.RUnlock()
		if count >= expected {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

// DsReport prints the academic DS mechanisms report:
// 1. Vector Clock causal ordering log
// 2. Heartbeat Failure Detector status
// 3. Idempotent Deduplication summary
func (a *AggregatorServer) DsReport() {
	a.mu.RLock()
	vcLog := make([]string, len(a.vcLog))
	copy(vcLog, a.vcLog)
	dupCount := a.dupCount
	a.mu.RUnlock()

	fmt.Println()
	fmt.Println("╔══════════════════════════════════════════════════════════════════════════╗")
	fmt.Println("║           DISTRIBUTED SYSTEMS MECHANISMS REPORT                         ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════════════════╣")

	// ── 1. Vector Clocks ────────────────────────────────────────────────────────
	fmt.Println("║  [1] VECTOR CLOCKS  (Fidge/Mattern, 1988)                               ║")
	fmt.Println("║      Causal ordering: each message carries VC incremented at each hop.  ║")
	fmt.Println("║      Edge→Fog→Aggregator chain is verified below.                       ║")
	fmt.Printf("║      Results with VC: %-5d                                              ║\n", len(vcLog))
	// Print first 5 VC entries as sample
	limit := 5
	if len(vcLog) < limit {
		limit = len(vcLog)
	}
	for i := 0; i < limit; i++ {
		fmt.Printf("║    %s\n", vcLog[i])
	}
	if len(vcLog) > limit {
		fmt.Printf("║    ... and %d more entries\n", len(vcLog)-limit)
	}

	// ── 2. Heartbeat / Failure Detector ────────────────────────────────────────
	fmt.Println("╠══════════════════════════════════════════════════════════════════════════╣")
	fmt.Println("║  [2] HEARTBEAT FAILURE DETECTOR  (Chandra & Toueg, JACM 1996)           ║")
	fmt.Println("║      Fog nodes send /heartbeat every 2s.  Suspect threshold: 6s.        ║")
	nodeLines := a.fd.Summary()
	if len(nodeLines) == 0 {
		fmt.Println("║      No fog nodes registered heartbeats.                                ║")
	}
	for _, l := range nodeLines {
		fmt.Printf("║  %s\n", l)
	}
	fdEvents := a.fd.Events
	if len(fdEvents) > 0 {
		fmt.Printf("║      Failure Events (%d):\n", len(fdEvents))
		for _, e := range fdEvents {
			fmt.Printf("║        %s\n", e)
		}
	} else {
		fmt.Println("║      No failure events (all nodes stayed responsive).                   ║")
	}

	// ── 3. Idempotent Deduplication ────────────────────────────────────────────
	fmt.Println("╠══════════════════════════════════════════════════════════════════════════╣")
	fmt.Println("║  [3] IDEMPOTENT DEDUPLICATION  (At-Least-Once → Exactly-Once delivery)  ║")
	fmt.Println("║      Aggregator tracks seen task IDs and drops re-delivered results.     ║")
	fmt.Printf("║      Unique results accepted : %-5d                                      ║\n", len(vcLog))
	fmt.Printf("║      Duplicates dropped      : %-5d                                      ║\n", dupCount)
	fmt.Println("╚══════════════════════════════════════════════════════════════════════════╝")
}
