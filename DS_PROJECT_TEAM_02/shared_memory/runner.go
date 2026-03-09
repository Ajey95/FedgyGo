package shared_memory

import (
	"context"
	"ds_project/common"
	"ds_project/config"
	"fmt"
	"sync"
	"time"
)

// Run executes the full shared memory model pipeline and returns metrics.
// Mode is selected automatically:
//   - If cfg.RedisAddr points to a real remote host → Redis distributed mode
//   - Otherwise → in-process goroutine/channel mode (original behaviour)
func Run(cfg *config.Config) common.Metrics {
	fmt.Printf("\n%s\n", "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Printf("  🔷 SHARED MEMORY MODEL\n")
	fmt.Printf("%s\n", "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Printf("  Edge Nodes : %d  |  Fog Workers : %d  |  Tasks : %d\n",
		cfg.NumEdgeNodes, cfg.NumFogWorkers, cfg.TotalTasks())
	fmt.Printf("  Redis Addr : %s\n", cfg.RedisAddr)
	fmt.Printf("%s\n\n", "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	// Try connecting to Redis; if it succeeds, use distributed mode
	store, err := NewRedisStore(cfg.RedisAddr)
	if err != nil {
		fmt.Printf("  [INFO] Redis not reachable (%v)\n", err)
		fmt.Printf("  [INFO] Falling back to in-process goroutine/channel mode\n\n")
		return runLocal(cfg)
	}
	defer store.Close()
	return runRedis(cfg, store)
}

// ── Redis (distributed) mode ──────────────────────────────────────────────────

func runRedis(cfg *config.Config, store *RedisStore) common.Metrics {
	fmt.Println("  Mode: REDIS DISTRIBUTED (cross-machine shared memory)")
	fmt.Println()

	// Flush stale data from a previous run
	store.FlushQueues()

	faults := common.NewSharedMemoryFaultSchedule(cfg.FaultInjectionRate)

	// Start fog workers — each BLMOVEs from Redis (blocking, like sem_wait)
	var workerWg sync.WaitGroup
	for i := 0; i < cfg.NumFogWorkers; i++ {
		worker := NewFogWorkerRedis(i, cfg, store, faults)
		workerWg.Add(1)
		go func(w *FogWorker) {
			defer workerWg.Done()
			w.Run()
		}(worker)
	}

	wallStart := time.Now()

	// Start edge nodes — each RPUSHes tasks into Redis (writes to shared memory)
	var edgeWg sync.WaitGroup
	for i := 0; i < cfg.NumEdgeNodes; i++ {
		edge := NewEdgeNodeRedis(i, cfg, store)
		edgeWg.Add(1)
		go func(e *EdgeNode) {
			defer edgeWg.Done()
			e.Run()
		}(edge)
	}

	// Wait for all tasks to be pushed
	edgeWg.Wait()
	fmt.Println("[INFO] All edge nodes done — waiting for fog workers to finish...")

	// Wait for fog workers to drain the queue (they exit after 2s idle)
	workerWg.Wait()

	wallClock := time.Since(wallStart)

	// Read all results from Redis Shared Result Store
	results, err := store.GetAllResults()
	if err != nil {
		fmt.Printf("[ERROR] Failed to read results from Redis: %v\n", err)
		results = []common.Result{}
	}

	agg := NewAggregator(cfg)
	metrics := agg.Aggregate(results, wallClock)
	metrics.PrintReport("Shared Memory Model (Redis)")

	common.ExportResults("Shared Memory Model (Redis)", cfg, metrics, results)
	return metrics
}

// ── Local (in-process) mode — original code, unchanged ───────────────────────

func runLocal(cfg *config.Config) common.Metrics {
	fmt.Println("  Mode: LOCAL IN-PROCESS (goroutines + channels)")
	fmt.Println()

	totalTasks := cfg.TotalTasks()
	taskCh := make(chan common.Task, totalTasks)

	var (
		results   []common.Result
		resultsMu sync.Mutex
		taskWg    sync.WaitGroup
		workerWg  sync.WaitGroup
		edgeWg    sync.WaitGroup
	)

	faults := common.NewSharedMemoryFaultSchedule(cfg.FaultInjectionRate)

	// Start fog workers (block on taskCh until it's closed)
	for i := 0; i < cfg.NumFogWorkers; i++ {
		worker := NewFogWorker(i, cfg, taskCh, &results, &resultsMu, &taskWg, faults)
		workerWg.Add(1)
		go func(w *FogWorker) {
			defer workerWg.Done()
			w.Run()
		}(worker)
	}

	wallStart := time.Now()

	// Start edge nodes
	for i := 0; i < cfg.NumEdgeNodes; i++ {
		edge := NewEdgeNode(i, cfg, taskCh)
		edgeWg.Add(1)
		go func(e *EdgeNode) {
			defer edgeWg.Done()
			for j := 0; j < cfg.NumTasksEach; j++ {
				taskWg.Add(1)
			}
			e.Run()
		}(edge)
	}

	edgeWg.Wait()
	taskWg.Wait()
	wallClock := time.Since(wallStart)

	close(taskCh)
	workerWg.Wait()

	agg := NewAggregator(cfg)
	metrics := agg.Aggregate(results, wallClock)
	metrics.PrintReport("Shared Memory Model")

	common.ExportResults("Shared Memory Model", cfg, metrics, results)
	return metrics
}

// ── Standalone Redis role helpers (used by main.go -role=edge/fog -model=shared) ──

// RunEdgesRedis pushes tasks to Redis shared task queue — used by standalone edge role.
func RunEdgesRedis(cfg *config.Config) {
	store, err := NewRedisStore(cfg.RedisAddr)
	if err != nil {
		fmt.Printf("[EDGE] Cannot connect to Redis at %s: %v\n", cfg.RedisAddr, err)
		return
	}
	defer store.Close()

	fmt.Printf("[EDGE] Connected to Redis shared memory at %s\n", cfg.RedisAddr)
	fmt.Printf("[EDGE] Pushing %d tasks into shared task queue...\n", cfg.TotalTasks())

	var edgeWg sync.WaitGroup
	for i := 0; i < cfg.NumEdgeNodes; i++ {
		edge := NewEdgeNodeRedis(i, cfg, store)
		edgeWg.Add(1)
		go func(e *EdgeNode) {
			defer edgeWg.Done()
			e.Run()
		}(edge)
	}
	edgeWg.Wait()
	fmt.Printf("[EDGE] All %d tasks pushed to Redis. Done.\n", cfg.TotalTasks())
}

// RunFogRedis runs fog workers that BLMOVE from Redis — used by standalone fog role.
// Workers run until idle for idleTimeout seconds (queue drained) or Ctrl+C.
func RunFogRedis(cfg *config.Config) {
	store, err := NewRedisStore(cfg.RedisAddr)
	if err != nil {
		fmt.Printf("[FOG] Cannot connect to Redis at %s: %v\n", cfg.RedisAddr, err)
		return
	}
	defer store.Close()

	fmt.Printf("[FOG] Connected to Redis at %s — starting %d workers\n", cfg.RedisAddr, cfg.NumFogWorkers)
	faults := common.NewSharedMemoryFaultSchedule(cfg.FaultInjectionRate)

	var workerWg sync.WaitGroup
	for i := 0; i < cfg.NumFogWorkers; i++ {
		worker := NewFogWorkerRedis(i, cfg, store, faults)
		workerWg.Add(1)
		go func(w *FogWorker) {
			defer workerWg.Done()
			w.Run() // blocks until 30s idle timeout
		}(worker)
	}
	workerWg.Wait()
	fmt.Printf("[FOG] All workers finished (queue drained).\n")
}

// RunAggregatorRedis reads all results from Redis and prints the final metrics report.
func RunAggregatorRedis(cfg *config.Config) common.Metrics {
	store, err := NewRedisStore(cfg.RedisAddr)
	if err != nil {
		fmt.Printf("[AGG] Cannot connect to Redis at %s: %v\n", cfg.RedisAddr, err)
		return common.Metrics{}
	}
	defer store.Close()

	results, err := store.GetAllResults()
	if err != nil {
		fmt.Printf("[AGG] Error reading results: %v\n", err)
		return common.Metrics{}
	}

	var minStart, maxEnd time.Time
	for _, r := range results {
		if minStart.IsZero() || r.StartTime.Before(minStart) {
			minStart = r.StartTime
		}
		if maxEnd.IsZero() || r.EndTime.After(maxEnd) {
			maxEnd = r.EndTime
		}
	}
	wallClock := maxEnd.Sub(minStart)
	if wallClock < 0 {
		wallClock = 0
	}

	fmt.Printf("[AGG] Read %d results from Redis shared result store.\n", len(results))

	// Academic concepts report
	reclaimedKey := "sm:metrics:reclaimed_tasks"
	ctx := context.Background()
	reclaimedStr, _ := store.client.Get(ctx, reclaimedKey).Result()
	if reclaimedStr == "" {
		reclaimedStr = "0"
	}

	fmt.Println("\n╔══════════════════════════════════════════════════════════════════════════╗")
	fmt.Println("║           DISTRIBUTED SYSTEMS MECHANISMS REPORT                         ║")
	fmt.Println("╠══════════════════════════════════════════════════════════════════════════╣")
	fmt.Println("║  [1] CONSISTENT HASHING & TASK PARTITIONING                             ║")
	fmt.Println("║      Task IDs mapped to 3 Shards via CRC32                              ║")
	fmt.Println("║  [2] LEASE-BASED RELIABLE QUEUING & DISTRIBUTED LOCKS                   ║")
	fmt.Printf("║      Lost Tasks Reclaimed by Leader : %-34s║\n", reclaimedStr)
	fmt.Println("╚══════════════════════════════════════════════════════════════════════════╝")

	agg := NewAggregator(cfg)
	metrics := agg.Aggregate(results, wallClock)
	metrics.PrintReport("Shared Memory (Redis) — Standalone")
	common.ExportResults("Shared Memory (Redis)", cfg, metrics, results)
	return metrics
}
