package main

import (
	"ds_project/common"
	"ds_project/config"
	"ds_project/message_passing"
	"ds_project/shared_memory"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

const banner = `
╔══════════════════════════════════════════════════════════════╗
║   Fog-Based Distributed Task Processing & Analytics System   ║
║   Comparative Analysis: Shared Memory vs Message Passing     ║
╚══════════════════════════════════════════════════════════════╝
`

func main() {
	// ── Simulation flags (original, unchanged) ────────────────────────────────
	model := flag.String("model", "", "Mode: 'shared'|'message'|'both' for simulation; also used in -role to pick transport")

	// ── Standalone role (multi-machine deployment) ────────────────────────────
	role := flag.String("role", "", "Standalone role: 'aggregator' | 'fog' | 'edge'")

	// ── Network topology ──────────────────────────────────────────────────────
	fogHost := flag.String("fog-host", "localhost", "IP of the Fog machine (message passing)")
	fogPort := flag.Int("fog-port", 8081, "Fog server HTTP port")
	aggHost := flag.String("agg-host", "localhost", "IP of the Aggregator machine")
	aggPort := flag.Int("agg-port", 8082, "Aggregator server HTTP port")
	redisAddr := flag.String("redis", "localhost:6379", "Redis address for shared memory (host:port)")

	// ── Workload ──────────────────────────────────────────────────────────────
	edgeNodes := flag.Int("edges", 3, "Number of edge nodes")
	fogWorkers := flag.Int("workers", 5, "Number of fog worker goroutines")
	tasksEach := flag.Int("tasks", 10, "Tasks generated per edge node")
	verbose := flag.Bool("verbose", false, "Enable verbose per-task logging")

	flag.Parse()
	fmt.Print(banner)

	cfg := &config.Config{
		NumEdgeNodes:       *edgeNodes,
		NumFogWorkers:      *fogWorkers,
		NumTasksEach:       *tasksEach,
		FogHost:            *fogHost,
		FogPort:            *fogPort,
		AggregatorHost:     *aggHost,
		AggregatorPort:     *aggPort,
		RedisAddr:          *redisAddr,
		Verbose:            *verbose,
		BaseSeed:           time.Now().UnixNano(),
		FaultInjectionRate: 0.15,
	}

	// ── Standalone role mode ──────────────────────────────────────────────────
	if *role != "" {
		// Default model for roles: "shared" if redis addr is non-local, else "message"
		roleModel := *model
		if roleModel == "" {
			roleModel = "message" // default when not specified
		}
		printRoleHeader(*role, roleModel, cfg)
		runRole(*role, roleModel, cfg)
		return
	}

	// ── Original single-machine simulation mode ───────────────────────────────
	if *model == "" {
		*model = "both"
	}
	fmt.Printf("  Configuration:\n")
	fmt.Printf("    Model        : %s\n", *model)
	fmt.Printf("    Edge Nodes   : %d\n", cfg.NumEdgeNodes)
	fmt.Printf("    Fog Workers  : %d\n", cfg.NumFogWorkers)
	fmt.Printf("    Tasks/Edge   : %d  (total: %d)\n", cfg.NumTasksEach, cfg.TotalTasks())
	fmt.Println()

	switch *model {
	case "shared":
		shared_memory.Run(cfg)
	case "message":
		message_passing.Run(cfg)
	case "both":
		fmt.Println("Running BOTH models sequentially for comparison...")
		smMetrics := shared_memory.Run(cfg)
		mpMetrics := message_passing.Run(cfg)
		printComparison(smMetrics, mpMetrics)
	default:
		fmt.Fprintf(os.Stderr, "Unknown model %q — use 'shared', 'message', or 'both'\n", *model)
		os.Exit(1)
	}
}

// printRoleHeader shows a clear startup summary for whichever role is starting.
func printRoleHeader(role, model string, cfg *config.Config) {
	fmt.Printf("  Role         : %s\n", role)
	fmt.Printf("  Transport    : %s\n", map[string]string{
		"shared":  "Redis Shared Memory (BLMOVE/RPUSH)",
		"message": "HTTP REST (Edge→Fog→Aggregator)",
	}[model])
	if model == "shared" {
		fmt.Printf("  Redis        : %s\n", cfg.RedisAddr)
	} else {
		fmt.Printf("  Fog          : %s:%d\n", cfg.FogHost, cfg.FogPort)
		fmt.Printf("  Aggregator   : %s:%d\n", cfg.AggregatorHost, cfg.AggregatorPort)
	}
	fmt.Println()
}

// runRole dispatches to the correct role+model implementation.
func runRole(role, model string, cfg *config.Config) {
	switch role {

	// ── Aggregator ────────────────────────────────────────────────────────────
	case "aggregator":
		if model == "shared" {
			// Shared Memory: poll Redis result count every 5s, print final report on Ctrl+C
			fmt.Println("[ROLE] AGGREGATOR — polling Redis result store for results...")
			waitForInterrupt()
			fmt.Println("\n[AGG] Final report:")
			shared_memory.RunAggregatorRedis(cfg)
		} else {
			// Message Passing: HTTP aggregator server
			fmt.Printf("[ROLE] AGGREGATOR — HTTP server on port %d\n", cfg.AggregatorPort)
			var wg sync.WaitGroup
			agg := message_passing.NewAggregatorServer(cfg)
			agg.Start(&wg)
			go func() {
				t := time.NewTicker(5 * time.Second)
				defer t.Stop()
				for range t.C {
					fmt.Printf("[AGG] Results received: %d\n", agg.LiveCount())
				}
			}()
			waitForInterrupt()
			fmt.Println("\n[AGG] Shutting down — computing final report...")
			agg.Shutdown()
			wg.Wait()
			results := agg.GetResults()
			wallClock := agg.WallClock() // real elapsed from first→last result
			expectedTasks := cfg.TotalTasks()
			if expectedTasks == 0 {
				expectedTasks = len(results) // fallback if -edges/-tasks not passed
			}
			metrics := common.ComputeMetrics(results, expectedTasks, wallClock, "message")
			metrics.PrintReport("Message Passing — Distributed")
			agg.DsReport() // Vector Clocks + Failure Detector + Dedup summary
		}

	// ── Fog Worker ────────────────────────────────────────────────────────────
	case "fog":
		if model == "shared" {
			// Shared Memory: BLMOVE workers drain the Redis queue and exit
			fmt.Printf("[ROLE] FOG — Redis workers (BLMOVE) from %s\n", cfg.RedisAddr)
			shared_memory.RunFogRedis(cfg)
		} else {
			// Message Passing: HTTP fog server
			fmt.Printf("[ROLE] FOG — HTTP server on :%d → results to %s:%d\n",
				cfg.FogPort, cfg.AggregatorHost, cfg.AggregatorPort)
			var wg sync.WaitGroup
			fog := message_passing.NewFogServer(cfg)
			fog.Start(&wg)
			waitForInterrupt()
			fmt.Println("\n[FOG] Shutting down...")
			fog.Shutdown()
			wg.Wait()
		}

	// ── Edge Nodes ────────────────────────────────────────────────────────────
	case "edge":
		if model == "shared" {
			// Shared Memory: RPUSH tasks into Redis
			fmt.Printf("[ROLE] EDGE — Pushing %d tasks to Redis at %s\n",
				cfg.TotalTasks(), cfg.RedisAddr)
			shared_memory.RunEdgesRedis(cfg)
		} else {
			// Message Passing: HTTP POST tasks to fog
			fmt.Printf("[ROLE] EDGE — Sending %d tasks via HTTP to Fog at %s:%d\n",
				cfg.TotalTasks(), cfg.FogHost, cfg.FogPort)
			message_passing.RunEdgesOnly(cfg)
			fmt.Println("[EDGE] All tasks sent successfully.")
		}

	default:
		fmt.Fprintf(os.Stderr, "Unknown role %q — use 'aggregator', 'fog', or 'edge'\n", role)
		os.Exit(1)
	}
}

// waitForInterrupt blocks until Ctrl+C or SIGTERM.
func waitForInterrupt() {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	fmt.Println("[INFO] Running... Press Ctrl+C to stop.")
	<-sig
}

// printComparison prints a side-by-side comparison table of both models.
func printComparison(sm, mp common.Metrics) {
	fmt.Printf("\n")
	fmt.Printf("╔══════════════════════════════════════════════════════════════╗\n")
	fmt.Printf("║   COMPARATIVE SUMMARY                                        ║\n")
	fmt.Printf("╠══════════════════════════════════════════════════════════════╣\n")
	fmt.Printf("║  %-30s  %-28s  ║\n", "Metric", "Shared Memory | Message Passing")
	fmt.Printf("╠══════════════════════════════════════════════════════════════╣\n")
	fmt.Printf("║  %-30s  %-10v | %-15v   ║\n", "Total Tasks", sm.TotalTasks, mp.TotalTasks)
	fmt.Printf("║  %-30s  %-10v | %-15v   ║\n", "Completed OK", sm.CompletedTasks, mp.CompletedTasks)
	fmt.Printf("║  %-30s  %-10.2f%% | %-13.2f%%   ║\n", "Error Rate", sm.ErrorRate, mp.ErrorRate)
	fmt.Printf("║  %-30s  %-10v | %-15v   ║\n", "Avg Processing Time", sm.AvgProcessingTime, mp.AvgProcessingTime)
	fmt.Printf("║  %-30s  %-10v | %-15v   ║\n", "Avg Latency", sm.AvgLatency, mp.AvgLatency)
	fmt.Printf("║  %-30s  %-10.2f | %-13.2f   ║\n", "Throughput (tasks/sec)", sm.Throughput, mp.Throughput)
	fmt.Printf("║  %-30s  %-10v | %-15v   ║\n", "Wall Clock Time", sm.TotalWallClockTime, mp.TotalWallClockTime)
	fmt.Printf("╠══════════════════════════════════════════════════════════════╣\n")
	fmt.Printf("║  Shared Memory  → Redis BLMOVE/RPUSH + SET NX distributed   ║\n")
	fmt.Printf("║  Message Passing → HTTP REST (Edge → Fog → Aggregator)      ║\n")
	fmt.Printf("╚══════════════════════════════════════════════════════════════╝\n")
}
