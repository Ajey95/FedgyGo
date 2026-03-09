package message_passing

import (
	"ds_project/common"
	"ds_project/config"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Run executes the full message passing model pipeline and returns metrics
func Run(cfg *config.Config) common.Metrics {
	fmt.Printf("\n%s\n", "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Printf("  🔶 MESSAGE PASSING MODEL (HTTP REST)\n")
	fmt.Printf("%s\n", "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Printf("  Edge Nodes : %d  |  Fog Workers : %d  |  Tasks : %d\n",
		cfg.NumEdgeNodes, cfg.NumFogWorkers, cfg.TotalTasks())
	fmt.Printf("  Fog Port   : %d  |  Aggregator Port : %d\n", cfg.FogPort, cfg.AggregatorPort)
	fmt.Printf("%s\n\n", "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	var serverWg sync.WaitGroup

	// 1. Start Aggregator server first
	aggServer := NewAggregatorServer(cfg)
	aggServer.Start(&serverWg)

	// 2. Wait for aggregator to be ready
	if !waitForServer(fmt.Sprintf("http://%s:%d/health", cfg.AggregatorHost, cfg.AggregatorPort), 10*time.Second) {
		fmt.Println("[ERROR] Aggregator server failed to start in time")
		return common.Metrics{}
	}

	// 3. Start Fog server (with worker pool)
	fogServer := NewFogServer(cfg)
	fogServer.Start(&serverWg)

	// 4. Wait for fog server to be ready
	if !waitForServer(fmt.Sprintf("http://%s:%d/health", cfg.FogHost, cfg.FogPort), 10*time.Second) {
		fmt.Println("[ERROR] Fog server failed to start in time")
		aggServer.Shutdown()
		return common.Metrics{}
	}

	wallStart := time.Now()

	// 5. Start all edge nodes concurrently
	var edgeWg sync.WaitGroup
	for i := 0; i < cfg.NumEdgeNodes; i++ {
		edge := NewEdgeNodeMP(i, cfg)
		edgeWg.Add(1)
		go func(e *EdgeNodeMP) {
			defer edgeWg.Done()
			e.Run()
		}(edge)
	}

	// 6. Wait for all edge nodes to finish sending
	edgeWg.Wait()
	fmt.Println("[INFO] All edge nodes done sending tasks — waiting for processing...")

	// 7. Poll aggregator until all results arrive (with timeout).
	// Because ErrMessageDelivery probabilistically drops results,
	// we may not receive all of them. Use a short timeout.
	totalExpected := cfg.TotalTasks()
	got := aggServer.WaitForResults(totalExpected, 3*time.Second)
	if !got {
		fmt.Printf("[WARN] Timeout waiting for results; proceeding with partial results\n")
	}

	wallClock := time.Since(wallStart)

	// 8. Shutdown servers
	fogServer.Shutdown()
	aggServer.Shutdown()
	serverWg.Wait()

	// 9. Collect and return results
	results := aggServer.GetResults()
	metrics := common.ComputeMetrics(results, cfg.TotalTasks(), wallClock, "message")
	metrics.PrintReport("Message Passing Model (HTTP)")

	common.ExportResults("Message Passing Model (HTTP)", cfg, metrics, results)

	return metrics
}

// RunEdgesOnly starts only the edge nodes — used by the standalone 'edge' role.
// Edge nodes send tasks to the fog server at cfg.FogHost:cfg.FogPort via HTTP.
func RunEdgesOnly(cfg *config.Config) {
	fmt.Printf("\n[EDGE] Sending %d tasks to Fog server at %s:%d\n",
		cfg.TotalTasks(), cfg.FogHost, cfg.FogPort)

	var edgeWg sync.WaitGroup
	for i := 0; i < cfg.NumEdgeNodes; i++ {
		edge := NewEdgeNodeMP(i, cfg)
		edgeWg.Add(1)
		go func(e *EdgeNodeMP) {
			defer edgeWg.Done()
			e.Run()
		}(edge)
	}
	edgeWg.Wait()
}

// waitForServer polls the given URL until it returns 200 or deadline is reached
func waitForServer(url string, timeout time.Duration) bool {
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return true
		}
		if resp != nil {
			resp.Body.Close()
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}
