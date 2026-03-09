package common

import (
	"fmt"
	"time"
)

// Metrics holds the performance statistics for a run
type Metrics struct {
	TotalTasks         int
	CompletedTasks     int
	ErrorTasks         int
	ErrorRate          float64
	ErrorBreakdown     map[string]int // Tracks count of each specific error type
	TotalDuration      time.Duration
	AvgProcessingTime  time.Duration
	AvgLatency         time.Duration
	Throughput         float64 // tasks per second
	MaxLatency         time.Duration
	TotalWallClockTime time.Duration
}

// ComputeMetrics calculates performance metrics from a slice of results.
// expectedTasks is used to count dropped/missing tasks as System Errors.
func ComputeMetrics(results []Result, expectedTasks int, wallClock time.Duration, model string) Metrics {
	m := Metrics{
		TotalTasks:         expectedTasks,
		TotalWallClockTime: wallClock,
		ErrorBreakdown:     make(map[string]int),
	}

	if expectedTasks == 0 {
		return m
	}

	var totalLatency, totalDuration time.Duration

	// If the aggregator received more results than the default expectedTasks,
	// it means the edge node generated more tasks than the aggregator knew about.
	// We dynamically expand TotalTasks so the stats remain accurate.
	if len(results) > m.TotalTasks {
		m.TotalTasks = len(results)
		expectedTasks = len(results)
	}

	// Count missing tasks as System Errors
	missing := expectedTasks - len(results)
	if missing > 0 {
		m.ErrorTasks += missing
		if model == "shared" {
			m.ErrorBreakdown[ErrLostTask] += missing
		} else {
			m.ErrorBreakdown[ErrMessageDelivery] += missing
		}
	}

	for _, r := range results {
		if r.HasError {
			// Specific error types tracking
			m.ErrorTasks++
			m.ErrorBreakdown[r.ErrorType]++
		} else {
			// Computed successfully
			m.CompletedTasks++
		}

		totalLatency += r.Latency
		totalDuration += r.Duration

		if r.Latency > m.MaxLatency {
			m.MaxLatency = r.Latency
		}
	}

	m.TotalDuration = totalDuration

	if m.TotalTasks > 0 {
		m.AvgLatency = totalLatency / time.Duration(m.TotalTasks)
		m.AvgProcessingTime = totalDuration / time.Duration(m.TotalTasks)
		m.ErrorRate = float64(m.ErrorTasks) / float64(m.TotalTasks) * 100
	}

	if wallClock > 0 {
		m.Throughput = float64(m.CompletedTasks) / wallClock.Seconds()
	}

	return m
}

// PrintReport prints a formatted metrics report
func (m Metrics) PrintReport(modelName string) {
	fmt.Printf("\n")
	fmt.Printf("╔══════════════════════════════════════════════════╗\n")
	fmt.Printf("║   PERFORMANCE METRICS: %-25s ║\n", modelName)
	fmt.Printf("╠══════════════════════════════════════════════════╣\n")
	fmt.Printf("║  Total Tasks Submitted   : %-5d                  ║\n", m.TotalTasks)
	fmt.Printf("║  Tasks Completed (OK)    : %-5d                  ║\n", m.CompletedTasks)
	fmt.Printf("║  Tasks with Errors       : %-5d                  ║\n", m.ErrorTasks)
	fmt.Printf("║  Error Rate              : %-6.2f%%                ║\n", m.ErrorRate)
	fmt.Printf("╠══════════════════════════════════════════════════╣\n")
	fmt.Printf("║  Avg Processing Time     : %-20s  ║\n", fmtDur(m.AvgProcessingTime))
	fmt.Printf("║  Avg Latency             : %-20s  ║\n", fmtDur(m.AvgLatency))
	fmt.Printf("║  Max Latency             : %-20s  ║\n", fmtDur(m.MaxLatency))
	fmt.Printf("║  Throughput              : %-10.2f tasks/sec      ║\n", m.Throughput)
	fmt.Printf("║  Wall Clock Time         : %-20s  ║\n", fmtDur(m.TotalWallClockTime))

	if m.ErrorTasks > 0 {
		fmt.Printf("╠══════════════════════════════════════════════════╣\n")
		fmt.Printf("║  ERROR BREAKDOWN                                 ║\n")
		for errType, count := range m.ErrorBreakdown {
			fmt.Printf("║  - %-35s : %-4d ║\n", errType, count)
		}
	}

	fmt.Printf("╚══════════════════════════════════════════════════╝\n")
}

func fmtDur(d time.Duration) string {
	if d < time.Microsecond {
		return fmt.Sprintf("%dns", d.Nanoseconds())
	}
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fµs", float64(d.Nanoseconds())/1000)
	}
	if d < time.Second {
		return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000)
	}
	return fmt.Sprintf("%.3fs", d.Seconds())
}
