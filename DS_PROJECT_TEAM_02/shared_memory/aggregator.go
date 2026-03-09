package shared_memory

import (
	"ds_project/common"
	"ds_project/config"
	"time"
)

// Aggregator reads the shared result store and computes metrics
type Aggregator struct {
	cfg *config.Config
	log *common.Logger
}

// NewAggregator creates an aggregator
func NewAggregator(cfg *config.Config) *Aggregator {
	return &Aggregator{
		cfg: cfg,
		log: common.NewLogger("Aggregator", "yellow"),
	}
}

// Aggregate computes and prints metrics from the completed results
func (a *Aggregator) Aggregate(results []common.Result, wallClock time.Duration) common.Metrics {
	a.log.Info("Aggregating %d results...", len(results))

	// Per-type breakdown
	typeCounts := make(map[common.TaskType]int)
	typeErrors := make(map[common.TaskType]int)
	for _, r := range results {
		typeCounts[r.TaskType]++
		if r.HasError {
			typeErrors[r.TaskType]++
		}
	}

	if a.cfg.Verbose {
		a.log.Info("Task type breakdown:")
		for _, tt := range []common.TaskType{
			common.TaskSquare, common.TaskFactorial, common.TaskPrime,
			common.TaskSort, common.TaskMax, common.TaskMin,
		} {
			if count := typeCounts[tt]; count > 0 {
				a.log.Info("  %-12s : %d tasks, %d errors", tt, count, typeErrors[tt])
			}
		}
	}

	metrics := common.ComputeMetrics(results, a.cfg.TotalTasks(), wallClock, "shared")
	return metrics
}
