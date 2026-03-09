package shared_memory

import (
	"ds_project/common"
	"ds_project/config"
	"fmt"
	"math/rand"
	"time"
)

var taskTypes = []common.TaskType{
	common.TaskSquare,
	common.TaskFactorial,
	common.TaskPrime,
	common.TaskSort,
	common.TaskMax,
	common.TaskMin,
	// Heavy tasks
	common.TaskHash,
	common.TaskMatrix,
	common.TaskPrimeGen,
}

// EdgeNode generates tasks and writes them to the shared task queue.
// In local mode  → writes to a Go buffered channel (in-process shared memory).
// In Redis mode  → RPUSHes JSON tasks to the Redis "sm:tasks" list.
type EdgeNode struct {
	ID    string
	idNum int
	cfg   *config.Config
	log   *common.Logger

	// local mode
	taskCh chan<- common.Task

	// redis mode (nil in local mode)
	store *RedisStore
}

// NewEdgeNode creates an edge node for local (in-process) mode.
func NewEdgeNode(id int, cfg *config.Config, taskCh chan<- common.Task) *EdgeNode {
	return &EdgeNode{
		ID:     fmt.Sprintf("edge-%d", id),
		idNum:  id,
		cfg:    cfg,
		log:    common.NewLogger(fmt.Sprintf("Edge-%d", id), "blue"),
		taskCh: taskCh,
	}
}

// NewEdgeNodeRedis creates an edge node that writes tasks to Redis shared memory.
func NewEdgeNodeRedis(id int, cfg *config.Config, store *RedisStore) *EdgeNode {
	return &EdgeNode{
		ID:    fmt.Sprintf("edge-%d", id),
		idNum: id,
		cfg:   cfg,
		log:   common.NewLogger(fmt.Sprintf("Edge-%d", id), "blue"),
		store: store,
	}
}

// Run generates NumTasksEach tasks and pushes them to the shared task queue.
func (e *EdgeNode) Run() {
	e.log.Info("Starting — will generate %d tasks", e.cfg.NumTasksEach)

	// Deterministic seed — identical payloads across both models for fair comparison
	rng := rand.New(rand.NewSource(e.cfg.BaseSeed + int64(e.idNum)))

	for i := 0; i < e.cfg.NumTasksEach; i++ {
		task := e.generateTask(rng, i)
		e.log.Info("Submitting task %s (type=%s)", task.ID, task.Type)

		if e.store != nil {
			// Redis mode: RPUSH to shared task queue
			if err := e.store.PushTask(task); err != nil {
				e.log.Error("Failed to push task %s to Redis: %v", task.ID, err)
			}
		} else {
			// Local mode: write to buffered channel
			e.taskCh <- task
		}

		// Small jitter to simulate real sensor/request patterns
		time.Sleep(time.Duration(rng.Intn(5)) * time.Millisecond)
	}
	e.log.Success("Done generating all %d tasks", e.cfg.NumTasksEach)
}

// generateTask creates a random task with valid payloads
func (e *EdgeNode) generateTask(rng *rand.Rand, seq int) common.Task {
	taskType := taskTypes[rng.Intn(len(taskTypes))]
	id := fmt.Sprintf("%s-task-%d", e.ID, seq)

	task := common.Task{
		ID:         id,
		Type:       taskType,
		CreatedAt:  time.Now(),
		SourceNode: e.ID,
	}

	switch taskType {
	case common.TaskSquare:
		switch rng.Intn(5) {
		case 0:
			task.IntPayload = 0
		case 1:
			task.IntPayload = -rng.Intn(1000)
		default:
			task.IntPayload = rng.Intn(10000)
		}

	case common.TaskFactorial:
		switch rng.Intn(4) {
		case 0:
			task.IntPayload = 0
		case 1:
			task.IntPayload = -rng.Intn(5)
		case 2:
			task.IntPayload = rng.Intn(10) + 21
		default:
			task.IntPayload = rng.Intn(21)
		}

	case common.TaskPrime:
		switch rng.Intn(4) {
		case 0:
			task.IntPayload = 0
		case 1:
			task.IntPayload = 1
		case 2:
			task.IntPayload = 2
		default:
			task.IntPayload = rng.Intn(1000)
		}

	case common.TaskSort, common.TaskMax, common.TaskMin:
		size := rng.Intn(10) + 1
		list := make([]int, size)
		for j := range list {
			list[j] = rng.Intn(200) - 100
		}
		task.ListPayload = list

	case common.TaskHash:
		// Hash a string 10,000 to 50,000 times (heavy CPU burn)
		task.StringPayload = fmt.Sprintf("ds-payload-seed-%d", rng.Int())
		task.IntPayload = rng.Intn(40000) + 10000

	case common.TaskMatrix:
		// Multiply two NxN matrices (N from 30 to 70)
		n := rng.Intn(40) + 30
		mat := make([][]float64, n)
		for i := 0; i < n; i++ {
			mat[i] = make([]float64, n)
			for j := 0; j < n; j++ {
				mat[i][j] = rng.Float64() * 10.0
			}
		}
		task.MatrixPayload = mat

	case common.TaskPrimeGen:
		// Generate primes up to N (N from 10k to 50k)
		task.IntPayload = rng.Intn(40000) + 10000
	}

	return task
}
