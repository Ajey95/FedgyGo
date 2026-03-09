package message_passing

import (
	"bytes"
	"ds_project/common"
	"ds_project/config"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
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

// EdgeNodeMP sends tasks to the Fog server via HTTP POST
type EdgeNodeMP struct {
	ID     string
	idNum  int
	cfg    *config.Config
	log    *common.Logger
	fogURL string
	vc     common.VectorClock // vector clock for causal ordering
}

// NewEdgeNodeMP creates a new HTTP-based edge node
func NewEdgeNodeMP(id int, cfg *config.Config) *EdgeNodeMP {
	return &EdgeNodeMP{
		ID:     fmt.Sprintf("mp-edge-%d", id),
		idNum:  id,
		cfg:    cfg,
		log:    common.NewLogger(fmt.Sprintf("MPEdge-%d", id), "magenta"),
		fogURL: fmt.Sprintf("http://%s:%d/task", cfg.FogHost, cfg.FogPort),
		vc:     common.NewVectorClock(),
	}
}

// Run generates tasks and POSTs them to the fog server
func (e *EdgeNodeMP) Run() {
	e.log.Info("Starting — will send %d tasks to %s", e.cfg.NumTasksEach, e.fogURL)
	rng := rand.New(rand.NewSource(e.cfg.BaseSeed + int64(e.idNum)))

	for i := 0; i < e.cfg.NumTasksEach; i++ {
		task := e.generateTask(rng, i)
		// Vector Clock — SEND rule: increment own counter before sending
		e.vc.Increment(e.ID)
		task.VC = e.vc.Copy()
		e.sendTask(task)
		time.Sleep(time.Duration(rng.Intn(5)) * time.Millisecond)
	}
	e.log.Success("All %d tasks sent", e.cfg.NumTasksEach)
}

// sendTask POSTs a task to the fog server with exponential backoff retry
func (e *EdgeNodeMP) sendTask(task common.Task) {
	data, err := json.Marshal(task)
	if err != nil {
		e.log.Error("Failed to marshal task %s: %v", task.ID, err)
		return
	}

	backoff := 50 * time.Millisecond
	maxRetries := 5

	client := &http.Client{Timeout: 5 * time.Second}

	for attempt := 0; attempt < maxRetries; attempt++ {
		resp, err := client.Post(e.fogURL, "application/json", bytes.NewReader(data))
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusAccepted {
				if e.cfg.Verbose {
					e.log.Info("Task %s accepted by fog server", task.ID)
				}
				return
			}
			e.log.Warn("Task %s: fog returned status %d, retrying...", task.ID, resp.StatusCode)
		} else {
			e.log.Warn("Task %s: connection error (attempt %d/%d): %v", task.ID, attempt+1, maxRetries, err)
		}

		time.Sleep(backoff)
		backoff *= 2 // exponential backoff
	}

	e.log.Error("Task %s: failed after %d retries — task dropped", task.ID, maxRetries)
}

// generateTask creates a random task (same logic as shared memory edge node)
func (e *EdgeNodeMP) generateTask(rng *rand.Rand, seq int) common.Task {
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
