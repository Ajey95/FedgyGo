package common

import "time"

// TaskType defines the kind of computation a task requires
type TaskType string

const (
	TaskSquare    TaskType = "square"
	TaskFactorial TaskType = "factorial"
	TaskPrime     TaskType = "prime"
	TaskSort      TaskType = "sort"
	TaskMax       TaskType = "max"
	TaskMin       TaskType = "min"

	// Computationally heavy tasks
	TaskHash     TaskType = "hash"
	TaskMatrix   TaskType = "matrix"
	TaskPrimeGen TaskType = "prime_gen"
)

// Define specific Error Types requested by the rubric
const (
	ErrRaceCondition  = "Race Condition Error"
	ErrDeadlock       = "Deadlock Error"
	ErrDataCorruption = "Data Corruption Error"
	ErrLostTask       = "Lost Task Error" // Missing tasks in Shared Memory

	ErrMessageDelivery = "Message Delivery Failure" // Missing tasks in MP
	ErrMessageTimeout  = "Message Timeout Error"
	ErrMalformedMsg    = "Malformed Message Error"
	ErrResultDelivery  = "Result Delivery Failure"

	ErrTaskProcessing = "Task Processing Exception" // Math/business logic errors
)

// Task represents a unit of work submitted by an Edge Node
type Task struct {
	ID            string         `json:"id"`
	Type          TaskType       `json:"type"`
	IntPayload    int            `json:"int_payload,omitempty"`
	ListPayload   []int          `json:"list_payload,omitempty"`
	StringPayload string         `json:"string_payload,omitempty"`
	MatrixPayload [][]float64    `json:"matrix_payload,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	SourceNode    string         `json:"source_node"`
	VC            map[string]int `json:"vc,omitempty"` // Vector clock stamped by edge
}

// Result represents the outcome of processing a Task
type Result struct {
	TaskID       string         `json:"task_id"`
	TaskType     TaskType       `json:"task_type"`
	IntPayload   int            `json:"int_payload,omitempty"`
	ListPayload  []int          `json:"list_payload,omitempty"`
	IntResult    int64          `json:"int_result,omitempty"`
	ListResult   []int          `json:"list_result,omitempty"`
	BoolResult   bool           `json:"bool_result,omitempty"`
	StringResult string         `json:"string_result,omitempty"`
	MatrixResult [][]float64    `json:"matrix_result,omitempty"`
	ProcessedBy  string         `json:"processed_by"`
	StartTime    time.Time      `json:"start_time"`
	EndTime      time.Time      `json:"end_time"`
	Latency      time.Duration  `json:"latency"`
	Duration     time.Duration  `json:"duration"`
	ErrorType    string         `json:"error_type,omitempty"`
	ErrorMessage string         `json:"error_message,omitempty"`
	HasError     bool           `json:"has_error"`
	VC           map[string]int `json:"vc,omitempty"`           // Vector clock updated by fog
	IsDuplicate  bool           `json:"is_duplicate,omitempty"` // set by aggregator dedup
}
