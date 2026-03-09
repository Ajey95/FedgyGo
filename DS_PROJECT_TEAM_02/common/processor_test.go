package common

import (
	"testing"
	"time"
)

// ─── ProcessTask Tests ───────────────────────────────────────────────────────

func TestSquare_Normal(t *testing.T) {
	task := Task{ID: "t1", Type: TaskSquare, IntPayload: 5}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 25 {
		t.Errorf("expected 25, got %d (err: %v)", i, err)
	}
}

func TestSquare_Zero(t *testing.T) {
	task := Task{ID: "t2", Type: TaskSquare, IntPayload: 0}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 0 {
		t.Errorf("expected 0, got %d (err: %v)", i, err)
	}
}

func TestSquare_Negative(t *testing.T) {
	task := Task{ID: "t3", Type: TaskSquare, IntPayload: -7}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 49 {
		t.Errorf("expected 49, got %d (err: %v)", i, err)
	}
}

func TestSquare_Overflow(t *testing.T) {
	task := Task{ID: "t4", Type: TaskSquare, IntPayload: 4000000000}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected overflow error, got nil")
	}
}

func TestFactorial_Zero(t *testing.T) {
	task := Task{ID: "t5", Type: TaskFactorial, IntPayload: 0}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 1 {
		t.Errorf("expected 1, got %d (err: %v)", i, err)
	}
}

func TestFactorial_Normal(t *testing.T) {
	task := Task{ID: "t6", Type: TaskFactorial, IntPayload: 5}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 120 {
		t.Errorf("expected 120, got %d (err: %v)", i, err)
	}
}

func TestFactorial_Negative(t *testing.T) {
	task := Task{ID: "t7", Type: TaskFactorial, IntPayload: -3}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected error for negative factorial, got nil")
	}
}

func TestFactorial_Overflow(t *testing.T) {
	task := Task{ID: "t8", Type: TaskFactorial, IntPayload: 21}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected overflow error for factorial(21), got nil")
	}
}

func TestPrime_IsPrime(t *testing.T) {
	primes := []int{2, 3, 5, 7, 11, 13, 17, 97}
	for _, n := range primes {
		task := Task{ID: "tp", Type: TaskPrime, IntPayload: n}
		_, _, b, _, _, err := ProcessTask(task)
		if err != nil || !b {
			t.Errorf("expected %d to be prime, got isPrime=%v err=%v", n, b, err)
		}
	}
}

func TestPrime_NotPrime(t *testing.T) {
	notPrimes := []int{0, 1, 4, 6, 8, 9, 15, 100}
	for _, n := range notPrimes {
		task := Task{ID: "tnp", Type: TaskPrime, IntPayload: n}
		_, _, b, _, _, err := ProcessTask(task)
		if err != nil || b {
			t.Errorf("expected %d to NOT be prime, got isPrime=%v err=%v", n, b, err)
		}
	}
}

func TestPrime_Negative(t *testing.T) {
	task := Task{ID: "tn", Type: TaskPrime, IntPayload: -5}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected error for negative prime check")
	}
}

func TestSort_Normal(t *testing.T) {
	task := Task{ID: "ts1", Type: TaskSort, ListPayload: []int{5, 2, 8, 1, 9}}
	_, list, _, _, _, err := ProcessTask(task)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := []int{1, 2, 5, 8, 9}
	for i, v := range expected {
		if list[i] != v {
			t.Errorf("sort mismatch at index %d: got %d want %d", i, list[i], v)
		}
	}
}

func TestSort_SingleElement(t *testing.T) {
	task := Task{ID: "ts2", Type: TaskSort, ListPayload: []int{42}}
	_, list, _, _, _, err := ProcessTask(task)
	if err != nil || len(list) != 1 || list[0] != 42 {
		t.Errorf("single element sort failed: %v %v", list, err)
	}
}

func TestSort_Empty(t *testing.T) {
	task := Task{ID: "ts3", Type: TaskSort, ListPayload: []int{}}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected error for empty sort list")
	}
}

func TestMax_Normal(t *testing.T) {
	task := Task{ID: "tmax", Type: TaskMax, ListPayload: []int{3, 1, 4, 1, 5, 9, 2, 6}}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 9 {
		t.Errorf("expected max=9, got %d (err: %v)", i, err)
	}
}

func TestMax_NegativeValues(t *testing.T) {
	task := Task{ID: "tmax2", Type: TaskMax, ListPayload: []int{-5, -2, -8, -1}}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != -1 {
		t.Errorf("expected max=-1, got %d (err: %v)", i, err)
	}
}

func TestMax_Empty(t *testing.T) {
	task := Task{ID: "tmax3", Type: TaskMax, ListPayload: []int{}}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected error for empty max list")
	}
}

func TestMin_Normal(t *testing.T) {
	task := Task{ID: "tmin", Type: TaskMin, ListPayload: []int{3, 1, 4, 1, 5, 9}}
	i, _, _, _, _, err := ProcessTask(task)
	if err != nil || i != 1 {
		t.Errorf("expected min=1, got %d (err: %v)", i, err)
	}
}

func TestMin_Empty(t *testing.T) {
	task := Task{ID: "tmin2", Type: TaskMin, ListPayload: []int{}}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected error for empty min list")
	}
}

func TestUnknownTaskType(t *testing.T) {
	task := Task{ID: "tu", Type: TaskType("unknown")}
	_, _, _, _, _, err := ProcessTask(task)
	if err == nil {
		t.Error("expected error for unknown task type")
	}
}

// ─── Metrics Tests ───────────────────────────────────────────────────────────

func makeResult(id string, dur, lat time.Duration, hasErr bool) Result {
	now := time.Now()
	return Result{
		TaskID:    id,
		StartTime: now,
		EndTime:   now.Add(dur),
		Duration:  dur,
		Latency:   lat,
		HasError:  hasErr,
	}
}

func TestComputeMetrics_Empty(t *testing.T) {
	m := ComputeMetrics(nil, 0, time.Second, "shared")
	if m.TotalTasks != 0 || m.Throughput != 0 {
		t.Errorf("expected zeros for empty results, got %+v", m)
	}
}

func TestComputeMetrics_AllSuccess(t *testing.T) {
	results := []Result{
		makeResult("r1", 10*time.Millisecond, 15*time.Millisecond, false),
		makeResult("r2", 20*time.Millisecond, 25*time.Millisecond, false),
	}
	m := ComputeMetrics(results, 2, 100*time.Millisecond, "shared")
	if m.TotalTasks != 2 {
		t.Errorf("expected 2 total tasks, got %d", m.TotalTasks)
	}
	if m.ErrorTasks != 0 {
		t.Errorf("expected 0 error tasks, got %d", m.ErrorTasks)
	}
	if m.ErrorRate != 0 {
		t.Errorf("expected 0%% error rate, got %.2f%%", m.ErrorRate)
	}
	if m.CompletedTasks != 2 {
		t.Errorf("expected 2 completed, got %d", m.CompletedTasks)
	}
}

func TestComputeMetrics_WithErrors(t *testing.T) {
	results := []Result{
		makeResult("r1", 10*time.Millisecond, 15*time.Millisecond, false),
		makeResult("r2", 5*time.Millisecond, 8*time.Millisecond, true),
		makeResult("r3", 20*time.Millisecond, 22*time.Millisecond, true),
	}
	m := ComputeMetrics(results, 3, time.Second, "shared")
	if m.TotalTasks != 3 {
		t.Errorf("expected 3 tasks, got %d", m.TotalTasks)
	}
	if m.ErrorTasks != 2 {
		t.Errorf("expected 2 errors, got %d", m.ErrorTasks)
	}
	expectedRate := float64(2) / float64(3) * 100
	if m.ErrorRate < expectedRate-0.01 || m.ErrorRate > expectedRate+0.01 {
		t.Errorf("expected error rate %.2f%%, got %.2f%%", expectedRate, m.ErrorRate)
	}
}

func TestComputeMetrics_Throughput(t *testing.T) {
	results := []Result{
		makeResult("r1", 10*time.Millisecond, 10*time.Millisecond, false),
		makeResult("r2", 10*time.Millisecond, 10*time.Millisecond, false),
	}
	wallClock := 2 * time.Second
	m := ComputeMetrics(results, 2, wallClock, "shared")
	// 2 completed tasks / 2 seconds = 1.0 tasks/sec
	if m.Throughput < 0.99 || m.Throughput > 1.01 {
		t.Errorf("expected throughput ~1.0, got %.4f", m.Throughput)
	}
}

func TestComputeMetrics_MaxLatency(t *testing.T) {
	results := []Result{
		makeResult("r1", 1*time.Millisecond, 5*time.Millisecond, false),
		makeResult("r2", 1*time.Millisecond, 50*time.Millisecond, false),
		makeResult("r3", 1*time.Millisecond, 20*time.Millisecond, false),
	}
	m := ComputeMetrics(results, 3, time.Second, "shared")
	if m.MaxLatency != 50*time.Millisecond {
		t.Errorf("expected max latency 50ms, got %v", m.MaxLatency)
	}
}
