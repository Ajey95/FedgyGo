package common

import (
	"math/rand"
	"sync"
	"time"
)

// FaultSchedule probabilistically injects specific system errors based on the configured rate.
// It is thread-safe for concurrent fog workers.
type FaultSchedule struct {
	rate     float64
	rng      *rand.Rand
	mu       sync.Mutex
	schedule []string
}

// NewSharedMemoryFaultSchedule returns a probabilistic error injector for the Shared Memory model.
func NewSharedMemoryFaultSchedule(rate float64) *FaultSchedule {
	return &FaultSchedule{
		rate: rate,
		rng:  rand.New(rand.NewSource(time.Now().UnixNano())),
		schedule: []string{
			ErrRaceCondition,
			ErrDeadlock,
			ErrDataCorruption,
			ErrLostTask,
		},
	}
}

// NewMessagePassingFaultSchedule returns a probabilistic error injector for the Message Passing model.
func NewMessagePassingFaultSchedule(rate float64) *FaultSchedule {
	return &FaultSchedule{
		rate: rate,
		rng:  rand.New(rand.NewSource(time.Now().UnixNano())),
		schedule: []string{
			ErrMessageDelivery,
			ErrMessageTimeout,
			ErrMalformedMsg,
			ErrResultDelivery,
		},
	}
}

// Next probabilistically decides whether to inject an error.
// Returns an empty string and false if processing should proceed normally.
func (f *FaultSchedule) Next() (string, bool) {
	if f.rate <= 0 {
		return "", false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rng.Float64() < f.rate {
		idx := f.rng.Intn(len(f.schedule))
		return f.schedule[idx], true
	}
	return "", false
}
