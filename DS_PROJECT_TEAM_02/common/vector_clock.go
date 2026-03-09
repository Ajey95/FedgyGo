package common

import (
	"fmt"
	"strings"
	"sync"
)

// VectorClock implements Fidge/Mattern vector clocks for causal ordering
// in a distributed system.
//
// Each node has its own counter. On send: increment own counter.
// On receive: take element-wise max of both clocks, then increment own counter.
//
// If VC_A < VC_B then event A causally preceded event B.
// If neither VC_A ≤ VC_B nor VC_B ≤ VC_A then events are concurrent.
type VectorClock struct {
	mu     sync.Mutex
	clocks map[string]int
}

// NewVectorClock creates an empty vector clock.
func NewVectorClock() VectorClock {
	return VectorClock{clocks: make(map[string]int)}
}

// Copy returns a deep copy (safe to send over the wire).
func (vc *VectorClock) Copy() map[string]int {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	out := make(map[string]int, len(vc.clocks))
	for k, v := range vc.clocks {
		out[k] = v
	}
	return out
}

// Increment increments this node's local counter — call before sending a message.
func (vc *VectorClock) Increment(nodeID string) {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	vc.clocks[nodeID]++
}

// Merge updates the clock by taking element-wise max with the received clock,
// then increments own counter.  Call on receipt of a message.
func (vc *VectorClock) Merge(received map[string]int, ownNodeID string) {
	vc.mu.Lock()
	defer vc.mu.Unlock()
	for node, t := range received {
		if t > vc.clocks[node] {
			vc.clocks[node] = t
		}
	}
	vc.clocks[ownNodeID]++
}

// HappenedBefore returns true if vc ≤ other (vc causally preceded other).
func HappenedBefore(a, b map[string]int) bool {
	// a ≤ b iff for every key k: a[k] ≤ b[k]
	atLeastOneLess := false
	// Collect all keys
	keys := make(map[string]struct{})
	for k := range a {
		keys[k] = struct{}{}
	}
	for k := range b {
		keys[k] = struct{}{}
	}
	for k := range keys {
		av, bv := a[k], b[k]
		if av > bv {
			return false // a[k] > b[k] → a cannot have happened before b
		}
		if av < bv {
			atLeastOneLess = true
		}
	}
	return atLeastOneLess // strict ≤ (not equal)
}

// Concurrent returns true if neither clock happened before the other.
func Concurrent(a, b map[string]int) bool {
	return !HappenedBefore(a, b) && !HappenedBefore(b, a)
}

// Format prints the vector clock in a human-readable form.
func FormatVC(vc map[string]int) string {
	if len(vc) == 0 {
		return "{}"
	}
	parts := make([]string, 0, len(vc))
	for k, v := range vc {
		shortK := k
		shortK = strings.ReplaceAll(shortK, "mp-edge-", "e")
		shortK = strings.ReplaceAll(shortK, "aggregator", "agg")
		if strings.HasPrefix(shortK, "fog@") {
			if idx := strings.LastIndex(shortK, ":"); idx != -1 {
				shortK = "f" + shortK[idx+1:]
			} else {
				shortK = "fog"
			}
		}
		parts = append(parts, fmt.Sprintf("%s:%d", shortK, v))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}
