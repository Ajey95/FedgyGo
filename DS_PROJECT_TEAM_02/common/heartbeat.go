package common

import (
	"fmt"
	"sync"
	"time"
)

// HeartbeatMsg is sent by fog workers to the aggregator periodically.
type HeartbeatMsg struct {
	NodeID         string    `json:"node_id"`
	SentAt         time.Time `json:"sent_at"`
	TasksProcessed int       `json:"tasks_processed"`
}

// NodeStatus is the aggregator's view of each fog node.
type NodeStatus struct {
	LastSeen       time.Time
	TasksProcessed int
	Suspected      bool // true if missed too many heartbeats
}

// FailureDetector implements a timeout-based φ-accrual-style failure detector.
// A node is "suspected" if no heartbeat arrives within SuspectTimeout.
//
// Academic basis: Chandra & Toueg, "Unreliable Failure Detectors for Reliable
// Distributed Systems" (JACM 1996).
type FailureDetector struct {
	mu             sync.RWMutex
	nodes          map[string]*NodeStatus
	SuspectTimeout time.Duration // how long without a heartbeat before suspecting
	Events         []string      // log of suspect/recover events
}

// NewFailureDetector creates a detector with the given suspect timeout.
func NewFailureDetector(timeout time.Duration) *FailureDetector {
	return &FailureDetector{
		nodes:          make(map[string]*NodeStatus),
		SuspectTimeout: timeout,
		Events:         make([]string, 0),
	}
}

// RecordHeartbeat records a heartbeat from a node.
func (fd *FailureDetector) RecordHeartbeat(msg HeartbeatMsg) {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	ns, exists := fd.nodes[msg.NodeID]
	if !exists {
		ns = &NodeStatus{}
		fd.nodes[msg.NodeID] = ns
	}

	wasSuspected := ns.Suspected
	ns.LastSeen = time.Now()
	ns.TasksProcessed = msg.TasksProcessed
	ns.Suspected = false

	if wasSuspected {
		event := fmt.Sprintf("RECOVER  node=%s (recovered after missed heartbeat)", msg.NodeID)
		fd.Events = append(fd.Events, event)
	}
}

// CheckNodes scans all known nodes and marks any that have exceeded the timeout.
// Call this periodically (e.g. every second).
func (fd *FailureDetector) CheckNodes() {
	fd.mu.Lock()
	defer fd.mu.Unlock()

	now := time.Now()
	for id, ns := range fd.nodes {
		if !ns.Suspected && now.Sub(ns.LastSeen) > fd.SuspectTimeout {
			ns.Suspected = true
			event := fmt.Sprintf("SUSPECT  node=%s (no heartbeat for >%.0fs)",
				id, fd.SuspectTimeout.Seconds())
			fd.Events = append(fd.Events, event)
		}
	}
}

// Summary returns a printable summary of all node statuses.
func (fd *FailureDetector) Summary() []string {
	fd.mu.RLock()
	defer fd.mu.RUnlock()

	lines := make([]string, 0, len(fd.nodes))
	for id, ns := range fd.nodes {
		status := "ACTIVE  ✓"
		if ns.Suspected {
			status = "SUSPECTED ✗"
		}
		since := time.Since(ns.LastSeen).Round(time.Millisecond)
		lines = append(lines, fmt.Sprintf("  %-30s  status=%-12s  tasks=%d  last_hb=%v ago",
			id, status, ns.TasksProcessed, since))
	}
	return lines
}

// SuspectCount returns how many nodes are currently suspected.
func (fd *FailureDetector) SuspectCount() int {
	fd.mu.RLock()
	defer fd.mu.RUnlock()
	n := 0
	for _, ns := range fd.nodes {
		if ns.Suspected {
			n++
		}
	}
	return n
}
