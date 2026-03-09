package shared_memory

import (
	"context"
	"ds_project/common"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis key names — these are the shared memory "addresses"
const (
	keyResultStore = "sm:results" // Shared Result Store (List)
	keyLockPrefix  = "sm:lock:"   // Distributed Mutex  (String, SET NX)
	numShards      = 3            // Number of partitions for Consistent Hashing
)

// GetShardKey uses Consistent Hashing (CRC32) to map a TaskID to a specific Redis list shard.
func GetShardKey(taskID string) string {
	hash := crc32.ChecksumIEEE([]byte(taskID))
	shardID := hash % numShards
	return fmt.Sprintf("sm:tasks:shard-%d", shardID)
}

// RedisStore is the cross-machine implementation of shared memory using Redis.
// It maps OS shared-memory primitives onto Redis data structures:
//
//	Shared Task Queue       → Redis List (RPUSH / BLMOVE)
//	Shared Result Store     → Redis List (RPUSH / LRANGE)
//	Mutex / sem_wait()      → BLMOVE blocks until data is available
//	pthread_mutex_lock()    → SET NX with TTL
//	pthread_mutex_unlock()  → DEL
type RedisStore struct {
	client *redis.Client
	log    *common.Logger
}

// NewRedisStore creates and pings a Redis-backed shared memory store.
// redisAddr: e.g. "192.168.x.10:6379" or "localhost:6379"
func NewRedisStore(redisAddr string) (*RedisStore, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.Ping(ctx).Result(); err != nil {
		return nil, fmt.Errorf("cannot connect to Redis at %s: %w", redisAddr, err)
	}

	log := common.NewLogger("RedisStore", "blue")
	log.Info("Connected to Redis shared memory at %s", redisAddr)

	return &RedisStore{client: client, log: log}, nil
}

// Close releases the Redis connection.
func (s *RedisStore) Close() {
	s.client.Close()
}

// FlushQueues clears the task queue shards and result store (call at start of each run).
func (s *RedisStore) FlushQueues() {
	ctx := context.Background()
	keys := []string{keyResultStore}
	for i := 0; i < numShards; i++ {
		keys = append(keys, fmt.Sprintf("sm:tasks:shard-%d", i))
	}
	// Also clear locks and processing queues
	iter := s.client.Scan(ctx, 0, "sm:*", 0).Iterator()
	for iter.Next(ctx) {
		s.client.Del(ctx, iter.Val())
	}
	s.log.Info("Shared memory flushed (all shards + results cleared)")
}

// ── Shared Task Queue operations ──────────────────────────────────────────────

// PushTask writes a task into a specific Shared Task Queue Shard using Consistent Hashing.
func (s *RedisStore) PushTask(task common.Task) error {
	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("PushTask marshal: %w", err)
	}
	shardKey := GetShardKey(task.ID)
	ctx := context.Background()
	return s.client.RPush(ctx, shardKey, data).Err()
}

// PopTask uses BLMOVE to atomically pop a task from ANY shard and push it to a private processing queue.
func (s *RedisStore) PopTask(timeout time.Duration, workerID string) (common.Task, string, bool) {
	ctx := context.Background()

	processingKey := fmt.Sprintf("sm:processing:%s", workerID)

	// Since BLMOVE only takes one source list, we have to poll the shards iteratively.
	// We'll cycle through the shards (plus the legacy un-sharded queue) with a small block timeout.
	legacyKey := "sm:tasks"

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// 1. Check legacy un-sharded queue (for rolling upgrades/backwards compatibility)
		val, err := s.client.BLMove(ctx, legacyKey, processingKey, "LEFT", "RIGHT", 1*time.Second).Result()
		if err == nil {
			var task common.Task
			if err := json.Unmarshal([]byte(val), &task); err == nil {
				s.Heartbeat(workerID)
				return task, legacyKey, true
			}
		}

		// 2. Check the Consistent Hashing Shards
		for i := 0; i < numShards; i++ {
			shardKey := fmt.Sprintf("sm:tasks:shard-%d", i)

			// Try BLMOVE for 1 second on this shard
			val, err := s.client.BLMove(ctx, shardKey, processingKey, "LEFT", "RIGHT", 1*time.Second).Result()
			if err == nil {
				// We successfully popped a task!
				var task common.Task
				if err := json.Unmarshal([]byte(val), &task); err != nil {
					s.log.Error("PopTask unmarshal error: %v", err)
					return common.Task{}, "", false
				}
				// Set heartbeat since worker is now actively processing
				s.Heartbeat(workerID)
				return task, shardKey, true
			}
		}
	}

	// Timeout
	return common.Task{}, "", false
}

// AckTask removes the task from the private processing queue once it's successfully finished.
func (s *RedisStore) AckTask(workerID string, task common.Task) {
	ctx := context.Background()
	processingKey := fmt.Sprintf("sm:processing:%s", workerID)
	data, _ := json.Marshal(task)
	s.client.LRem(ctx, processingKey, 1, data)
}

// Heartbeat writes a TTL key to Redis indicating the worker is alive.
func (s *RedisStore) Heartbeat(workerID string) {
	ctx := context.Background()
	s.client.Set(ctx, fmt.Sprintf("sm:worker_heartbeat:%s", workerID), "alive", 5*time.Second)
}

// ── Shared Result Store operations ────────────────────────────────────────────

// PushResult appends a result to the Shared Result Store.
// Analogous to: mutex_lock() + write to shared result buffer + mutex_unlock().
// Redis RPUSH is atomic — no separate lock needed for appending.
func (s *RedisStore) PushResult(result common.Result) error {
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("PushResult marshal: %w", err)
	}
	ctx := context.Background()
	return s.client.RPush(ctx, keyResultStore, data).Err()
}

// GetAllResults reads the entire Shared Result Store.
// Analogous to: mutex_lock() + read entire shared buffer + mutex_unlock().
func (s *RedisStore) GetAllResults() ([]common.Result, error) {
	ctx := context.Background()
	vals, err := s.client.LRange(ctx, keyResultStore, 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("GetAllResults: %w", err)
	}
	results := make([]common.Result, 0, len(vals))
	for _, v := range vals {
		var r common.Result
		if err := json.Unmarshal([]byte(v), &r); err != nil {
			s.log.Error("GetAllResults unmarshal: %v", err)
			continue
		}
		results = append(results, r)
	}
	return results, nil
}

// ResultCount returns how many results have been stored so far.
func (s *RedisStore) ResultCount() int64 {
	ctx := context.Background()
	n, _ := s.client.LLen(ctx, keyResultStore).Result()
	return n
}

// ── Distributed Mutex ─────────────────────────────────────────────────────────

// Lock tries to acquire a named mutex. Returns true if acquired.
// Analogous to: pthread_mutex_trylock() — uses Redis SET NX (Set if Not eXists).
// TTL prevents deadlocks if the process crashes while holding the lock.
func (s *RedisStore) Lock(name string, ttl time.Duration) bool {
	ctx := context.Background()
	ok, err := s.client.SetNX(ctx, keyLockPrefix+name, "1", ttl).Result()
	return err == nil && ok
}

// Unlock releases a named mutex.
// Analogous to: pthread_mutex_unlock().
func (s *RedisStore) Unlock(name string) {
	ctx := context.Background()
	s.client.Del(ctx, keyLockPrefix+name)
}

// ── Distributed Leader Election & Reliable Queuing Auditor ──────────────────────────

// TryAcquireLeader attempts to become the leader.
// Returns true if this worker is currently the leader.
func (s *RedisStore) TryAcquireLeader(workerID string) bool {
	ctx := context.Background()
	// Try to set the `sm:leader` key. If we succeed (NX), we are leader for 5 seconds.
	ok, _ := s.client.SetNX(ctx, "sm:leader", workerID, 5*time.Second).Result()
	if ok {
		return true // We just became the leader
	}

	// If we didn't acquire it, check if we ALREADY hold it (e.g. extending our lease)
	currentLeader, _ := s.client.Get(ctx, "sm:leader").Result()
	if currentLeader == workerID {
		// We are already the leader, extend our lease!
		s.client.Expire(ctx, "sm:leader", 5*time.Second)
		return true
	}

	return false
}

// ReclaimLostTasks scans the `sm:processing:*` queues for dead workers
// (workers who haven't updated their `sm:worker_heartbeat`) and pushes
// their abandoned tasks back into the main shards. Returns number of tasks reclaimed.
func (s *RedisStore) ReclaimLostTasks(myWorkerID string) int {
	ctx := context.Background()
	reclaimedCount := 0

	// 1. Find all processing queues
	iter := s.client.Scan(ctx, 0, "sm:processing:*", 0).Iterator()
	for iter.Next(ctx) {
		queueName := iter.Val()

		// sm:processing:fog-worker-3 -> fog-worker-3
		targetWorkerID := queueName[len("sm:processing:"):]

		// Skip ourselves, we know we are alive
		if targetWorkerID == myWorkerID {
			continue
		}

		// 2. Check if this worker is dead (missing heartbeat)
		heartbeatKey := fmt.Sprintf("sm:worker_heartbeat:%s", targetWorkerID)
		exists, _ := s.client.Exists(ctx, heartbeatKey).Result()
		if exists > 0 {
			// Worker is still alive, ignore their private queue
			continue
		}

		// 3. DEAD WORKER DETECTED! Reclaim all tasks in their processing queue.
		for {
			// Safely pop from the dead worker's queue (LPOP)
			val, err := s.client.LPop(ctx, queueName).Result()
			if err != nil {
				// Queue is empty now
				break
			}

			// We found an abandoned task! Parse it.
			var task common.Task
			if err := json.Unmarshal([]byte(val), &task); err != nil {
				continue
			}

			s.log.Warn("LEADER: Reclaiming abandoned %s task %s from dead worker %s", task.Type, task.ID, targetWorkerID)

			// 4. Push it back into the main shards using Consistent Hashing
			s.PushTask(task)
			reclaimedCount++

			// Track leader reclaims globally for the Aggregator Report
			s.client.Incr(ctx, "sm:metrics:reclaimed_tasks")
		}
	}
	return reclaimedCount
}
