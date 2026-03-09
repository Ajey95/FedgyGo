package common

import (
	"ds_project/config"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// ExecutionLog represents the entire run's output and configuration
type ExecutionLog struct {
	SessionID string         `json:"session_id"`
	Model     string         `json:"model"`
	Timestamp string         `json:"timestamp"`
	Config    *config.Config `json:"config"`
	Metrics   Metrics        `json:"metrics"`
	Results   []Result       `json:"results"`
}

// ExportResults saves the execution data to a JSON file in the execution_logs folder
func ExportResults(modelName string, cfg *config.Config, metrics Metrics, results []Result) {
	// Generate a unique session ID based on Unix timestamp
	sessionID := time.Now().Unix()

	// Create the execution_logs directory if it doesn't exist
	dir := "execution_logs"
	if err := os.MkdirAll(dir, 0755); err != nil {
		fmt.Printf("[ERROR] Cannot create %s directory: %v\n", dir, err)
		return
	}

	modelSlug := "shared_memory"
	if modelName == "Message Passing Model (HTTP)" {
		modelSlug = "message_passing"
	}

	// Format: execution_logs/session[123456789]_shared_memory_2e_3w_5t.json
	filename := fmt.Sprintf("session[%d]_%s_%de_%dw_%dt.json",
		sessionID, modelSlug, cfg.NumEdgeNodes, cfg.NumFogWorkers, cfg.NumTasksEach)

	filepath := filepath.Join(dir, filename)

	stats := ExecutionLog{
		SessionID: fmt.Sprintf("%d", sessionID),
		Model:     modelName,
		Timestamp: time.Now().Format(time.RFC3339),
		Config:    cfg,
		Metrics:   metrics,
		Results:   results,
	}

	file, err := os.Create(filepath)
	if err != nil {
		fmt.Printf("[ERROR] Failed to output results to JSON: %v\n", err)
		return
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(stats); err != nil {
		fmt.Printf("[ERROR] Failed to encode JSON output: %v\n", err)
		return
	}

	fmt.Printf("\n[INFO] Execution details (tasks, payloads, results) saved to:\n  -> %s\n", filepath)
}
