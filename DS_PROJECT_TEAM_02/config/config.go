package config

// Config holds all runtime configuration for the system
type Config struct {
	// Edge Node config
	NumEdgeNodes int
	NumTasksEach int // tasks each edge node generates

	// Fog Node config
	NumFogWorkers int

	// Message Passing hosts & ports
	FogHost        string // IP/hostname of the machine running Fog server
	FogPort        int    // HTTP port for Fog server
	AggregatorHost string // IP/hostname of the machine running Aggregator
	AggregatorPort int    // HTTP port for Aggregator server

	// Redis (Shared Memory) config
	RedisAddr string // e.g. "192.168.x.10:6379" or "localhost:6379"

	// Behaviour
	Verbose            bool
	BaseSeed           int64   // Used to deterministically generate the exactly identical tasks across both models
	FaultInjectionRate float64 // Probability (0.0 to 1.0) of a simulated failure
}

// Default returns a sensible default configuration
func Default() *Config {
	return &Config{
		NumEdgeNodes:       3,
		NumTasksEach:       10,
		NumFogWorkers:      5,
		FogHost:            "localhost",
		FogPort:            8081,
		AggregatorHost:     "localhost",
		AggregatorPort:     8082,
		RedisAddr:          "localhost:6379",
		Verbose:            true,
		FaultInjectionRate: 0.15, // 15% chance to simulate a system failure
	}
}

// TotalTasks returns the total number of tasks that will be generated
func (c *Config) TotalTasks() int {
	return c.NumEdgeNodes * c.NumTasksEach
}
