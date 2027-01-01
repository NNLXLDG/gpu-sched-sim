package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

const defaultMySQLDSN = "gpu_sched_sim:gpu_sched_sim@tcp(127.0.0.1:3306)/gpu_sched_sim?parseTime=true&loc=UTC&charset=utf8mb4&collation=utf8mb4_0900_ai_ci"

type Config struct {
	HTTPAddr                   string
	MySQLDSN                   string
	RabbitMQURL                string
	TopologyPrefix             string
	MaxDraftFiles              int
	MaxFileBytes               int64
	MaxTotalBytes              int64
	OutboxPollInterval         time.Duration
	OutboxBatchSize            int
	AnalyzerPrefetch           int
	AnalyzerMaxRetries         int
	StaticParserTimeout        time.Duration
	AIEndpoint                 string
	AIAPIKey                   string
	AIModel                    string
	AITimeout                  time.Duration
	PythonExecutable           string
	DefaultGPUMemoryMB         int
	MaxCandidateGPUs           int
	ExpansionBenefitThreshold  float64
	NodeID                     string
	BackoffUnit                time.Duration
	SkipProtectAfter           int
	RetryAlignment             time.Duration
	RetryScanInterval          time.Duration
	AllocationRecoveryInterval time.Duration
	DeviceMemoryMB             int
	DeviceModel                string
	HeartbeatInterval          time.Duration
	HealthStaleAfter           time.Duration
	HealthStalledAfter         time.Duration
	HealthCheckInterval        time.Duration
	UnclaimedTimeout           time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:                   env("GPU_SCHED_SIM_HTTP_ADDR", ":8000"),
		MySQLDSN:                   env("GPU_SCHED_SIM_MYSQL_DSN", defaultMySQLDSN),
		RabbitMQURL:                env("GPU_SCHED_SIM_RABBITMQ_URL", "amqp://gpu_sched_sim:gpu_sched_sim@127.0.0.1:5672/"),
		TopologyPrefix:             env("GPU_SCHED_SIM_TOPOLOGY_PREFIX", "gpu_sched_sim"),
		MaxDraftFiles:              128,
		MaxFileBytes:               2 << 20,
		MaxTotalBytes:              8 << 20,
		OutboxPollInterval:         time.Second,
		OutboxBatchSize:            50,
		AnalyzerPrefetch:           1,
		AnalyzerMaxRetries:         5,
		StaticParserTimeout:        5 * time.Second,
		AIEndpoint:                 os.Getenv("GPU_SCHED_SIM_AI_ENDPOINT"),
		AIAPIKey:                   os.Getenv("GPU_SCHED_SIM_AI_API_KEY"),
		AIModel:                    os.Getenv("GPU_SCHED_SIM_AI_MODEL"),
		AITimeout:                  30 * time.Second,
		PythonExecutable:           env("GPU_SCHED_SIM_PYTHON", "python3"),
		DefaultGPUMemoryMB:         16384,
		MaxCandidateGPUs:           3,
		ExpansionBenefitThreshold:  1.5,
		NodeID:                     env("GPU_SCHED_SIM_NODE_ID", "node-1"),
		BackoffUnit:                time.Second,
		SkipProtectAfter:           3,
		RetryAlignment:             0,
		RetryScanInterval:          time.Second,
		AllocationRecoveryInterval: 5 * time.Second,
		DeviceMemoryMB:             24576,
		DeviceModel:                env("GPU_SCHED_SIM_DEVICE_MODEL", "sim-gpu"),
		HeartbeatInterval:          2 * time.Second,
		HealthStaleAfter:           12 * time.Second,
		HealthStalledAfter:         15 * time.Minute,
		HealthCheckInterval:        time.Second,
		UnclaimedTimeout:           60 * time.Second,
	}
	if value := os.Getenv("GPU_SCHED_SIM_MAX_DRAFT_FILES"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return Config{}, fmt.Errorf("GPU_SCHED_SIM_MAX_DRAFT_FILES must be a positive integer")
		}
		cfg.MaxDraftFiles = parsed
	}
	if value := os.Getenv("GPU_SCHED_SIM_MAX_FILE_BYTES"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			return Config{}, fmt.Errorf("GPU_SCHED_SIM_MAX_FILE_BYTES must be a positive integer")
		}
		cfg.MaxFileBytes = parsed
	}
	if value := os.Getenv("GPU_SCHED_SIM_MAX_TOTAL_BYTES"); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			return Config{}, fmt.Errorf("GPU_SCHED_SIM_MAX_TOTAL_BYTES must be a positive integer")
		}
		cfg.MaxTotalBytes = parsed
	}
	if err := parseDuration("GPU_SCHED_SIM_OUTBOX_POLL_INTERVAL", &cfg.OutboxPollInterval); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_OUTBOX_BATCH_SIZE", &cfg.OutboxBatchSize); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_ANALYZER_PREFETCH", &cfg.AnalyzerPrefetch); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_ANALYZER_MAX_RETRIES", &cfg.AnalyzerMaxRetries); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_STATIC_TIMEOUT", &cfg.StaticParserTimeout); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_AI_TIMEOUT", &cfg.AITimeout); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_DEFAULT_GPU_MEMORY_MB", &cfg.DefaultGPUMemoryMB); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_MAX_CANDIDATE_GPUS", &cfg.MaxCandidateGPUs); err != nil {
		return Config{}, err
	}
	if value := os.Getenv("GPU_SCHED_SIM_EXPANSION_BENEFIT_THRESHOLD"); value != "" {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || parsed <= 0 {
			return Config{}, fmt.Errorf("GPU_SCHED_SIM_EXPANSION_BENEFIT_THRESHOLD must be positive")
		}
		cfg.ExpansionBenefitThreshold = parsed
	}
	if err := parseDuration("GPU_SCHED_SIM_BACKOFF_UNIT", &cfg.BackoffUnit); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_SKIP_PROTECT_AFTER", &cfg.SkipProtectAfter); err != nil {
		return Config{}, err
	}
	if err := parseNonNegativeDuration("GPU_SCHED_SIM_RETRY_ALIGNMENT", &cfg.RetryAlignment); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_RETRY_SCAN_INTERVAL", &cfg.RetryScanInterval); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_ALLOCATION_RECOVERY_INTERVAL", &cfg.AllocationRecoveryInterval); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt("GPU_SCHED_SIM_DEVICE_MEMORY_MB", &cfg.DeviceMemoryMB); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_HEARTBEAT_INTERVAL", &cfg.HeartbeatInterval); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_HEALTH_STALE_AFTER", &cfg.HealthStaleAfter); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_HEALTH_STALLED_AFTER", &cfg.HealthStalledAfter); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_HEALTH_CHECK_INTERVAL", &cfg.HealthCheckInterval); err != nil {
		return Config{}, err
	}
	if err := parseDuration("GPU_SCHED_SIM_UNCLAIMED_TIMEOUT", &cfg.UnclaimedTimeout); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func parseDuration(key string, target *time.Duration) error {
	value := os.Getenv(key)
	if value == "" {
		return nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return fmt.Errorf("%s must be a positive duration", key)
	}
	*target = parsed
	return nil
}

func parsePositiveInt(key string, target *int) error {
	value := os.Getenv(key)
	if value == "" {
		return nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fmt.Errorf("%s must be a positive integer", key)
	}
	*target = parsed
	return nil
}

func parseNonNegativeDuration(key string, target *time.Duration) error {
	value := os.Getenv(key)
	if value == "" {
		return nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed < 0 {
		return fmt.Errorf("%s must be a non-negative duration", key)
	}
	*target = parsed
	return nil
}
