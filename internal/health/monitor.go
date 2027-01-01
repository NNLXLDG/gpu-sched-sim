package health

import (
	"context"
	"log/slog"
	"time"

	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

type Monitor struct {
	store     *mysqlstore.Store
	policy    mysqlstore.HealthPolicy
	interval  time.Duration
	logger    *slog.Logger
	onExpired func()
}

func NewMonitor(
	store *mysqlstore.Store,
	policy mysqlstore.HealthPolicy,
	interval time.Duration,
	logger *slog.Logger,
	onExpired func(),
) *Monitor {
	if interval <= 0 {
		interval = time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Monitor{
		store: store, policy: policy, interval: interval,
		logger: logger, onExpired: onExpired,
	}
}

func (m *Monitor) CheckNow(ctx context.Context) (*mysqlstore.HealthCheckResult, error) {
	result, err := m.store.CheckHealth(ctx, m.policy)
	if err != nil {
		return nil, err
	}
	if result.Expired > 0 && m.onExpired != nil {
		m.onExpired()
	}
	return result, nil
}

// Run performs the health tick immediately and then at the configured
// low-frequency cadence. A monitor error is logged and retried next tick; it
// never stops allocation or event delivery.
func (m *Monitor) Run(ctx context.Context) {
	m.checkSafely(ctx)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.checkSafely(ctx)
		}
	}
}

func (m *Monitor) checkSafely(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	result, err := m.CheckNow(ctx)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Error("health monitor failed", "error", err)
		}
		return
	}
	if result.Stale+result.Stalled+result.Recovered+result.Expired > 0 {
		m.logger.Info("health monitor changes",
			"checked", result.Checked, "stale", result.Stale, "stalled", result.Stalled,
			"recovered", result.Recovered, "expired", result.Expired,
		)
	}
}
