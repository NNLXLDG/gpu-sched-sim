package mysqlstore

import (
	"context"
	"database/sql"
	"fmt"
)

const defaultGPUCount = 4

// EnsureDefaultNode idempotently creates the single four-card demonstration
// node. Device 0 is the dedicated single-card slot and devices 1-3 are the
// general pool by ID convention. Existing rows are never overwritten, so a
// restart preserves operator changes and an already-created node remains
// untouched.
func (s *Store) EnsureDefaultNode(ctx context.Context, nodeID string, memoryMB int, model string) (bool, error) {
	if memoryMB <= 0 {
		memoryMB = 24576
	}
	if model == "" {
		model = "sim-gpu"
	}
	now := s.now()
	created := false
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `
			INSERT IGNORE INTO nodes(node_id, status, created_at, updated_at)
			VALUES (?, 'ONLINE', ?, ?)`, nodeID, now, now,
		)
		if err != nil {
			return fmt.Errorf("ensure default node: %w", err)
		}
		if rows, err := result.RowsAffected(); err == nil && rows > 0 {
			created = true
		}
		for deviceID := 0; deviceID < defaultGPUCount; deviceID++ {
			if _, err := tx.ExecContext(ctx, `
				INSERT IGNORE INTO devices(
					node_id, device_id, gpu_model, memory_mb, status, created_at, updated_at
				) VALUES (?, ?, ?, ?, 'ONLINE', ?, ?)`,
				nodeID, deviceID, model, memoryMB, now, now,
			); err != nil {
				return fmt.Errorf("ensure default device %s/%d: %w", nodeID, deviceID, err)
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return created, nil
}
