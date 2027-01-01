package mysqlstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// Snapshot returns tasks, the current attempt/device view, and the latest
// committed event cursor from one REPEATABLE READ transaction. SSE clients can
// subscribe after this cursor without losing events committed at the boundary.
func (s *Store) Snapshot(ctx context.Context) (*domain.StateSnapshot, error) {
	snapshot := &domain.StateSnapshot{Tasks: []domain.TaskDetail{}, Nodes: []domain.NodeState{}}
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx,
			"SELECT COALESCE(MAX(event_id), 0) FROM events",
		).Scan(&snapshot.Cursor); err != nil {
			return fmt.Errorf("read snapshot cursor: %w", err)
		}

		rows, err := tx.QueryContext(ctx, "SELECT task_id FROM tasks ORDER BY task_id")
		if err != nil {
			return fmt.Errorf("list snapshot tasks: %w", err)
		}
		var taskIDs []uint64
		for rows.Next() {
			var taskID uint64
			if err := rows.Scan(&taskID); err != nil {
				rows.Close()
				return fmt.Errorf("scan snapshot task id: %w", err)
			}
			taskIDs = append(taskIDs, taskID)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate snapshot task ids: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("close snapshot task ids: %w", err)
		}
		for _, taskID := range taskIDs {
			detail, err := s.getTaskDetail(ctx, tx, taskID)
			if err != nil {
				return err
			}
			snapshot.Tasks = append(snapshot.Tasks, *detail)
		}

		nodeRows, err := tx.QueryContext(ctx, `
			SELECT node_id, status FROM nodes ORDER BY node_id`)
		if err != nil {
			return fmt.Errorf("query snapshot nodes: %w", err)
		}
		nodeIndex := make(map[string]int)
		for nodeRows.Next() {
			var node domain.NodeState
			if err := nodeRows.Scan(&node.NodeID, &node.Status); err != nil {
				nodeRows.Close()
				return fmt.Errorf("scan snapshot node: %w", err)
			}
			node.Devices = []domain.DeviceState{}
			nodeIndex[node.NodeID] = len(snapshot.Nodes)
			snapshot.Nodes = append(snapshot.Nodes, node)
		}
		if err := nodeRows.Err(); err != nil {
			nodeRows.Close()
			return fmt.Errorf("iterate snapshot nodes: %w", err)
		}
		if err := nodeRows.Close(); err != nil {
			return fmt.Errorf("close snapshot nodes: %w", err)
		}

		deviceRows, err := tx.QueryContext(ctx, `
			SELECT d.node_id, d.device_id, d.gpu_model, d.memory_mb, d.status,
			       o.task_id, o.attempt, t.name
			  FROM devices d
			  LEFT JOIN device_occupancy o
			    ON o.node_id = d.node_id AND o.device_id = d.device_id
			  LEFT JOIN tasks t ON t.task_id = o.task_id
			 ORDER BY d.node_id, d.device_id`)
		if err != nil {
			return fmt.Errorf("query snapshot devices: %w", err)
		}
		for deviceRows.Next() {
			var (
				device   domain.DeviceState
				taskID   sql.NullInt64
				attempt  sql.NullInt64
				taskName sql.NullString
			)
			if err := deviceRows.Scan(
				&device.NodeID, &device.DeviceID, &device.GPUModel, &device.MemoryMB, &device.Status,
				&taskID, &attempt, &taskName,
			); err != nil {
				deviceRows.Close()
				return fmt.Errorf("scan snapshot device: %w", err)
			}
			device.TaskID = nullableUint64(taskID)
			device.Attempt = nullableInt(attempt)
			device.TaskName = nullableString(taskName)
			if device.DeviceID == 0 {
				device.PoolLabel = "dedicated"
			} else {
				device.PoolLabel = "general"
			}
			if index, ok := nodeIndex[device.NodeID]; ok {
				snapshot.Nodes[index].Devices = append(snapshot.Nodes[index].Devices, device)
			}
		}
		if err := deviceRows.Err(); err != nil {
			deviceRows.Close()
			return fmt.Errorf("iterate snapshot devices: %w", err)
		}
		return deviceRows.Close()
	})
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}
