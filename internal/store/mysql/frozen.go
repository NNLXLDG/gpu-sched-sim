package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// FrozenVersion returns the immutable code/config snapshot for analysis. It
// does not start or participate in a write transaction.
func (s *Store) FrozenVersion(ctx context.Context, taskID uint64, codeVersion int) (*domain.FrozenVersion, error) {
	var snapshot *domain.FrozenVersion
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var (
			version  domain.FrozenVersion
			config   []byte
			codeHash []byte
		)
		err := tx.QueryRowContext(ctx, `
			SELECT task_id, code_version, config_version, entrypoint, config_json,
			       code_sha256, code_size_bytes, file_count
			  FROM task_versions
			 WHERE task_id = ? AND code_version = ?`, taskID, codeVersion,
		).Scan(
			&version.TaskID, &version.CodeVersion, &version.ConfigVersion, &version.Entrypoint,
			&config, &codeHash, &version.CodeSizeBytes, &version.FileCount,
		)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: frozen version %d for task %d", domain.ErrNotFound, codeVersion, taskID)
		}
		if err != nil {
			return fmt.Errorf("read frozen version: %w", err)
		}
		version.Config = json.RawMessage(config)
		version.CodeSHA256 = hex.EncodeToString(codeHash)

		rows, err := tx.QueryContext(ctx, `
			SELECT path, content, size_bytes, sha256
			  FROM task_code_files
			 WHERE task_id = ? AND code_version = ?
			 ORDER BY path`, taskID, codeVersion,
		)
		if err != nil {
			return fmt.Errorf("read frozen files: %w", err)
		}
		for rows.Next() {
			var (
				file   domain.FrozenCodeFile
				digest []byte
			)
			if err := rows.Scan(&file.Path, &file.Content, &file.SizeBytes, &digest); err != nil {
				rows.Close()
				return fmt.Errorf("scan frozen file: %w", err)
			}
			file.SHA256 = hex.EncodeToString(digest)
			version.Files = append(version.Files, file)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate frozen files: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("close frozen files: %w", err)
		}
		if len(version.Files) != version.FileCount {
			return fmt.Errorf("%w: frozen file count mismatch: %d != %d",
				domain.ErrConflict, len(version.Files), version.FileCount)
		}
		snapshot = &version
		return nil
	})
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}
