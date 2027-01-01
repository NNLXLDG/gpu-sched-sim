CREATE TABLE IF NOT EXISTS schema_migrations (
  version VARCHAR(64) NOT NULL,
  applied_at DATETIME(6) NOT NULL,
  PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Global event ids. Event-writing transactions lock this row last, immediately
-- before COMMIT, after task/attempt/occupancy work.
CREATE TABLE event_stream (
  id TINYINT UNSIGNED NOT NULL,
  next_event_id BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (id),
  CONSTRAINT chk_event_stream_single CHECK (id = 1)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

INSERT INTO event_stream(id, next_event_id) VALUES (1, 1);

CREATE TABLE nodes (
  node_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  status ENUM('ONLINE', 'OFFLINE') NOT NULL DEFAULT 'ONLINE',
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (node_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE devices (
  node_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  device_id TINYINT UNSIGNED NOT NULL,
  gpu_model VARCHAR(64) NOT NULL,
  memory_mb INT UNSIGNED NOT NULL,
  status ENUM('ONLINE', 'OFFLINE') NOT NULL DEFAULT 'ONLINE',
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (node_id, device_id),
  CONSTRAINT fk_devices_node FOREIGN KEY (node_id) REFERENCES nodes(node_id),
  CONSTRAINT chk_devices_memory CHECK (memory_mb > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE tasks (
  task_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  parent_task_id BIGINT UNSIGNED NULL,
  name VARCHAR(128) NULL,
  status ENUM(
    'CREATED', 'SUBMITTED', 'ANALYZING', 'WAITING', 'ALLOCATED',
    'RUNNING', 'RETRY_WAIT', 'STOPPING', 'SUCCEEDED', 'FAILED', 'CANCELLED'
  ) NOT NULL DEFAULT 'CREATED',
  code_version INT UNSIGNED NULL,
  config_version INT UNSIGNED NULL,
  attempt TINYINT UNSIGNED NOT NULL DEFAULT 0,
  queue_no BIGINT UNSIGNED NULL,
  retry_at DATETIME(6) NULL,
  skip_count SMALLINT UNSIGNED NOT NULL DEFAULT 0,
  wait_reason ENUM('INSUFFICIENT_RESOURCES', 'INCOMPATIBLE_POOL') NULL,
  wait_detail JSON NULL,
  first_waiting_at DATETIME(6) NULL,
  first_allocated_at DATETIME(6) NULL,
  cancel_requested_at DATETIME(6) NULL,
  created_at DATETIME(6) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  submitted_at DATETIME(6) NULL,
  finished_at DATETIME(6) NULL,
  PRIMARY KEY (task_id),
  UNIQUE KEY uq_tasks_queue_no (queue_no),
  KEY idx_tasks_waiting (status, queue_no),
  KEY idx_tasks_retry (status, retry_at),
  KEY idx_tasks_parent (parent_task_id),
  CONSTRAINT fk_tasks_parent FOREIGN KEY (parent_task_id) REFERENCES tasks(task_id),
  CONSTRAINT chk_tasks_attempt CHECK (attempt <= 3)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_drafts (
  task_id BIGINT UNSIGNED NOT NULL,
  entrypoint VARCHAR(512) NULL,
  config_json JSON NULL,
  updated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (task_id),
  CONSTRAINT fk_task_drafts_task FOREIGN KEY (task_id) REFERENCES tasks(task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_draft_files (
  task_id BIGINT UNSIGNED NOT NULL,
  path VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  content MEDIUMBLOB NOT NULL,
  size_bytes INT UNSIGNED NOT NULL,
  sha256 BINARY(32) NOT NULL,
  updated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (task_id, path),
  CONSTRAINT fk_task_draft_files_task FOREIGN KEY (task_id) REFERENCES tasks(task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_versions (
  task_id BIGINT UNSIGNED NOT NULL,
  code_version INT UNSIGNED NOT NULL,
  config_version INT UNSIGNED NOT NULL,
  entrypoint VARCHAR(512) NOT NULL,
  config_json JSON NOT NULL,
  code_sha256 BINARY(32) NOT NULL,
  code_size_bytes BIGINT UNSIGNED NOT NULL,
  file_count INT UNSIGNED NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (task_id, code_version),
  CONSTRAINT fk_task_versions_task FOREIGN KEY (task_id) REFERENCES tasks(task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_code_files (
  task_id BIGINT UNSIGNED NOT NULL,
  code_version INT UNSIGNED NOT NULL,
  path VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  content MEDIUMBLOB NOT NULL,
  size_bytes INT UNSIGNED NOT NULL,
  sha256 BINARY(32) NOT NULL,
  PRIMARY KEY (task_id, code_version, path),
  CONSTRAINT fk_task_code_files_version
    FOREIGN KEY (task_id, code_version)
    REFERENCES task_versions(task_id, code_version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_submissions (
  task_id BIGINT UNSIGNED NOT NULL,
  idempotency_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  request_hash BINARY(32) NOT NULL,
  code_version INT UNSIGNED NOT NULL,
  config_version INT UNSIGNED NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (task_id),
  UNIQUE KEY uq_task_submission_key (idempotency_key),
  CONSTRAINT fk_task_submissions_task FOREIGN KEY (task_id) REFERENCES tasks(task_id),
  CONSTRAINT fk_task_submissions_version
    FOREIGN KEY (task_id, code_version)
    REFERENCES task_versions(task_id, code_version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_resource_plans (
  plan_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  task_id BIGINT UNSIGNED NOT NULL,
  code_version INT UNSIGNED NOT NULL,
  analysis_request_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  source ENUM('AI_ASSISTED', 'STATIC', 'HISTORY', 'DEFAULT') NOT NULL,
  estimate_limited BOOLEAN NOT NULL DEFAULT FALSE,
  min_gpus TINYINT UNSIGNED NOT NULL,
  basis JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (plan_id),
  UNIQUE KEY uq_task_resource_plan (task_id, code_version),
  KEY idx_resource_plan_request (analysis_request_id),
  CONSTRAINT fk_resource_plan_version
    FOREIGN KEY (task_id, code_version)
    REFERENCES task_versions(task_id, code_version),
  CONSTRAINT chk_resource_plan_min_gpus CHECK (min_gpus > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_resource_options (
  plan_id BIGINT UNSIGNED NOT NULL,
  gpu_count TINYINT UNSIGNED NOT NULL,
  per_gpu_memory_mb INT UNSIGNED NOT NULL,
  parallel_strategy VARCHAR(64) NULL,
  PRIMARY KEY (plan_id, gpu_count),
  CONSTRAINT fk_resource_option_plan
    FOREIGN KEY (plan_id) REFERENCES task_resource_plans(plan_id) ON DELETE CASCADE,
  CONSTRAINT chk_resource_option_gpus CHECK (gpu_count > 0),
  CONSTRAINT chk_resource_option_memory CHECK (per_gpu_memory_mb > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_attempts (
  task_id BIGINT UNSIGNED NOT NULL,
  attempt TINYINT UNSIGNED NOT NULL,
  status ENUM('ALLOCATED', 'RUNNING', 'STOPPING', 'SUCCEEDED', 'FAILED', 'CANCELLED') NOT NULL,
  gpu_count TINYINT UNSIGNED NOT NULL,
  runner_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NULL,
  execution_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  allocated_at DATETIME(6) NOT NULL,
  started_at DATETIME(6) NULL,
  last_contact_at DATETIME(6) NULL,
  progress_step BIGINT UNSIGNED NOT NULL DEFAULT 0,
  total_steps BIGINT UNSIGNED NULL,
  progress_at DATETIME(6) NULL,
  health ENUM('UNKNOWN', 'OK', 'STALE', 'STALLED') NOT NULL DEFAULT 'UNKNOWN',
  last_seq BIGINT UNSIGNED NOT NULL DEFAULT 0,
  released_at DATETIME(6) NULL,
  scheduled_retry_at DATETIME(6) NULL,
  exit_code INT NULL,
  termination_reason VARCHAR(64) NULL,
  failure_detail JSON NULL,
  oom_peak_memory_mb INT UNSIGNED NULL,
  gpu_seconds DECIMAL(18,6) NULL,
  output_dir VARCHAR(512) NULL,
  PRIMARY KEY (task_id, attempt),
  KEY idx_attempts_health (status, health, last_contact_at),
  CONSTRAINT fk_attempts_task FOREIGN KEY (task_id) REFERENCES tasks(task_id),
  CONSTRAINT chk_attempts_number CHECK (attempt BETWEEN 1 AND 3),
  CONSTRAINT chk_attempts_gpu_count CHECK (gpu_count > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE device_occupancy (
  node_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  device_id TINYINT UNSIGNED NOT NULL,
  task_id BIGINT UNSIGNED NOT NULL,
  attempt TINYINT UNSIGNED NOT NULL,
  allocated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (node_id, device_id),
  UNIQUE KEY uq_device_occupancy_owner (task_id, attempt, node_id, device_id),
  KEY idx_device_occupancy_attempt (task_id, attempt),
  CONSTRAINT fk_occupancy_device
    FOREIGN KEY (node_id, device_id) REFERENCES devices(node_id, device_id),
  CONSTRAINT fk_occupancy_attempt
    FOREIGN KEY (task_id, attempt) REFERENCES task_attempts(task_id, attempt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_attempt_devices (
  task_id BIGINT UNSIGNED NOT NULL,
  attempt TINYINT UNSIGNED NOT NULL,
  node_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  device_id TINYINT UNSIGNED NOT NULL,
  gpu_model VARCHAR(64) NOT NULL,
  memory_mb INT UNSIGNED NOT NULL,
  PRIMARY KEY (task_id, attempt, node_id, device_id),
  KEY idx_attempt_devices_device (node_id, device_id),
  CONSTRAINT fk_attempt_devices_attempt
    FOREIGN KEY (task_id, attempt) REFERENCES task_attempts(task_id, attempt),
  CONSTRAINT fk_attempt_devices_device
    FOREIGN KEY (node_id, device_id) REFERENCES devices(node_id, device_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE queue_assignments (
  queue_no BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  task_id BIGINT UNSIGNED NOT NULL,
  attempt TINYINT UNSIGNED NOT NULL,
  reason ENUM('INITIAL', 'RETRY') NOT NULL,
  entered_at DATETIME(6) NOT NULL,
  allocated_at DATETIME(6) NULL,
  PRIMARY KEY (queue_no),
  UNIQUE KEY uq_queue_task_attempt (task_id, attempt),
  KEY idx_queue_task (task_id),
  CONSTRAINT fk_queue_task FOREIGN KEY (task_id) REFERENCES tasks(task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE task_reports (
  task_id BIGINT UNSIGNED NOT NULL,
  attempt TINYINT UNSIGNED NOT NULL,
  seq BIGINT UNSIGNED NOT NULL,
  runner_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  kind ENUM('start', 'heartbeat', 'progress', 'exit') NOT NULL,
  payload JSON NOT NULL,
  content_hash BINARY(32) NOT NULL,
  received_at DATETIME(6) NOT NULL,
  PRIMARY KEY (task_id, attempt, seq),
  KEY idx_task_reports_attempt (task_id, attempt, received_at),
  CONSTRAINT fk_task_reports_attempt
    FOREIGN KEY (task_id, attempt) REFERENCES task_attempts(task_id, attempt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE outbox_messages (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  message_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  dedupe_key VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  topic VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  routing_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  aggregate_type VARCHAR(64) NOT NULL,
  aggregate_id BIGINT UNSIGNED NOT NULL,
  payload JSON NOT NULL,
  status ENUM('PENDING', 'PUBLISHED') NOT NULL DEFAULT 'PENDING',
  attempts INT UNSIGNED NOT NULL DEFAULT 0,
  next_attempt_at DATETIME(6) NOT NULL,
  published_at DATETIME(6) NULL,
  last_error TEXT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uq_outbox_message_id (message_id),
  UNIQUE KEY uq_outbox_dedupe (dedupe_key),
  KEY idx_outbox_pending (status, next_attempt_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE events (
  event_id BIGINT UNSIGNED NOT NULL,
  task_id BIGINT UNSIGNED NULL,
  attempt TINYINT UNSIGNED NULL,
  type VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  payload JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (event_id),
  KEY idx_events_task (task_id, event_id),
  KEY idx_events_type (type, event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
