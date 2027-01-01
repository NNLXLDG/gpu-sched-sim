package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// AllocationRecord is the durable outcome of one task allocation in a batch.
type AllocationRecord struct {
	TaskID           uint64
	Attempt          int
	QueueNo          uint64
	Devices          []domain.DeviceRef
	GPUCount         int
	Dedicated        bool
	Expanded         bool
	Protected        bool
	RequiredMemoryMB int
}

// AllocationRoundResult describes one batch scheduler pass. The in-memory
// decision is only a report: all facts live in MySQL after the transaction.
type AllocationRoundResult struct {
	NodeID          string
	Allocations     []AllocationRecord
	ProtectedTaskID *uint64
}

type planOption struct {
	GPUCount         int
	PerGPUMemoryMB   int
	RequiredMemoryMB int
	ParallelStrategy string
}

type taskPlan struct {
	task         *domain.Task
	options      []planOption
	peakMemoryMB int
	singleOnly   bool
}

func (p *taskPlan) optionByCount(count int) (planOption, bool) {
	for _, option := range p.options {
		if option.GPUCount == count {
			return option, true
		}
	}
	return planOption{}, false
}

// loadTaskPlan returns the frozen plan for the task's current code version and
// the largest OOM peak recorded by any previous attempt. The peak is an
// additional lower bound on per-GPU memory; it never rewrites the user's plan
// and never resets the attempt counter.
func loadTaskPlan(ctx context.Context, q queryer, task *domain.Task) (*taskPlan, error) {
	if task.CodeVersion == nil {
		return nil, nil
	}
	rows, err := q.QueryContext(ctx, `
		SELECT o.gpu_count, o.per_gpu_memory_mb, o.parallel_strategy
		  FROM task_resource_plans p
		  JOIN task_resource_options o ON o.plan_id = p.plan_id
		 WHERE p.task_id = ? AND p.code_version = ?
		 ORDER BY o.gpu_count`, task.TaskID, *task.CodeVersion,
	)
	if err != nil {
		return nil, fmt.Errorf("query task plan: %w", err)
	}
	var (
		options []planOption
	)
	for rows.Next() {
		var (
			option   planOption
			strategy sql.NullString
		)
		if err := rows.Scan(&option.GPUCount, &option.PerGPUMemoryMB, &strategy); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan task plan option: %w", err)
		}
		option.ParallelStrategy = strategy.String
		options = append(options, option)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate task plan options: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close task plan options: %w", err)
	}
	if len(options) == 0 {
		return nil, nil
	}

	var peak sql.NullInt64
	if err := q.QueryRowContext(ctx, `
		SELECT MAX(oom_peak_memory_mb) FROM task_attempts WHERE task_id = ?`, task.TaskID,
	).Scan(&peak); err != nil {
		return nil, fmt.Errorf("query OOM peak: %w", err)
	}
	if peak.Valid && peak.Int64 > 0 {
		for index := range options {
			options[index].RequiredMemoryMB = int(peak.Int64)
		}
	}
	for index := range options {
		if options[index].PerGPUMemoryMB > options[index].RequiredMemoryMB {
			options[index].RequiredMemoryMB = options[index].PerGPUMemoryMB
		}
	}
	singleOnly := len(options) == 1 && options[0].GPUCount == 1
	return &taskPlan{
		task: task, options: options, singleOnly: singleOnly,
		peakMemoryMB: int(peak.Int64),
	}, nil
}

type poolDevice struct {
	domain.DeviceRef
	GPUModel string
	MemoryMB int
	Usable   bool
}

func (p *taskPlan) generalDeviceCount(devices []poolDevice, requiredMemory int) int {
	count := 0
	for _, device := range devices {
		if device.DeviceID != 0 && device.MemoryMB >= requiredMemory {
			count++
		}
	}
	return count
}

func (p *taskPlan) minGeneralCount(general []poolDevice) int {
	best := 0
	for _, option := range p.options {
		if option.GPUCount <= 0 || option.GPUCount > len(general) {
			continue
		}
		if p.generalDeviceCount(general, option.RequiredMemoryMB) < option.GPUCount {
			continue
		}
		if best == 0 || option.GPUCount < best {
			best = option.GPUCount
		}
	}
	return best
}

func (p *taskPlan) dedicatedCompatible(dedicated *poolDevice) bool {
	if !p.singleOnly || dedicated == nil || len(p.options) != 1 {
		return false
	}
	return dedicated.MemoryMB >= p.options[0].RequiredMemoryMB
}

func (p *taskPlan) poolCompatible(dedicated *poolDevice, general []poolDevice) bool {
	return p.dedicatedCompatible(dedicated) || p.minGeneralCount(general) > 0
}

type roundAllocator struct {
	tasks               []*domain.Task
	plans               map[uint64]*taskPlan
	devices             []poolDevice
	dedicated           *poolDevice
	general             []poolDevice
	occupied            map[int]bool
	allocs              map[uint64]*plannedAllocation
	allocationOrder     []*plannedAllocation
	maxAllocatedQueueNo uint64
	protectedID         *uint64
}

type plannedAllocation struct {
	task             *domain.Task
	plan             *taskPlan
	gpuCount         int
	devices          []poolDevice
	dedicated        bool
	expanded         bool
	protected        bool
	requiredMemoryMB int
	token            string
}

type waitUpdate struct {
	task       *domain.Task
	skipCount  int
	waitReason string
	waitDetail map[string]any
	event      eventRecord
}

func (r *roundAllocator) load(ctx context.Context, tx *sql.Tx, nodeID string) error {
	for _, task := range r.tasks {
		plan, err := loadTaskPlan(ctx, tx, task)
		if err != nil {
			return err
		}
		r.plans[task.TaskID] = plan
	}
	nodeOnline := false
	var nodeStatus string
	if err := tx.QueryRowContext(ctx, `
		SELECT status FROM nodes WHERE node_id = ?`, nodeID,
	).Scan(&nodeStatus); err != nil {
		return fmt.Errorf("read pool node status: %w", err)
	}
	nodeOnline = nodeStatus == "ONLINE"
	rows, err := tx.QueryContext(ctx, `
		SELECT device_id, gpu_model, memory_mb, status
		  FROM devices
		 WHERE node_id = ?
		 ORDER BY device_id`, nodeID,
	)
	if err != nil {
		return fmt.Errorf("query pool devices: %w", err)
	}
	for rows.Next() {
		var (
			device poolDevice
			status string
		)
		if err := rows.Scan(&device.DeviceID, &device.GPUModel, &device.MemoryMB, &status); err != nil {
			rows.Close()
			return fmt.Errorf("scan pool device: %w", err)
		}
		device.NodeID = nodeID
		device.Usable = nodeOnline && status == "ONLINE"
		r.devices = append(r.devices, device)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate pool devices: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close pool devices: %w", err)
	}
	for index := range r.devices {
		if r.devices[index].DeviceID == 0 {
			device := r.devices[index]
			r.dedicated = &device
			continue
		}
		r.general = append(r.general, r.devices[index])
	}
	occupancyRows, err := tx.QueryContext(ctx, `
		SELECT device_id FROM device_occupancy WHERE node_id = ?`, nodeID,
	)
	if err != nil {
		return fmt.Errorf("query pool occupancy: %w", err)
	}
	for occupancyRows.Next() {
		var deviceID int
		if err := occupancyRows.Scan(&deviceID); err != nil {
			occupancyRows.Close()
			return fmt.Errorf("scan pool occupancy: %w", err)
		}
		r.occupied[deviceID] = true
	}
	if err := occupancyRows.Err(); err != nil {
		occupancyRows.Close()
		return fmt.Errorf("iterate pool occupancy: %w", err)
	}
	return occupancyRows.Close()
}

func queueNoOf(task *domain.Task) (uint64, bool) {
	if task.QueueNo == nil {
		return 0, false
	}
	return *task.QueueNo, true
}

func queueBefore(left, right *domain.Task) bool {
	leftQueue, leftOK := queueNoOf(left)
	rightQueue, rightOK := queueNoOf(right)
	if leftOK != rightOK {
		return leftOK
	}
	if leftOK && leftQueue != rightQueue {
		return leftQueue < rightQueue
	}
	return left.TaskID < right.TaskID
}

func (r *roundAllocator) chooseProtected(protectAfter int) *taskPlan {
	if protectAfter <= 0 {
		protectAfter = 3
	}
	var protected *taskPlan
	for _, task := range r.tasks {
		if task.SkipCount < protectAfter || task.Attempt >= 3 || task.QueueNo == nil {
			continue
		}
		plan := r.plans[task.TaskID]
		if plan == nil || plan.minGeneralCount(r.general) == 0 {
			continue
		}
		if protected == nil || queueBefore(task, protected.task) {
			protected = plan
		}
	}
	if protected != nil {
		id := protected.task.TaskID
		r.protectedID = &id
	}
	return protected
}

func (r *roundAllocator) dedicatedCandidates() []*taskPlan {
	var candidates []*taskPlan
	for _, task := range r.tasks {
		if task.Attempt >= 3 {
			continue
		}
		plan := r.plans[task.TaskID]
		if plan == nil || !plan.dedicatedCompatible(r.dedicated) {
			continue
		}
		candidates = append(candidates, plan)
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return queueBefore(candidates[i].task, candidates[j].task)
	})
	return candidates
}

func (r *roundAllocator) generalOrder() []*taskPlan {
	type ranked struct {
		plan *taskPlan
		min  int
	}
	var rankedPlans []ranked
	for _, task := range r.tasks {
		if task.Attempt >= 3 {
			continue
		}
		plan := r.plans[task.TaskID]
		if plan == nil {
			continue
		}
		minCount := plan.minGeneralCount(r.general)
		if minCount == 0 {
			continue
		}
		rankedPlans = append(rankedPlans, ranked{plan: plan, min: minCount})
	}
	sort.SliceStable(rankedPlans, func(i, j int) bool {
		left, right := rankedPlans[i], rankedPlans[j]
		if left.min != right.min {
			return left.min < right.min
		}
		if left.plan.singleOnly != right.plan.singleOnly {
			return left.plan.singleOnly
		}
		return queueBefore(left.plan.task, right.plan.task)
	})
	ordered := make([]*taskPlan, 0, len(rankedPlans))
	for _, item := range rankedPlans {
		ordered = append(ordered, item.plan)
	}
	return ordered
}

func (r *roundAllocator) pickGeneral(requiredMemory, count int, self *plannedAllocation) ([]poolDevice, bool) {
	if count <= 0 {
		return nil, false
	}
	picked := make([]poolDevice, 0, count)
	for _, device := range r.general {
		if len(picked) == count {
			break
		}
		if !device.Usable || device.MemoryMB < requiredMemory {
			continue
		}
		if r.occupied[device.DeviceID] && (self == nil || !containsDevice(self.devices, device.DeviceID)) {
			continue
		}
		picked = append(picked, device)
	}
	if len(picked) != count {
		return nil, false
	}
	return picked, true
}

func containsDevice(devices []poolDevice, deviceID int) bool {
	for _, device := range devices {
		if device.DeviceID == deviceID {
			return true
		}
	}
	return false
}

func (r *roundAllocator) addAllocation(
	plan *taskPlan,
	devices []poolDevice,
	dedicated, expanded, protected bool,
	requiredMemory int,
) *plannedAllocation {
	if r.allocs[plan.task.TaskID] != nil {
		return r.allocs[plan.task.TaskID]
	}
	allocation := &plannedAllocation{
		task: plan.task, plan: plan, gpuCount: len(devices), devices: devices,
		dedicated: dedicated, expanded: expanded, protected: protected,
		requiredMemoryMB: requiredMemory,
	}
	for _, device := range devices {
		r.occupied[device.DeviceID] = true
	}
	r.allocs[plan.task.TaskID] = allocation
	r.allocationOrder = append(r.allocationOrder, allocation)
	if queueNo, ok := queueNoOf(plan.task); ok && queueNo > r.maxAllocatedQueueNo {
		r.maxAllocatedQueueNo = queueNo
	}
	return allocation
}

func (r *roundAllocator) allocateDedicated() {
	if r.dedicated == nil || !r.dedicated.Usable || r.occupied[0] {
		return
	}
	for _, plan := range r.dedicatedCandidates() {
		option := plan.options[0]
		if option.RequiredMemoryMB > r.dedicated.MemoryMB {
			continue
		}
		r.addAllocation(plan, []poolDevice{*r.dedicated}, true, false, false, option.RequiredMemoryMB)
		return
	}
}

func (r *roundAllocator) allocateGeneralMinimum(plan *taskPlan, protected bool) bool {
	minCount := plan.minGeneralCount(r.general)
	if minCount == 0 {
		return false
	}
	option, ok := plan.optionByCount(minCount)
	if !ok {
		return false
	}
	devices, ok := r.pickGeneral(option.RequiredMemoryMB, minCount, nil)
	if !ok {
		return false
	}
	r.addAllocation(plan, devices, false, false, protected, option.RequiredMemoryMB)
	return true
}

func (r *roundAllocator) expandAllocations(generalOrder []*taskPlan) {
	for _, plan := range generalOrder {
		allocation := r.allocs[plan.task.TaskID]
		if allocation == nil || allocation.dedicated {
			continue
		}
		for index := len(plan.options) - 1; index >= 0; index-- {
			option := plan.options[index]
			if option.GPUCount <= allocation.gpuCount {
				continue
			}
			devices, ok := r.pickGeneral(option.RequiredMemoryMB, option.GPUCount, allocation)
			if !ok {
				continue
			}
			for _, previous := range allocation.devices {
				delete(r.occupied, previous.DeviceID)
			}
			for _, device := range devices {
				r.occupied[device.DeviceID] = true
			}
			allocation.devices = devices
			allocation.gpuCount = option.GPUCount
			allocation.expanded = true
			allocation.requiredMemoryMB = option.RequiredMemoryMB
			break
		}
	}
}

func (r *roundAllocator) planRound(protectAfter int) {
	protected := r.chooseProtected(protectAfter)
	r.allocateDedicated()

	pauseGeneral := false
	if protected != nil && r.allocs[protected.task.TaskID] == nil {
		if !r.allocateGeneralMinimum(protected, true) {
			pauseGeneral = true
		}
	}
	order := r.generalOrder()
	if !pauseGeneral {
		for _, plan := range order {
			if r.allocs[plan.task.TaskID] != nil {
				continue
			}
			r.allocateGeneralMinimum(plan, false)
		}
		r.expandAllocations(order)
	}
}

func waitDetailMap(reason string, message string, skipCount int, protected bool, minGeneral int) map[string]any {
	return map[string]any{
		"message":          message,
		"skip_count":       skipCount,
		"protected":        protected,
		"min_general_gpus": minGeneral,
		"pool":             reason,
	}
}

func jsonValuesEqual(left []byte, right []byte) bool {
	if len(left) == 0 || len(right) == 0 {
		return len(left) == 0 && len(right) == 0
	}
	var leftValue, rightValue any
	if err := json.Unmarshal(left, &leftValue); err != nil {
		return false
	}
	if err := json.Unmarshal(right, &rightValue); err != nil {
		return false
	}
	return reflect.DeepEqual(leftValue, rightValue)
}

func (r *roundAllocator) waitUpdates() ([]waitUpdate, error) {
	var updates []waitUpdate
	for _, task := range r.tasks {
		if r.allocs[task.TaskID] != nil {
			continue
		}
		plan := r.plans[task.TaskID]
		protected := r.protectedID != nil && *r.protectedID == task.TaskID
		var (
			reason   string
			message  string
			minCount int
			skip     int
			detail   map[string]any
		)
		if plan == nil || !plan.poolCompatible(r.dedicated, r.general) {
			reason = domain.WaitIncompatiblePool
			message = "等待匹配资源池"
			skip = 0
			detail = waitDetailMap(reason, message, skip, false, 0)
		} else {
			reason = domain.WaitInsufficientResources
			minCount = plan.minGeneralCount(r.general)
			skip = task.SkipCount
			if queue, ok := queueNoOf(task); ok && r.maxAllocatedQueueNo > queue && skip < 65535 {
				skip++
			}
			if protected {
				message = fmt.Sprintf("等待 %d 张通用卡（防饥饿保护中）", minCount)
			} else if minCount > 0 {
				message = fmt.Sprintf("等待 %d 张通用卡", minCount)
			} else if plan.dedicatedCompatible(r.dedicated) {
				message = "等待单卡专用位"
			} else {
				message = "等待匹配资源池"
			}
			detail = waitDetailMap(reason, message, skip, protected, minCount)
		}
		encoded, err := json.Marshal(detail)
		if err != nil {
			return nil, fmt.Errorf("encode wait detail: %w", err)
		}
		currentReason := ""
		if task.WaitReason != nil {
			currentReason = *task.WaitReason
		}
		if currentReason == reason && task.SkipCount == skip && jsonValuesEqual(task.WaitDetail, encoded) {
			continue
		}
		queue, _ := queueNoOf(task)
		updates = append(updates, waitUpdate{
			task: task, skipCount: skip, waitReason: reason, waitDetail: detail,
			event: eventRecord{
				TaskID: &task.TaskID,
				Type:   "TASK_WAITING_UPDATED",
				Payload: map[string]any{
					"queue_no":         queue,
					"wait_reason":      reason,
					"message":          message,
					"skip_count":       skip,
					"protected":        protected,
					"min_general_gpus": minCount,
				},
			},
		})
	}
	return updates, nil
}

// AllocateRound performs one deterministic four-card allocation batch. The
// node row is the resource-pool lock and is acquired before every task lock;
// other transactions never acquire node rows. Waiting tasks are locked in
// ascending task_id order. New attempt rows are written before occupancy rows,
// and appendEvents is the final operation.
func (s *Store) AllocateRound(
	ctx context.Context,
	nodeID string,
	protectAfter int,
) (*AllocationRoundResult, error) {
	now := s.now()
	result := &AllocationRoundResult{NodeID: nodeID}
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var nodeStatus string
		if err := tx.QueryRowContext(ctx, `
			SELECT status FROM nodes WHERE node_id = ? FOR UPDATE`, nodeID,
		).Scan(&nodeStatus); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: node %s", domain.ErrNotFound, nodeID)
			}
			return fmt.Errorf("lock resource pool %s: %w", nodeID, err)
		}

		rows, err := tx.QueryContext(ctx, `
			SELECT task_id FROM tasks WHERE status = 'WAITING' ORDER BY task_id`)
		if err != nil {
			return fmt.Errorf("list waiting tasks: %w", err)
		}
		var taskIDs []uint64
		for rows.Next() {
			var taskID uint64
			if err := rows.Scan(&taskID); err != nil {
				rows.Close()
				return fmt.Errorf("scan waiting task id: %w", err)
			}
			taskIDs = append(taskIDs, taskID)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate waiting task ids: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("close waiting task ids: %w", err)
		}
		sort.Slice(taskIDs, func(i, j int) bool { return taskIDs[i] < taskIDs[j] })

		allocator := &roundAllocator{
			plans:    make(map[uint64]*taskPlan),
			occupied: make(map[int]bool),
			allocs:   make(map[uint64]*plannedAllocation),
		}
		for _, taskID := range taskIDs {
			task, err := s.lockTask(ctx, tx, taskID)
			if err != nil {
				return err
			}
			if task.Status == domain.TaskWaiting {
				allocator.tasks = append(allocator.tasks, task)
			}
		}
		if len(allocator.tasks) == 0 {
			return nil
		}
		if err := allocator.load(ctx, tx, nodeID); err != nil {
			return err
		}
		allocator.planRound(protectAfter)
		updates, err := allocator.waitUpdates()
		if err != nil {
			return err
		}

		events := make([]eventRecord, 0, len(allocator.allocationOrder)+len(updates))
		for _, allocation := range allocator.allocationOrder {
			newAttempt := allocation.task.Attempt + 1
			if newAttempt > 3 {
				return fmt.Errorf("%w: task %d has exhausted its execution attempts", domain.ErrConflict, allocation.task.TaskID)
			}
			token, err := generateExecutionToken()
			if err != nil {
				return err
			}
			allocation.token = token
			outputDir := fmt.Sprintf("runs/%d/%d", allocation.task.TaskID, newAttempt)
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO task_attempts(
					task_id, attempt, status, gpu_count, execution_token, allocated_at, output_dir
				) VALUES (?, ?, 'ALLOCATED', ?, ?, ?, ?)`,
				allocation.task.TaskID, newAttempt, allocation.gpuCount, token, now, outputDir,
			); err != nil {
				return fmt.Errorf("insert attempt for task %d: %w", allocation.task.TaskID, err)
			}
		}
		for _, allocation := range allocator.allocationOrder {
			newAttempt := allocation.task.Attempt + 1
			updated, err := tx.ExecContext(ctx, `
				UPDATE queue_assignments
				   SET allocated_at = ?
				 WHERE task_id = ? AND attempt = ? AND allocated_at IS NULL`,
				now, allocation.task.TaskID, newAttempt,
			)
			if err != nil {
				return fmt.Errorf("mark queue entry allocated for task %d: %w", allocation.task.TaskID, err)
			}
			rows, err := updated.RowsAffected()
			if err != nil || rows != 1 {
				return fmt.Errorf("%w: queue entry for task %d attempt %d not found", domain.ErrConflict, allocation.task.TaskID, newAttempt)
			}
		}
		for _, allocation := range allocator.allocationOrder {
			newAttempt := allocation.task.Attempt + 1
			for _, device := range allocation.devices {
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO device_occupancy(node_id, device_id, task_id, attempt, allocated_at)
					VALUES (?, ?, ?, ?, ?)`,
					device.NodeID, device.DeviceID, allocation.task.TaskID, newAttempt, now,
				); err != nil {
					return fmt.Errorf("occupy device %s/%d: %w", device.NodeID, device.DeviceID, err)
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO task_attempt_devices(
						task_id, attempt, node_id, device_id, gpu_model, memory_mb
					) VALUES (?, ?, ?, ?, ?, ?)`,
					allocation.task.TaskID, newAttempt, device.NodeID, device.DeviceID, device.GPUModel, device.MemoryMB,
				); err != nil {
					return fmt.Errorf("record attempt device %s/%d: %w", device.NodeID, device.DeviceID, err)
				}
			}
		}
		for _, allocation := range allocator.allocationOrder {
			newAttempt := allocation.task.Attempt + 1
			updated, err := tx.ExecContext(ctx, `
				UPDATE tasks
				   SET status = 'ALLOCATED', attempt = ?, queue_no = NULL, retry_at = NULL,
				       skip_count = 0, wait_reason = NULL, wait_detail = NULL,
				       first_allocated_at = COALESCE(first_allocated_at, ?), updated_at = ?
				 WHERE task_id = ? AND status = 'WAITING' AND attempt = ?`,
				newAttempt, now, now, allocation.task.TaskID, allocation.task.Attempt,
			)
			if err != nil {
				return fmt.Errorf("mark task %d allocated: %w", allocation.task.TaskID, err)
			}
			rows, err := updated.RowsAffected()
			if err != nil || rows != 1 {
				return fmt.Errorf("%w: task %d state changed before allocation", domain.ErrConflict, allocation.task.TaskID)
			}
		}
		for _, update := range updates {
			encoded, err := json.Marshal(update.waitDetail)
			if err != nil {
				return fmt.Errorf("encode wait detail: %w", err)
			}
			updated, err := tx.ExecContext(ctx, `
				UPDATE tasks
				   SET skip_count = ?, wait_reason = ?, wait_detail = ?, updated_at = ?
				 WHERE task_id = ? AND status = 'WAITING'`,
				update.skipCount, update.waitReason, string(encoded), now, update.task.TaskID,
			)
			if err != nil {
				return fmt.Errorf("update wait state for task %d: %w", update.task.TaskID, err)
			}
			rows, err := updated.RowsAffected()
			if err != nil || rows != 1 {
				return fmt.Errorf("%w: task %d wait state changed before update", domain.ErrConflict, update.task.TaskID)
			}
			events = append(events, update.event)
		}

		for _, allocation := range allocator.allocationOrder {
			newAttempt := allocation.task.Attempt + 1
			devices := make([]map[string]any, 0, len(allocation.devices))
			deviceRefs := make([]domain.DeviceRef, 0, len(allocation.devices))
			for _, device := range allocation.devices {
				devices = append(devices, map[string]any{
					"node_id": device.NodeID, "device_id": device.DeviceID,
				})
				deviceRefs = append(deviceRefs, device.DeviceRef)
			}
			queueNo, _ := queueNoOf(allocation.task)
			events = append(events, eventRecord{
				TaskID:  &allocation.task.TaskID,
				Attempt: &newAttempt,
				Type:    "TASK_ALLOCATED",
				Payload: map[string]any{
					"attempt":            newAttempt,
					"queue_no":           queueNo,
					"devices":            devices,
					"execution_token":    allocation.token,
					"gpu_count":          allocation.gpuCount,
					"dedicated":          allocation.dedicated,
					"expanded":           allocation.expanded,
					"protected":          allocation.protected,
					"required_memory_mb": allocation.requiredMemoryMB,
				},
			})
		}
		if len(events) > 0 {
			if err := appendEvents(ctx, tx, now, events...); err != nil {
				return err
			}
		}

		result.ProtectedTaskID = allocator.protectedID
		for _, allocation := range allocator.allocationOrder {
			queueNo, _ := queueNoOf(allocation.task)
			refs := make([]domain.DeviceRef, 0, len(allocation.devices))
			for _, device := range allocation.devices {
				refs = append(refs, device.DeviceRef)
			}
			result.Allocations = append(result.Allocations, AllocationRecord{
				TaskID:           allocation.task.TaskID,
				Attempt:          allocation.task.Attempt + 1,
				QueueNo:          queueNo,
				Devices:          refs,
				GPUCount:         allocation.gpuCount,
				Dedicated:        allocation.dedicated,
				Expanded:         allocation.expanded,
				Protected:        allocation.protected,
				RequiredMemoryMB: allocation.requiredMemoryMB,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
