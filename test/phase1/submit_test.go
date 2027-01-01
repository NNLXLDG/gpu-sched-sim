package phase1

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"testing"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func TestSubmitRequiresCodeAndFreezesDraft(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	empty, err := env.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{Name: "empty"})
	mustNoErr(t, err)
	if _, err := env.store.Submit(ctx, empty.TaskID, "empty-key"); err == nil {
		t.Fatal("submitting a draft without files must fail")
	} else {
		mustErrIs(t, err, domain.ErrInvalid)
	}
	afterEmpty := env.detail(empty.TaskID)
	if afterEmpty.Status != domain.TaskCreated {
		t.Fatalf("empty draft status = %s, want CREATED", afterEmpty.Status)
	}
	if got := env.count("SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?", empty.TaskID); got != 0 {
		t.Fatalf("empty draft created %d outbox rows", got)
	}

	taskID := env.draftWithCode("freeze")
	submitted, err := env.store.Submit(ctx, taskID, "submit-key")
	mustNoErr(t, err)
	if submitted.Status != domain.TaskSubmitted {
		t.Fatalf("submitted status = %s, want SUBMITTED", submitted.Status)
	}
	if submitted.CodeVersion == nil || *submitted.CodeVersion != 1 || submitted.ConfigVersion == nil || *submitted.ConfigVersion != 1 {
		t.Fatalf("frozen versions not recorded: code=%v config=%v", submitted.CodeVersion, submitted.ConfigVersion)
	}
	if got := env.count("SELECT COUNT(*) FROM task_versions WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("version rows = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM task_code_files WHERE task_id = ?", taskID); got != 2 {
		t.Fatalf("frozen code files = %d, want 2", got)
	}
	if got := env.count("SELECT COUNT(*) FROM task_submissions WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("submission rows = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?", taskID); got != 1 {
		t.Fatalf("outbox rows = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_SUBMITTED'", taskID); got != 1 {
		t.Fatalf("TASK_SUBMITTED events = %d, want 1", got)
	}

	entrypoint := "train.py"
	if _, err := env.store.SaveDraft(ctx, taskID, mysqlstore.SaveDraftInput{Entrypoint: &entrypoint}); err == nil {
		t.Fatal("editing a draft after submit must fail")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}

	duplicate, err := env.store.Submit(ctx, taskID, "submit-key")
	mustNoErr(t, err)
	if duplicate.Status != domain.TaskSubmitted {
		t.Fatalf("duplicate submit changed status to %s", duplicate.Status)
	}
	if got := env.count("SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?", taskID); got != 1 {
		t.Fatalf("duplicate submit created %d outbox rows", got)
	}
	if got := env.count("SELECT COUNT(*) FROM task_versions WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("duplicate submit created %d versions", got)
	}
	if got := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_SUBMITTED'", taskID); got != 1 {
		t.Fatalf("duplicate submit created %d TASK_SUBMITTED events", got)
	}

	if _, err := env.store.Submit(ctx, taskID, "different-key"); err == nil {
		t.Fatal("submitting the same task with a different key must fail")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
	otherID := env.draftWithCode("other")
	if _, err := env.store.Submit(ctx, otherID, "submit-key"); err == nil {
		t.Fatal("reusing an idempotency key for another task must fail")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
}

func TestSubmitRollsBackWhenOutboxInsertFails(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	taskID := env.draftWithCode("rollback")
	if _, err := env.db.ExecContext(ctx, `
		CREATE TRIGGER fail_outbox_insert
		BEFORE INSERT ON outbox_messages
		FOR EACH ROW
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected outbox failure'`,
	); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}
	if _, err := env.store.Submit(ctx, taskID, "rollback-key"); err == nil {
		t.Fatal("submit should fail when the outbox insert fails")
	}
	detail := env.detail(taskID)
	if detail.Status != domain.TaskCreated || detail.CodeVersion != nil {
		t.Fatalf("task was not rolled back: status=%s code_version=%v", detail.Status, detail.CodeVersion)
	}
	for table, query := range map[string]string{
		"versions":    "SELECT COUNT(*) FROM task_versions WHERE task_id = ?",
		"code files":  "SELECT COUNT(*) FROM task_code_files WHERE task_id = ?",
		"submissions": "SELECT COUNT(*) FROM task_submissions WHERE task_id = ?",
		"outbox":      "SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?",
	} {
		if got := env.count(query, taskID); got != 0 {
			t.Errorf("%s rows after rollback = %d, want 0", table, got)
		}
	}
	if got := env.count("SELECT COUNT(*) FROM events WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("events after rollback = %d, want only TASK_CREATED", got)
	}
	if got := env.count("SELECT COUNT(*) FROM task_draft_files WHERE task_id = ?", taskID); got != 2 {
		t.Fatalf("draft files after rollback = %d, want 2", got)
	}
}

func TestConcurrentSubmitWithSameKeyCreatesOneVersion(t *testing.T) {
	env := newTestEnv(t)
	taskID := env.draftWithCode("concurrent-submit")
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := env.store.Submit(context.Background(), taskID, "shared-key")
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		mustNoErr(t, err)
	}
	if got := env.count("SELECT COUNT(*) FROM task_versions WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("versions = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?", taskID); got != 1 {
		t.Fatalf("outbox rows = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_SUBMITTED'", taskID); got != 1 {
		t.Fatalf("TASK_SUBMITTED events = %d, want 1", got)
	}
	assertEventStreamContiguous(t, env.db)
}

func TestAnalysisEnqueueAndTerminalResubmit(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	taskID := env.draftWithCode("analysis")
	submitted, err := env.store.Submit(ctx, taskID, "analysis-key")
	mustNoErr(t, err)
	codeVersion := *submitted.CodeVersion
	if _, err := env.store.BeginAnalysis(ctx, taskID, codeVersion); err != nil {
		t.Fatalf("begin analysis: %v", err)
	}
	eventsAfterFirstClaim := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_ANALYSIS_STARTED'", taskID)
	if _, err := env.store.BeginAnalysis(ctx, taskID, codeVersion); err != nil {
		t.Fatalf("idempotent begin analysis: %v", err)
	}
	if got := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_ANALYSIS_STARTED'", taskID); got != eventsAfterFirstClaim {
		t.Fatalf("duplicate BeginAnalysis added events: %d -> %d", eventsAfterFirstClaim, got)
	}
	waiting, err := env.store.EnqueueAnalyzed(ctx, taskID, codeVersion, domain.ResourcePlanInput{
		AnalysisRequestID: "11111111-1111-4111-8111-111111111111",
		Source:            domain.PlanSourceStatic,
		EstimateLimited:   true,
		MinGPUs:           1,
		Basis:             json.RawMessage(`{"test": true}`),
		Options: []domain.ResourceOption{
			{GPUCount: 1, PerGPUMemoryMB: 24000},
			{GPUCount: 2, PerGPUMemoryMB: 24500},
		},
	})
	mustNoErr(t, err)
	if waiting.Status != domain.TaskWaiting || waiting.QueueNo == nil || waiting.Attempt != 0 {
		t.Fatalf("queued task = status %s queue %v attempt %d", waiting.Status, waiting.QueueNo, waiting.Attempt)
	}
	if got := env.count("SELECT COUNT(*) FROM task_resource_plans WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("plan rows = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM queue_assignments WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("queue rows = %d, want 1", got)
	}
	if _, err := env.store.EnqueueAnalyzed(ctx, taskID, codeVersion, domain.ResourcePlanInput{
		AnalysisRequestID: "22222222-2222-4222-8222-222222222222",
		Source:            domain.PlanSourceDefault,
		MinGPUs:           1,
		Basis:             json.RawMessage(`{}`),
		Options:           []domain.ResourceOption{{GPUCount: 1, PerGPUMemoryMB: 1}},
	}); err == nil {
		t.Fatal("enqueueing an already queued task must not create another plan")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
	if got := env.count("SELECT COUNT(*) FROM queue_assignments WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("queue rows after duplicate analysis = %d, want 1", got)
	}

	cancelled, err := env.store.CancelTask(ctx, taskID)
	mustNoErr(t, err)
	if cancelled.Status != domain.TaskCancelled {
		t.Fatalf("cancelled status = %s, want CANCELLED", cancelled.Status)
	}
	newDraft, err := env.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{
		Name:         "resubmitted",
		ParentTaskID: &taskID,
	})
	mustNoErr(t, err)
	if newDraft.TaskID == taskID || newDraft.ParentTaskID == nil || *newDraft.ParentTaskID != taskID {
		t.Fatalf("resubmitted task did not link to parent: %+v", newDraft)
	}
	if newDraft.Status != domain.TaskCreated {
		t.Fatalf("resubmitted task status = %s, want CREATED", newDraft.Status)
	}
	if _, err := env.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{
		Name:         "invalid-resubmit",
		ParentTaskID: &newDraft.TaskID,
	}); err == nil {
		t.Fatal("a non-terminal parent must be rejected")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
	old := env.detail(taskID)
	if old.Status != domain.TaskCancelled {
		t.Fatalf("original task changed after resubmit: %s", old.Status)
	}
}

func assertEventStreamContiguous(t *testing.T, db *sql.DB) {
	t.Helper()
	var next uint64
	if err := db.QueryRow("SELECT next_event_id FROM event_stream WHERE id = 1").Scan(&next); err != nil {
		t.Fatalf("read event stream: %v", err)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM events").Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if uint64(count) != next-1 {
		t.Fatalf("event ids are not contiguous: events=%d next_event_id=%d", count, next)
	}
	var maxID sql.NullInt64
	if err := db.QueryRow("SELECT MAX(event_id) FROM events").Scan(&maxID); err != nil {
		t.Fatalf("max event id: %v", err)
	}
	if maxID.Valid && uint64(maxID.Int64) != next-1 {
		t.Fatalf("max event id=%d next_event_id=%d", maxID.Int64, next)
	}
}
