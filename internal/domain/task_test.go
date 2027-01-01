package domain

import "testing"

func TestAllTaskStatuses(t *testing.T) {
	if len(AllTaskStatuses) != 11 {
		t.Fatalf("expected 11 statuses, got %d", len(AllTaskStatuses))
	}
	seen := make(map[TaskStatus]bool, len(AllTaskStatuses))
	for _, status := range AllTaskStatuses {
		if !status.Valid() {
			t.Errorf("status %s should be valid", status)
		}
		if seen[status] {
			t.Errorf("duplicate status %s", status)
		}
		seen[status] = true
	}
	if TaskStatus("UNKNOWN").Valid() {
		t.Error("UNKNOWN must not be a valid task status")
	}
}

func TestTaskTransitionTable(t *testing.T) {
	allowed := []struct {
		from, to TaskStatus
	}{
		{TaskCreated, TaskSubmitted},
		{TaskCreated, TaskCancelled},
		{TaskSubmitted, TaskAnalyzing},
		{TaskSubmitted, TaskCancelled},
		{TaskAnalyzing, TaskWaiting},
		{TaskAnalyzing, TaskCancelled},
		{TaskWaiting, TaskAllocated},
		{TaskWaiting, TaskCancelled},
		{TaskRetryWait, TaskWaiting},
		{TaskRetryWait, TaskCancelled},
		{TaskAllocated, TaskRunning},
		{TaskAllocated, TaskCancelled},
		{TaskRunning, TaskStopping},
		{TaskRunning, TaskSucceeded},
		{TaskRunning, TaskFailed},
		{TaskRunning, TaskRetryWait},
		{TaskStopping, TaskCancelled},
	}
	for _, transition := range allowed {
		if !CanTransition(transition.from, transition.to) {
			t.Errorf("transition %s -> %s should be allowed", transition.from, transition.to)
		}
	}
	disallowed := []struct {
		from, to TaskStatus
	}{
		{TaskCreated, TaskWaiting},
		{TaskCreated, TaskRunning},
		{TaskSubmitted, TaskAllocated},
		{TaskAnalyzing, TaskAllocated},
		{TaskWaiting, TaskRunning},
		{TaskAllocated, TaskSucceeded},
		{TaskRunning, TaskCancelled},
		{TaskRunning, TaskWaiting},
		{TaskStopping, TaskSucceeded},
		{TaskStopping, TaskFailed},
		{TaskSucceeded, TaskWaiting},
		{TaskFailed, TaskWaiting},
		{TaskCancelled, TaskCreated},
	}
	for _, transition := range disallowed {
		if CanTransition(transition.from, transition.to) {
			t.Errorf("transition %s -> %s should be rejected", transition.from, transition.to)
		}
	}
}

func TestTerminalAndOccupancy(t *testing.T) {
	for _, status := range []TaskStatus{TaskSucceeded, TaskFailed, TaskCancelled} {
		if !status.Terminal() {
			t.Errorf("%s should be terminal", status)
		}
		for _, next := range AllTaskStatuses {
			if CanTransition(status, next) {
				t.Errorf("terminal %s must not transition to %s", status, next)
			}
		}
	}
	for _, status := range []TaskStatus{TaskCreated, TaskSubmitted, TaskAnalyzing, TaskWaiting, TaskRetryWait} {
		if status.OccupiesDevices() {
			t.Errorf("%s must not occupy devices", status)
		}
	}
	for _, status := range []TaskStatus{TaskAllocated, TaskRunning, TaskStopping} {
		if !status.OccupiesDevices() {
			t.Errorf("%s must occupy devices", status)
		}
	}
}

func TestCleanRelativePath(t *testing.T) {
	valid := map[string]string{
		"train.py":            "train.py",
		"src/train.py":        "src/train.py",
		"src/../train.py":     "train.py",
		"configs/./base.json": "configs/base.json",
	}
	for input, expected := range valid {
		cleaned, err := CleanRelativePath(input)
		if err != nil {
			t.Errorf("CleanRelativePath(%q) returned error: %v", input, err)
			continue
		}
		if cleaned != expected {
			t.Errorf("CleanRelativePath(%q) = %q, want %q", input, cleaned, expected)
		}
	}
	for _, input := range []string{"", "/abs.py", "../outside.py", "src/../../outside.py", "src\\file.py", "dir/", "bad\x00name.py"} {
		if _, err := CleanRelativePath(input); err == nil {
			t.Errorf("CleanRelativePath(%q) should fail", input)
		}
	}
}
