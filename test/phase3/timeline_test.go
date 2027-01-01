package phase3

import (
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestFourCardTimeline(t *testing.T) {
	cases := []struct {
		name             string
		alignment        time.Duration
		firstRetryStart  time.Duration
		secondRetryStart time.Duration
		wantGPUSeconds   float64
	}{
		{
			name:             "default_exact_due",
			alignment:        0,
			firstRetryStart:  11400 * time.Millisecond,
			secondRetryStart: 18300 * time.Millisecond,
			wantGPUSeconds:   27.4,
		},
		{
			name:             "aligned_250ms_scan",
			alignment:        250 * time.Millisecond,
			firstRetryStart:  11500 * time.Millisecond,
			secondRetryStart: 18500 * time.Millisecond,
			wantGPUSeconds:   27.0,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			env := newFakeEnv(t, testCase.alignment, newScriptedRand(0.4, 0.65))
			at := func(delta time.Duration) time.Time { return baseTime.Add(delta) }

			x := env.waitingTask("X", singleOption(24000)...)
			y := env.waitingTask("Y", singleOption(24000)...)
			a := env.waitingTask("A", domain.ResourceOption{
				GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
			})
			if queueNumberOf(t, x) != 1 || queueNumberOf(t, y) != 2 || queueNumberOf(t, a) != 3 {
				t.Fatalf("initial queue numbers = X:%d Y:%d A:%d, want 1,2,3",
					queueNumberOf(t, x), queueNumberOf(t, y), queueNumberOf(t, a))
			}
			if result := env.allocate(); len(result.Allocations) != 3 {
				t.Fatalf("initial allocation count = %d, want 3", len(result.Allocations))
			}
			env.assertOccupancy(map[int]string{0: "X", 1: "Y", 2: "A", 3: "A"})
			env.start(x.TaskID)
			env.start(y.TaskID)
			env.start(a.TaskID)

			b := env.waitingTask("B", singleOption(24000)...)
			c := env.waitingTask("C", singleOption(24000)...)
			if queueNumberOf(t, b) != 4 || queueNumberOf(t, c) != 5 {
				t.Fatalf("B/C queue numbers = %d/%d, want 4/5", queueNumberOf(t, b), queueNumberOf(t, c))
			}
			env.assertOccupancy(map[int]string{0: "X", 1: "Y", 2: "A", 3: "A"})

			// A fails at 10.0s and draws 1.4s. B and C start immediately on the
			// two released general cards; only A waits for its backoff.
			env.fake.Set(at(10 * time.Second))
			env.fail(a.TaskID, 1)
			aDetail := env.detail(a.TaskID)
			if aDetail.Status != domain.TaskRetryWait || aDetail.Attempt != 1 ||
				aDetail.RetryAt == nil || !aDetail.RetryAt.Equal(at(11400*time.Millisecond)) {
				t.Fatalf("A after first failure: status=%s attempt=%d retry_at=%v",
					aDetail.Status, aDetail.Attempt, aDetail.RetryAt)
			}
			if result := env.allocate(); len(result.Allocations) != 2 {
				t.Fatalf("post-failure allocation count = %d, want B and C", len(result.Allocations))
			}
			env.assertOccupancy(map[int]string{0: "X", 1: "Y", 2: "B", 3: "C"})
			env.start(b.TaskID)
			env.start(c.TaskID)

			// D arrives after A failed and is assigned queue number 6.
			env.fake.Set(at(10500 * time.Millisecond))
			d := env.waitingTask("D", singleOption(24000)...)
			if queueNumberOf(t, d) != 6 {
				t.Fatalf("D queue number = %d, want 6", queueNumberOf(t, d))
			}
			env.allocate()
			env.assertOccupancy(map[int]string{0: "X", 1: "Y", 2: "B", 3: "C"})

			processRetry := func(due time.Duration, expectedAttempt int, expectedQueue uint64) time.Duration {
				env.fake.Set(at(due))
				env.refreshRetries()
				processed := env.processDueRetries()
				actual := due
				if testCase.alignment > 0 {
					if processed != 0 {
						t.Fatalf("aligned scheduler processed due retry before alignment boundary: %d", processed)
					}
					current := env.detail(a.TaskID)
					if current.Status != domain.TaskRetryWait {
						t.Fatalf("A left RETRY_WAIT before alignment boundary, status=%s", current.Status)
					}
					actual = alignedDue(due, testCase.alignment)
					env.fake.Set(at(actual))
					if processed = env.processDueRetries(); processed != 1 {
						t.Fatalf("aligned retry processing = %d, want 1", processed)
					}
				} else if processed != 1 {
					t.Fatalf("exact retry processing = %d, want 1", processed)
				}
				current := env.detail(a.TaskID)
				if current.Status != domain.TaskWaiting || current.Attempt != expectedAttempt ||
					queueNumberOf(t, current) != expectedQueue {
					t.Fatalf("A after retry due: status=%s attempt=%d queue=%v, want WAITING attempt=%d queue=%d",
						current.Status, current.Attempt, current.QueueNo, expectedAttempt, expectedQueue)
				}
				return actual
			}

			firstRetry := processRetry(11400*time.Millisecond, 1, 7)
			if firstRetry != testCase.firstRetryStart {
				t.Fatalf("first retry discovery = %v, want %v", firstRetry, testCase.firstRetryStart)
			}
			env.allocate()
			env.assertOccupancy(map[int]string{0: "X", 1: "Y", 2: "B", 3: "C"})

			// X succeeds at 12.0s and D receives the dedicated GPU 0.
			env.fake.Set(at(12 * time.Second))
			env.succeed(x.TaskID, 1)
			if result := env.allocate(); len(result.Allocations) != 1 {
				t.Fatalf("post-X allocation count = %d, want D", len(result.Allocations))
			}
			env.assertOccupancy(map[int]string{0: "D", 1: "Y", 2: "B", 3: "C"})
			env.start(d.TaskID)
			if aDetail := env.detail(a.TaskID); aDetail.Status != domain.TaskWaiting {
				t.Fatalf("A should still be WAITING after D takes GPU 0, status=%s", aDetail.Status)
			}

			// Y succeeds at 13.0s. Only one general card is free, so A does not
			// occupy a partial set.
			env.fake.Set(at(13 * time.Second))
			env.succeed(y.TaskID, 1)
			if result := env.allocate(); len(result.Allocations) != 0 {
				t.Fatalf("allocation with only one free general card = %d, want 0", len(result.Allocations))
			}
			env.assertOccupancy(map[int]string{0: "D", 1: "", 2: "B", 3: "C"})

			// B succeeds at 14.0s. A gets GPU 1 and 2 atomically and starts its
			// second execution.
			env.fake.Set(at(14 * time.Second))
			env.succeed(b.TaskID, 1)
			if result := env.allocate(); len(result.Allocations) != 1 || result.Allocations[0].TaskID != a.TaskID {
				t.Fatalf("post-B allocation = %+v, want A", result.Allocations)
			}
			env.assertOccupancy(map[int]string{0: "D", 1: "A", 2: "A", 3: "C"})
			env.start(a.TaskID)
			if aDetail := env.detail(a.TaskID); aDetail.Attempt != 2 {
				t.Fatalf("A attempt after second allocation = %d, want 2", aDetail.Attempt)
			}

			// The second failure draws 3.3s. Its retry_at is 18.3s regardless
			// of discovery cadence.
			env.fake.Set(at(15 * time.Second))
			env.fail(a.TaskID, 2)
			aDetail = env.detail(a.TaskID)
			if aDetail.Status != domain.TaskRetryWait || aDetail.Attempt != 2 ||
				aDetail.RetryAt == nil || !aDetail.RetryAt.Equal(at(18300*time.Millisecond)) {
				t.Fatalf("A after second failure: status=%s attempt=%d retry_at=%v",
					aDetail.Status, aDetail.Attempt, aDetail.RetryAt)
			}
			env.allocate()
			env.assertOccupancy(map[int]string{0: "D", 1: "", 2: "", 3: "C"})

			secondRetry := processRetry(18300*time.Millisecond, 2, 8)
			if secondRetry != testCase.secondRetryStart {
				t.Fatalf("second retry discovery = %v, want %v", secondRetry, testCase.secondRetryStart)
			}
			env.allocate()
			env.assertOccupancy(map[int]string{0: "D", 1: "A", 2: "A", 3: "C"})
			env.start(a.TaskID)
			if aDetail := env.detail(a.TaskID); aDetail.Attempt != 3 {
				t.Fatalf("A attempt after third allocation = %d, want 3", aDetail.Attempt)
			}

			// The third failure is final. C and D remain on their cards; the
			// scheduler does not interrupt or migrate them.
			env.fake.Set(at(21 * time.Second))
			env.fail(a.TaskID, 3)
			aDetail = env.detail(a.TaskID)
			if aDetail.Status != domain.TaskFailed || aDetail.Attempt != 3 ||
				aDetail.QueueNo != nil || aDetail.RetryAt != nil {
				t.Fatalf("A after third failure: status=%s attempt=%d queue=%v retry_at=%v",
					aDetail.Status, aDetail.Attempt, aDetail.QueueNo, aDetail.RetryAt)
			}
			env.allocate()
			env.assertOccupancy(map[int]string{0: "D", 1: "", 2: "", 3: "C"})

			for _, expected := range []struct {
				taskID uint64
				status domain.TaskStatus
			}{
				{x.TaskID, domain.TaskSucceeded},
				{y.TaskID, domain.TaskSucceeded},
				{b.TaskID, domain.TaskSucceeded},
				{c.TaskID, domain.TaskRunning},
				{d.TaskID, domain.TaskRunning},
			} {
				if detail := env.detail(expected.taskID); detail.Status != expected.status {
					t.Fatalf("task %d status = %s, want %s", expected.taskID, detail.Status, expected.status)
				}
			}

			expectedAssignments := map[uint64][]queueAssignment{
				x.TaskID: {{1, 1, "INITIAL", true}},
				y.TaskID: {{2, 1, "INITIAL", true}},
				a.TaskID: {
					{3, 1, "INITIAL", true},
					{7, 2, "RETRY", true},
					{8, 3, "RETRY", true},
				},
				b.TaskID: {{4, 1, "INITIAL", true}},
				c.TaskID: {{5, 1, "INITIAL", true}},
				d.TaskID: {{6, 1, "INITIAL", true}},
			}
			for taskID, expected := range expectedAssignments {
				actual := env.queueAssignments(taskID)
				if len(actual) != len(expected) {
					t.Fatalf("task %d queue assignments = %+v, want %+v", taskID, actual, expected)
				}
				for index := range expected {
					if actual[index] != expected[index] {
						t.Fatalf("task %d queue assignment %d = %+v, want %+v", taskID, index, actual[index], expected[index])
					}
				}
			}

			if len(aDetail.Attempts) != 3 {
				t.Fatalf("A attempt history has %d rows, want 3", len(aDetail.Attempts))
			}
			totalGPU := 0.0
			for index, attempt := range aDetail.Attempts {
				if attempt.Attempt != index+1 || attempt.Status != domain.AttemptFailed || attempt.GPUCount != 2 {
					t.Fatalf("A attempt %d = %+v", index+1, attempt)
				}
				totalGPU += attemptGPUSeconds(t, aDetail, attempt.Attempt)
			}
			assertNear(t, totalGPU, testCase.wantGPUSeconds, 1e-6)
			if env.rng.Calls() != 2 {
				t.Fatalf("random draws = %d, want exactly 2", env.rng.Calls())
			}
		})
	}
}
