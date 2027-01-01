package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

type Worker struct {
	store     *mysqlstore.Store
	static    StaticAnalyzer
	ai        AnalyzerClient
	estimator *Estimator
	aiTimeout time.Duration
	logger    *slog.Logger
}

func NewWorker(
	store *mysqlstore.Store,
	static StaticAnalyzer,
	ai AnalyzerClient,
	estimator *Estimator,
	aiTimeout time.Duration,
	logger *slog.Logger,
) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		store: store, static: static, ai: ai, estimator: estimator,
		aiTimeout: aiTimeout, logger: logger,
	}
}

// Handle implements messaging.Handler. It intentionally returns only after
// EnqueueAnalyzed has committed, or after deciding that the message is stale
// or permanent. The transport layer performs the actual manual Ack.
func (w *Worker) Handle(ctx context.Context, inbound messaging.Inbound) messaging.Outcome {
	var message domain.AnalysisMessage
	if err := json.Unmarshal(inbound.Body, &message); err != nil {
		w.logger.Warn("rejecting invalid analysis message", "error", err)
		return messaging.OutcomeReject
	}
	parsedRequestID, err := uuid.Parse(strings.TrimSpace(message.AnalysisRequestID))
	if err != nil || message.TaskID == 0 || message.CodeVersion <= 0 {
		w.logger.Warn("rejecting analysis message with invalid identifiers", "task_id", message.TaskID, "code_version", message.CodeVersion)
		return messaging.OutcomeReject
	}
	message.AnalysisRequestID = parsedRequestID.String()

	if _, err := w.store.BeginAnalysis(ctx, message.TaskID, message.CodeVersion); err != nil {
		if errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound) {
			w.logger.Info("analysis message is stale or already handled", "task_id", message.TaskID, "code_version", message.CodeVersion)
			return messaging.OutcomeAck
		}
		w.logger.Error("begin analysis transaction failed", "task_id", message.TaskID, "error", err)
		return messaging.OutcomeRetry
	}

	version, err := w.store.FrozenVersion(ctx, message.TaskID, message.CodeVersion)
	if err != nil {
		if errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound) {
			w.logger.Warn("frozen version is unavailable; dropping message", "task_id", message.TaskID, "code_version", message.CodeVersion, "error", err)
			return messaging.OutcomeAck
		}
		w.logger.Error("read frozen version failed", "task_id", message.TaskID, "error", err)
		return messaging.OutcomeRetry
	}
	if message.CodeSHA256 != "" && !strings.EqualFold(message.CodeSHA256, version.CodeSHA256) {
		w.logger.Warn("analysis message code hash differs from frozen version", "task_id", message.TaskID, "code_version", message.CodeVersion)
	}

	var findings StaticFindings
	if w.static != nil {
		findings, err = w.static.Analyze(ctx, version)
		if err != nil {
			if ctx.Err() != nil {
				return messaging.OutcomeRetry
			}
			w.logger.Warn("static analysis failed; using default fallback", "task_id", message.TaskID, "error", err)
			findings = StaticFindings{Warnings: []string{"static analysis failed: " + err.Error()}}
		}
	}

	var (
		aiHints *Hints
		aiErr   error
	)
	if w.ai != nil {
		aiContext := ctx
		cancel := func() {}
		if w.aiTimeout > 0 {
			aiContext, cancel = context.WithTimeout(ctx, w.aiTimeout)
		}
		hints, err := w.ai.Analyze(aiContext, version, findings)
		cancel()
		if ctx.Err() != nil {
			return messaging.OutcomeRetry
		}
		if err != nil {
			aiErr = err
			w.logger.Warn("AI analysis failed; using static/default fallback", "task_id", message.TaskID, "error", err)
		} else {
			aiHints = &hints
		}
	}

	plan, err := w.estimator.Build(
		ctx, version, findings, aiHints, aiErr, message.AnalysisRequestID,
	)
	if err != nil {
		w.logger.Error("build resource plan failed", "task_id", message.TaskID, "error", err)
		return messaging.OutcomeRetry
	}
	if _, err := w.store.EnqueueAnalyzed(ctx, message.TaskID, message.CodeVersion, plan); err != nil {
		if errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound) {
			w.logger.Info("analysis result was superseded or cancelled", "task_id", message.TaskID, "code_version", message.CodeVersion)
			return messaging.OutcomeAck
		}
		w.logger.Error("enqueue analyzed task failed", "task_id", message.TaskID, "error", err)
		return messaging.OutcomeRetry
	}
	w.logger.Info("analysis enqueued",
		"task_id", message.TaskID,
		"code_version", message.CodeVersion,
		"source", plan.Source,
		"estimate_limited", plan.EstimateLimited,
		"min_gpus", plan.MinGPUs,
	)
	// The WAITING row is committed. Ask the transport to publish a persistent
	// scheduler wake before the manual Ack; the API's recovery scan is the
	// fallback if that hint cannot be published.
	return messaging.OutcomeAckAndWake
}
