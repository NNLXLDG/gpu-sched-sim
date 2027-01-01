package main

import (
	"context"
	"database/sql"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/NNXLDG/gpu-sched-sim/internal/analysis"
	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/config"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	db, err := sql.Open("mysql", cfg.MySQLDSN)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 10*time.Second)
	err = db.PingContext(pingCtx)
	cancelPing()
	if err != nil {
		log.Fatalf("connect to MySQL: %v", err)
	}
	store := mysqlstore.New(db, clock.Real{}, mysqlstore.Limits{
		MaxDraftFiles: cfg.MaxDraftFiles,
		MaxFileBytes:  cfg.MaxFileBytes,
		MaxTotalBytes: cfg.MaxTotalBytes,
	})
	staticAnalyzer := analysis.NewPythonASTAnalyzer(cfg.PythonExecutable, cfg.StaticParserTimeout)
	var aiClient analysis.AnalyzerClient
	if cfg.AIEndpoint != "" {
		aiClient = analysis.NewHTTPAnalyzerClient(
			cfg.AIEndpoint, cfg.AIAPIKey, cfg.AIModel, cfg.AITimeout, nil,
		)
	}
	estimator := analysis.NewEstimator(analysis.PlanConfig{
		MaxCandidateGPUs:          cfg.MaxCandidateGPUs,
		ExpansionBenefitThreshold: cfg.ExpansionBenefitThreshold,
		DefaultGPUMemoryMB:        cfg.DefaultGPUMemoryMB,
	}, nil)
	worker := analysis.NewWorker(store, staticAnalyzer, aiClient, estimator, cfg.AITimeout, logger)
	consumer := messaging.NewConsumer(
		cfg.RabbitMQURL,
		messaging.NewTopology(cfg.TopologyPrefix),
		worker,
		cfg.AnalyzerPrefetch,
		cfg.AnalyzerMaxRetries,
		logger,
	)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for ctx.Err() == nil {
		if err := consumer.Run(ctx); err != nil {
			logger.Error("analysis consumer stopped", "error", err)
		}
		if ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}
