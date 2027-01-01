package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	_ "github.com/go-sql-driver/mysql"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/config"
	"github.com/NNXLDG/gpu-sched-sim/internal/health"
	"github.com/NNXLDG/gpu-sched-sim/internal/httpapi"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
	"github.com/NNXLDG/gpu-sched-sim/internal/scheduler"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
	"github.com/NNXLDG/gpu-sched-sim/web"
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
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 10*time.Second)
	err = db.PingContext(pingCtx)
	cancelPing()
	if err != nil {
		log.Fatalf("connect to MySQL: %v", err)
	}
	store := mysqlstore.NewWithOptions(db, clock.Real{}, mysqlstore.Limits{
		MaxDraftFiles: cfg.MaxDraftFiles,
		MaxFileBytes:  cfg.MaxFileBytes,
		MaxTotalBytes: cfg.MaxTotalBytes,
	}, mysqlstore.StoreOptions{
		Rand:        clock.RealRand{},
		BackoffUnit: cfg.BackoffUnit,
	})
	if _, err := store.EnsureDefaultNode(
		context.Background(), cfg.NodeID, cfg.DeviceMemoryMB, cfg.DeviceModel,
	); err != nil {
		log.Fatalf("initialize default four-card node: %v", err)
	}
	sched := scheduler.New(store, clock.Real{}, logger, scheduler.Config{
		NodeID:                     cfg.NodeID,
		ProtectAfter:               cfg.SkipProtectAfter,
		RetryAlignment:             cfg.RetryAlignment,
		RetryScanInterval:          cfg.RetryScanInterval,
		AllocationRecoveryInterval: cfg.AllocationRecoveryInterval,
	})
	wake := func() {
		sched.Wake()
		sched.WakeRetry()
	}
	maxBody := cfg.MaxTotalBytes*2 + (1 << 20)
	router := httpapi.NewRouterWithOptions(store, logger, maxBody, httpapi.Options{
		Wake: wake, HeartbeatInterval: cfg.HeartbeatInterval,
		HealthStaleAfter: cfg.HealthStaleAfter, HealthStalledAfter: cfg.HealthStalledAfter,
		UnclaimedTimeout: cfg.UnclaimedTimeout,
	})
	router.NoRoute(gin.WrapH(web.Handler()))
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	topology := messaging.NewTopology(cfg.TopologyPrefix)
	go sched.Run(ctx)
	monitor := health.NewMonitor(store, mysqlstore.HealthPolicy{
		StaleAfter: cfg.HealthStaleAfter, StalledAfter: cfg.HealthStalledAfter,
		UnclaimedTimeout: cfg.UnclaimedTimeout,
	}, cfg.HealthCheckInterval, logger, sched.Wake)
	go monitor.Run(ctx)
	relay := messaging.NewRelay(
		store,
		cfg.RabbitMQURL,
		topology,
		cfg.OutboxPollInterval,
		cfg.OutboxBatchSize,
		logger,
	)
	go relay.Run(ctx)
	wakeConsumer := messaging.NewWakeConsumer(cfg.RabbitMQURL, topology, sched.Wake, logger)
	go func() {
		for ctx.Err() == nil {
			if err := wakeConsumer.Run(ctx); err != nil {
				logger.Error("scheduler wake consumer stopped", "error", err)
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
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("shutdown HTTP server", "error", err)
		}
	}()
	logger.Info("gpu-sched-sim API listening", "addr", cfg.HTTPAddr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
