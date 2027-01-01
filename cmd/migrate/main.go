package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/config"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	applied, err := mysqlstore.Migrate(ctx, cfg.MySQLDSN)
	if err != nil {
		log.Fatal(err)
	}
	if len(applied) == 0 {
		fmt.Println("database schema is up to date")
	} else {
		for _, version := range applied {
			fmt.Println("applied migration", version)
		}
	}
	db, err := sql.Open("mysql", cfg.MySQLDSN)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	store := mysqlstore.New(db, clock.Real{}, mysqlstore.DefaultLimits())
	if _, err := store.EnsureDefaultNode(ctx, cfg.NodeID, cfg.DeviceMemoryMB, cfg.DeviceModel); err != nil {
		log.Fatalf("initialize default four-card node: %v", err)
	}
}
