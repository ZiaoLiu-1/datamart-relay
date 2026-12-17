package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"datamart-relay/internal/intake"
	"datamart-relay/internal/live"
	"datamart-relay/internal/material"
	"datamart-relay/internal/monitor"
)

var commit = "local"

func credentials() error {
	if os.Getenv("RELAY_TEST_BROKERS") != "" {
		return nil
	}
	b, err := os.ReadFile("/run/secrets/relay")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(b), "\n") {
		k, v, _ := strings.Cut(strings.TrimSpace(line), "=")
		if strings.HasPrefix(k, "KAFKA_") {
			_ = os.Setenv(k, v)
		}
	}
	if os.Getenv("KAFKA_CLUSTER") != "BASIC" || os.Getenv("KAFKA_KEY") == "" || os.Getenv("KAFKA_SECRET") == "" || os.Getenv("KAFKA_BOOTSTRAP") == "" {
		return errors.New("invalid Basic configuration")
	}
	return nil
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	if len(os.Args) != 2 && !(len(os.Args) == 3 && os.Args[1] == "requeue" && os.Args[2] == "--dry-run") {
		os.Exit(2)
	}
	role := os.Args[1]
	if role == "health" {
		p, err := os.Stat(filepath.Join(live.Dir(), os.Getenv("ROLE")+".json"))
		if err != nil || time.Since(p.ModTime()) > 10*time.Second {
			os.Exit(1)
		}
		return
	}
	if err := credentials(); err != nil {
		log.Fatal("configuration unavailable")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if role == "requeue" {
		if err := intake.Requeue(ctx, len(os.Args) == 3); err != nil {
			log.Printf("requeue stopped (%T)", err)
			os.Exit(1)
		}
		return
	}
	m := live.NewMeter(role)
	m.BeginDeployment(commit)
	log.Printf("starting %s commit=%s", role, commit)
	var err error
	switch role {
	case "api":
		err = monitor.Run(ctx, commit)
	case "bridge":
		err = intake.Bridge(ctx)
	case "fetcher":
		err = intake.Fetcher(ctx)
	case "materializer":
		err = material.Run(ctx)
	default:
		os.Exit(2)
	}
	m.Flush()
	if ctx.Err() == nil && err != nil {
		// Avoid emitting transport responses, configuration or credentials.
		log.Printf("%s stopped (%T)", role, err)
		time.Sleep(5 * time.Second)
		os.Exit(1)
	}
}
