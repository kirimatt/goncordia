package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	pgxdriver "github.com/kirimatt/goncordia/driver/pgxv5/v2"
	"github.com/kirimatt/goncordia/driver/pgxv5/v2/examples/separate-processes/jobs"
	"github.com/kirimatt/goncordia/v2"
	"github.com/kirimatt/goncordia/v2/core"
	"github.com/kirimatt/goncordia/v2/future"
)

type heartbeatArgs struct{}

func (heartbeatArgs) Kind() string { return "heartbeat" }

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("set DATABASE_URL to the shared Postgres database")
	}
	pool, err := pgxpool.New(signalCtx, dsn)
	if err != nil {
		return err
	}
	driver := pgxdriver.New(pool)
	closePool := true
	defer func() {
		if closePool {
			_ = driver.Close()
			pool.Close()
		}
	}()

	results, err := future.New(driver, future.Config{})
	if err != nil {
		return err
	}
	registry := core.NewRegistry()
	jobs.Sum.Register(registry, results, func(ctx context.Context, job *core.Job[jobs.SumArgs]) (int, error) {
		log.Printf("started sum for %d and %d", job.Args.A, job.Args.B)
		// The pause makes it possible to send SIGTERM while a job is running.
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(2 * time.Second):
			return job.Args.A + job.Args.B, nil
		}
	}, core.WorkerOpts{})
	// Nobody awaits the periodic job, so it is a plain job without a stored result.
	core.RegisterWorker(registry, core.WorkerFunc[heartbeatArgs](
		func(context.Context, *core.Job[heartbeatArgs]) error {
			log.Print("heartbeat")
			return nil
		},
	), core.WorkerOpts{})
	workers := pgxdriver.NewWorkerPool(driver, registry, goncordia.WorkerConfig{Observer: results})
	cron, err := goncordia.NewCronSchedulerChecked(driver, []goncordia.PeriodicJob{
		{Schedule: core.Every(time.Hour), Args: heartbeatArgs{}},
	}, goncordia.CronConfig{})
	if err != nil {
		return err
	}

	// Keep the scheduler and worker lifetimes separate from the signal context.
	cronCtx, stopCron := context.WithCancel(context.Background())
	cronDone := make(chan struct{})
	go func() {
		defer close(cronDone)
		if err := cron.Start(cronCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("cron: %v", err)
		}
	}()
	workersDone := make(chan error, 1)
	go func() { workersDone <- workers.Start(context.Background()) }()
	log.Print("worker ready")

	select {
	case err := <-workersDone:
		stopCron()
		<-cronDone
		return fmt.Errorf("worker pool stopped: %w", err)
	case <-signalCtx.Done():
	}
	// A second signal now ends the process without waiting for the drain.
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stopCron()
	stopped := make(chan error, 1)
	go func() {
		<-cronDone
		if err := workers.Shutdown(shutdownCtx); err != nil {
			stopped <- err
			return
		}
		stopped <- <-workersDone
	}()

	// Bound the entire wait, including an in-flight job claim or listener cleanup.
	var shutdownErr error
	select {
	case shutdownErr = <-stopped:
	case <-shutdownCtx.Done():
		shutdownErr = shutdownCtx.Err()
	}
	if shutdownErr != nil {
		// main exits with an error. Leave the pool available until then.
		closePool = false
		return fmt.Errorf("worker drain did not finish: %w", shutdownErr)
	}
	log.Print("worker drained")
	return nil
}
