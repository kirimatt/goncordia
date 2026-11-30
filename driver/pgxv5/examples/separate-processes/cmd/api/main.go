package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	pgxdriver "github.com/kirimatt/goncordia/driver/pgxv5/v2"
	"github.com/kirimatt/goncordia/driver/pgxv5/v2/examples/separate-processes/jobs"
	"github.com/kirimatt/goncordia/v2"
	"github.com/kirimatt/goncordia/v2/future"
)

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
	defer pool.Close()
	driver := pgxdriver.New(pool)
	defer driver.Close()

	// For the example, the API prepares the schema before it starts listening.
	if err := driver.Migrate(signalCtx); err != nil {
		return err
	}
	results, err := future.New(driver, future.Config{})
	if err != nil {
		return err
	}
	client := pgxdriver.NewClient(driver, goncordia.ClientConfig{})
	sum := future.Bind(results, client, jobs.Sum)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /sum", func(w http.ResponseWriter, r *http.Request) {
		var args jobs.SumArgs
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&args); err != nil {
			http.Error(w, "expected a JSON object with integer a and b fields", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		value, err := sum.Call(ctx, args)
		if err != nil {
			log.Printf("sum: %v", err)
			http.Error(w, "could not get the sum", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]int{"sum": value}); err != nil {
			log.Printf("write response: %v", err)
		}
	})

	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second}
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.ListenAndServe() }()
	log.Printf("API listening on %s", addr)

	select {
	case err := <-serverDone:
		return err
	case <-signalCtx.Done():
	}
	// A second signal now ends the process without waiting for the drain.
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		_ = server.Close()
		return err
	}
	if err := <-serverDone; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
