package cassandradriver_test

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/testcontainers/testcontainers-go"
	tccassandra "github.com/testcontainers/testcontainers-go/modules/cassandra"

	cassandradriver "github.com/kirimatt/goncordia/driver/cassandra/v2"
	"github.com/kirimatt/goncordia/v2"
	"github.com/kirimatt/goncordia/v2/clock"
	"github.com/kirimatt/goncordia/v2/core"
	"github.com/kirimatt/goncordia/v2/driver"
	"github.com/kirimatt/goncordia/v2/driver/drivertest"
)

func skipIfNoDocker(t *testing.T) {
	t.Helper()
	if os.Getenv("SKIP_INTEGRATION") != "" {
		t.Skip("SKIP_INTEGRATION set")
	}
}

func newTestSession(t *testing.T) (*gocql.Session, func()) {
	t.Helper()
	ctx := context.Background()

	// GONCORDIA_TEST_CASSANDRA_HOST runs the suite against an existing
	// Cassandra or ScyllaDB node (host:port) instead of a container.
	var ctr terminator = noContainer{}
	host := os.Getenv("GONCORDIA_TEST_CASSANDRA_HOST")
	if host == "" {
		c, err := tccassandra.Run(ctx, "cassandra:4.1")
		if err != nil {
			t.Fatalf("start cassandra container: %v", err)
		}
		ctr = c
		host, err = c.ConnectionHost(ctx)
		if err != nil {
			ctr.Terminate(ctx) //nolint:errcheck
			t.Fatalf("get connection host: %v", err)
		}
	}

	cluster := gocql.NewCluster(host)
	cluster.Timeout = 15 * time.Second
	cluster.ConnectTimeout = 15 * time.Second
	cluster.Consistency = gocql.Quorum

	// Create keyspace.
	sysSession, err := cluster.CreateSession()
	if err != nil {
		ctr.Terminate(ctx) //nolint:errcheck
		t.Fatalf("connect to cassandra: %v", err)
	}
	// A fresh keyspace per test. NetworkTopologyStrategy, because ScyllaDB
	// keyspaces with tablets reject SimpleStrategy.
	if err := sysSession.Query(`DROP KEYSPACE IF EXISTS goncordia_test`).Exec(); err != nil {
		sysSession.Close()
		ctr.Terminate(ctx) //nolint:errcheck
		t.Fatalf("drop keyspace: %v", err)
	}
	if err := sysSession.Query(
		`CREATE KEYSPACE IF NOT EXISTS goncordia_test
		 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}`,
	).Exec(); err != nil {
		sysSession.Close()
		ctr.Terminate(ctx) //nolint:errcheck
		t.Fatalf("create keyspace: %v", err)
	}
	sysSession.Close()

	cluster.Keyspace = "goncordia_test"
	session, err := cluster.CreateSession()
	if err != nil {
		ctr.Terminate(ctx) //nolint:errcheck
		t.Fatalf("connect with keyspace: %v", err)
	}

	return session, func() {
		session.Close()
		ctr.Terminate(ctx) //nolint:errcheck
	}
}

type EmailJob struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

func (EmailJob) Kind() string { return "email" }

// --- tests ---

func TestCassandra_EnqueueAndProcess(t *testing.T) {
	skipIfNoDocker(t)
	session, cleanup := newTestSession(t)
	defer cleanup()

	ctx := context.Background()
	d := cassandradriver.New(session)
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	drivertest.Run(t, d.Executor())
	drivertest.RunConcurrentClaims(t, d.Executor())
	drivertest.RunResults(t, d.Executor())
	drivertest.RunRetention(t, d)

	var processed atomic.Int64
	registry := core.NewRegistry()
	core.RegisterWorker(registry, core.WorkerFunc[EmailJob](func(_ context.Context, _ *core.Job[EmailJob]) error {
		processed.Add(1)
		return nil
	}), core.WorkerOpts{MaxRetry: 3})

	client := cassandradriver.NewClient(d, goncordia.ClientConfig{})
	for i := 0; i < 5; i++ {
		if _, err := client.Enqueue(ctx, EmailJob{To: "a@b.com", Subject: "hi"}, nil); err != nil {
			t.Fatal(err)
		}
	}

	pool := cassandradriver.NewWorkerPool(d, registry, goncordia.WorkerConfig{
		Queues:       []string{"default"},
		Concurrency:  5,
		PollInterval: 100 * time.Millisecond,
	})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go pool.Start(runCtx) //nolint:errcheck

	deadline := time.Now().Add(15 * time.Second)
	for processed.Load() < 5 {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: processed %d/5", processed.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = pool.Shutdown(context.Background())
}

func TestCassandra_ScheduledConformance(t *testing.T) {
	skipIfNoDocker(t)
	session, cleanup := newTestSession(t)
	defer cleanup()

	clk := clock.NewManual(time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC))
	d := cassandradriver.New(session, cassandradriver.WithClock(clk))
	if err := d.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	drivertest.RunScheduled(t, d.Executor(), clk)
}

func TestCassandra_MigrateBackfillsScheduledLookup(t *testing.T) {
	skipIfNoDocker(t)
	session, cleanup := newTestSession(t)
	defer cleanup()

	ctx := context.Background()
	clk := clock.NewManual(time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC))
	d := cassandradriver.New(session, cassandradriver.WithClock(clk))
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := d.Executor().JobInsertMany(ctx, []driver.JobInsertParams{{
		Queue: "backfill", Kind: "scheduled", Args: []byte(`{}`), RunAt: clk.Now().Add(time.Hour),
	}})
	if err != nil || len(result) != 1 || result[0].Job == nil {
		t.Fatalf("insert scheduled job: results=%+v err=%v", result, err)
	}
	job := result[0].Job
	if err := session.Query(
		`DELETE FROM goncordia_jobs_avail WHERE queue=? AND run_at=? AND priority=? AND id=?`,
		job.Queue, job.RunAt, job.Priority, job.ID,
	).WithContext(ctx).Exec(); err != nil {
		t.Fatal(err)
	}
	if err := session.Query(`TRUNCATE goncordia_schema_migrations`).WithContext(ctx).Exec(); err != nil {
		t.Fatal(err)
	}

	clk.Advance(time.Hour)
	rows, err := d.Executor().JobFetchBatch(ctx, driver.FetchParams{Queue: job.Queue, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("job unexpectedly remained in lookup before backfill: %+v", rows)
	}
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err = d.Executor().JobFetchBatch(ctx, driver.FetchParams{
		Queue: job.Queue, Limit: 1, WorkerID: "backfill-worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != job.ID {
		t.Fatalf("backfilled scheduled job was not claimable: %+v", rows)
	}
}

func TestCassandra_UniqueJobs(t *testing.T) {
	skipIfNoDocker(t)
	session, cleanup := newTestSession(t)
	defer cleanup()

	ctx := context.Background()
	d := cassandradriver.New(session)
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	client := cassandradriver.NewClient(d, goncordia.ClientConfig{})

	opts := &core.InsertOpts{UniqueOpts: &core.UniqueOpts{ByArgs: true, ByQueue: true}}

	r1, err := client.Enqueue(ctx, EmailJob{To: "dup@test.com", Subject: "Hello"}, opts)
	if err != nil {
		t.Fatalf("first insert failed: %v", err)
	}
	if r1.UniqueSkip {
		t.Fatal("first insert should not be a duplicate")
	}

	r2, err := client.Enqueue(ctx, EmailJob{To: "dup@test.com", Subject: "Hello"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !r2.UniqueSkip {
		t.Fatal("expected second insert to be a duplicate")
	}
}

func TestCassandra_RetryAndDiscard(t *testing.T) {
	skipIfNoDocker(t)
	session, cleanup := newTestSession(t)
	defer cleanup()

	ctx := context.Background()
	d := cassandradriver.New(session)
	if err := d.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	var attempts atomic.Int64
	registry := core.NewRegistry()
	core.RegisterWorker(registry, core.WorkerFunc[EmailJob](func(_ context.Context, _ *core.Job[EmailJob]) error {
		attempts.Add(1)
		return errors.New("always fails")
	}), core.WorkerOpts{MaxRetry: 2})

	client := cassandradriver.NewClient(d, goncordia.ClientConfig{})
	if _, err := client.Enqueue(ctx, EmailJob{To: "fail@test.com"}, nil); err != nil {
		t.Fatal(err)
	}

	pool := cassandradriver.NewWorkerPool(d, registry, goncordia.WorkerConfig{
		Queues:       []string{"default"},
		Concurrency:  1,
		PollInterval: 50 * time.Millisecond,
		RetryPolicy:  core.FixedRetry{Delay: 100 * time.Millisecond},
	})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go pool.Start(runCtx) //nolint:errcheck

	deadline := time.Now().Add(15 * time.Second)
	for attempts.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timeout: only %d attempts", attempts.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = pool.Shutdown(context.Background())
	if got := attempts.Load(); got < 2 {
		t.Errorf("expected >= 2 attempts, got %d", got)
	}
}

// terminator is what the tests need from a container.
type terminator interface {
	Terminate(context.Context, ...testcontainers.TerminateOption) error
}

// noContainer stands in when the suite runs against an existing node.
type noContainer struct{}

func (noContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error { return nil }
