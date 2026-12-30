// Package mongodriver provides a goncordia driver backed by MongoDB through the
// mongo-driver v1, which is deprecated upstream.
//
// Deprecated: use github.com/kirimatt/goncordia/driver/mongodbv2/v2, which
// uses mongo-driver v2 and the same collections, so both can run against one
// database while you migrate.
//
// Requires MongoDB 4.0+ with a replica set (or sharded cluster).
// Standalone deployments do not support multi-document transactions and will
// cause New to return an error at startup.
//
// The transaction type is mongo.SessionContext, so callers pass the same
// context they receive in a mongo.UseSession / WithTransaction callback:
//
//	err = mongoClient.UseSession(ctx, func(sc mongo.SessionContext) error {
//	    sc.StartTransaction()
//	    db.Collection("orders").InsertOne(sc, order)
//	    client.EnqueueTx(sc, sc, SendConfirmationArgs{OrderID: order.ID}, nil)
//	    return sc.CommitTransaction(sc)
//	})
package mongodriver

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	goncordia "github.com/kirimatt/goncordia/v2"
	"github.com/kirimatt/goncordia/v2/clock"
	"github.com/kirimatt/goncordia/v2/core"
	"github.com/kirimatt/goncordia/v2/driver"
)

const (
	jobsCollection    = "goncordia_jobs"
	queuesCollection  = "goncordia_queues"
	leadersCollection = "goncordia_leaders"
	cursorsCollection = "goncordia_schedule_cursors"
	resultsCollection = "goncordia_job_results"
)

// Driver implements driver.Driver[mongo.SessionContext].
type Driver struct {
	client *mongo.Client
	db     *mongo.Database
	clk    clock.Clock
}

// Option configures the Driver.
type Option func(*Driver)

// WithClock injects a custom clock (useful for tests).
func WithClock(c clock.Clock) Option { return func(d *Driver) { d.clk = c } }

// New creates a Driver connected to the given *mongo.Client. The caller retains
// ownership of client and must disconnect it after the driver is no longer in use.
// dbName is the database that will hold the goncordia collections.
// Returns an error if the server is not a replica set member (transactions require replica set).
func New(ctx context.Context, client *mongo.Client, dbName string, opts ...Option) (*Driver, error) {
	replicaSet, err := isReplicaSet(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("mongodriver: check that MongoDB runs as a replica set: %w", err)
	}
	if !replicaSet {
		return nil, errors.New(
			"mongodriver: MongoDB must run as a replica set (transactions require it). " +
				"Local dev: use 'mongo:8.0' with --replSet rs0 or use testcontainers.WithReplicaSet",
		)
	}
	d := &Driver{client: client, db: client.Database(dbName), clk: clock.Real{}}
	for _, o := range opts {
		o(d)
	}
	return d, nil
}

// Migrate creates the required indexes. Safe to call multiple times.
func (d *Driver) Migrate(ctx context.Context) error {
	jobs := d.db.Collection(jobsCollection)

	jobIndexes := []mongo.IndexModel{
		{
			Keys: bson.D{
				{Key: "queue", Value: 1},
				{Key: "state", Value: 1},
				{Key: "priority", Value: -1},
				{Key: "run_at", Value: 1},
				{Key: "created_at", Value: 1},
				{Key: "_id", Value: 1},
			},
			Options: options.Index().SetName("goncordia_jobs_fetch_v2"),
		},
		{
			Keys: bson.D{
				{Key: "queue", Value: 1},
				{Key: "unique_key", Value: 1},
			},
			Options: options.Index().
				SetName("goncordia_jobs_unique_key").
				SetUnique(true).
				SetPartialFilterExpression(bson.M{
					"unique_key": bson.M{"$exists": true},
				}),
		},
		{
			Keys: bson.D{{Key: "unique_key", Value: 1}},
			Options: options.Index().
				SetName("goncordia_jobs_unique_key_v2").
				SetUnique(true).
				SetPartialFilterExpression(bson.M{
					"unique_key": bson.M{"$exists": true},
				}),
		},
		{
			Keys: bson.D{
				{Key: "queue", Value: 1},
				{Key: "state", Value: 1},
				{Key: "lease_expires_at", Value: 1},
			},
			Options: options.Index().SetName("goncordia_jobs_running_lease"),
		},
		{
			// Retention reads expired terminal jobs through this index.
			Keys:    bson.D{{Key: "state", Value: 1}, {Key: "finalized_at", Value: 1}},
			Options: options.Index().SetName("goncordia_jobs_finalized"),
		},
	}
	if _, err := jobs.Indexes().CreateMany(ctx, jobIndexes); err != nil {
		return fmt.Errorf("create jobs indexes: %w", err)
	}

	queues := d.db.Collection(queuesCollection)
	if _, err := queues.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "name", Value: 1}},
		Options: options.Index().SetName("goncordia_queues_name").SetUnique(true),
	}); err != nil {
		return fmt.Errorf("create queues index: %w", err)
	}

	results := d.db.Collection(resultsCollection)
	if _, err := results.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "updated_at", Value: 1}},
		Options: options.Index().SetName("goncordia_job_results_updated"),
	}); err != nil {
		return fmt.Errorf("create results index: %w", err)
	}

	leaders := d.db.Collection(leadersCollection)
	if _, err := leaders.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "expires_at", Value: 1}},
		Options: options.Index().SetName("goncordia_leaders_ttl").SetExpireAfterSeconds(0),
	}); err != nil {
		return fmt.Errorf("create leaders index: %w", err)
	}
	return nil
}

func (d *Driver) Name() string { return "mongodb" }

func (d *Driver) Capabilities() driver.Capabilities {
	return driver.Capabilities{
		NativeTx:            true,
		ChangeStreams:       true,
		UniqueJobs:          true,
		SkipLocked:          false, // uses findOneAndUpdate instead
		ListenNotify:        false,
		AdvisoryLocks:       false,
		LinearizableLeases:  true,
		LinearizableCAS:     true,
		LifecycleTimestamps: true,
		BoundedFetch:        true,
		StrictFetchOrdering: true,
	}
}

func (d *Driver) Executor() driver.Executor {
	return &executor{client: d.client, db: d.db, clk: d.clk}
}

// UnwrapTx wraps an existing mongo.SessionContext as an ExecutorTx.
// The session's transaction must already be started by the caller.
// Commit/Rollback on the returned executor delegate to the session.
func (d *Driver) UnwrapTx(sc mongo.SessionContext) driver.ExecutorTx {
	return &txExecutor{db: d.db, sc: sc, clk: d.clk}
}

func (d *Driver) Listener() driver.Listener { return &listener{db: d.db} }
func (d *Driver) Close() error              { return nil }

// Client is a type alias so callers never write goncordia.Client[mongo.SessionContext].
type Client = goncordia.Client[mongo.SessionContext]

// WorkerPool is a type alias so callers never write goncordia.WorkerPool[mongo.SessionContext].
type WorkerPool = goncordia.WorkerPool[mongo.SessionContext]

// NewClient creates a Client bound to this MongoDB driver.
func NewClient(d *Driver, cfg goncordia.ClientConfig) *Client {
	return goncordia.NewClient[mongo.SessionContext](d, cfg)
}

// NewWorkerPool creates a WorkerPool bound to this MongoDB driver.
func NewWorkerPool(d *Driver, r *core.Registry, cfg goncordia.WorkerConfig) *WorkerPool {
	return goncordia.NewWorkerPool[mongo.SessionContext](d, r, cfg)
}

// FetchParams is a convenience constructor for driver.FetchParams used in tests.
func FetchParams(queue string, limit int) driver.FetchParams {
	return driver.FetchParams{Queue: queue, Limit: limit}
}

// isReplicaSet reports whether the server is a replica set member. An error
// means the server could not be asked, which is not the same as "no".
func isReplicaSet(ctx context.Context, client *mongo.Client) (bool, error) {
	res := client.Database("admin").RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}})
	var doc bson.M
	if err := res.Decode(&doc); err != nil {
		return false, err
	}
	_, ok := doc["setName"]
	return ok, nil
}

// compile-time check
var _ driver.Driver[mongo.SessionContext] = (*Driver)(nil)
