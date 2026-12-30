package mongodriver_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	mongodriver "github.com/kirimatt/goncordia/driver/mongodb/v2"
)

// An unreachable server is reported as such, not as "not a replica set".
func TestNew_UnreachableServer(t *testing.T) {
	client, err := mongo.Connect(context.Background(), options.Client().ApplyURI("mongodb://127.0.0.1:1/").SetServerSelectionTimeout(200 * time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background()) //nolint:errcheck

	_, err = mongodriver.New(context.Background(), client, "goncordia_test")
	if err == nil {
		t.Fatal("New succeeded without a server")
	}
	if strings.Contains(err.Error(), "must run as a replica set") || !strings.Contains(err.Error(), "check that MongoDB runs as a replica set") {
		t.Fatalf("New err = %v, want a connection error", err)
	}
}
