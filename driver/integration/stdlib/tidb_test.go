package stdlib_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	stdlibdriver "github.com/kirimatt/goncordia/driver/stdlib/v2"
)

// TestStdlibMySQL_MigrateRejectsTiDB runs against a TiDB server named by
// GONCORDIA_TEST_TIDB_DSN, e.g. root@tcp(127.0.0.1:4000)/test.
func TestStdlibMySQL_MigrateRejectsTiDB(t *testing.T) {
	dsn := os.Getenv("GONCORDIA_TEST_TIDB_DSN")
	if dsn == "" {
		t.Skip("no TiDB server (GONCORDIA_TEST_TIDB_DSN unset)")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	err = stdlibdriver.New(db, stdlibdriver.MySQL).Migrate(context.Background())
	if !errors.Is(err, stdlibdriver.ErrUnsupportedServer) {
		t.Fatalf("Migrate on TiDB err = %v, want ErrUnsupportedServer", err)
	}
}
