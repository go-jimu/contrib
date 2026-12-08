//go:build integration

package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/transaction"
	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const integrationMySQLImage = "mysql:8.4"

// integrationDSN is the DSN of the MySQL server TestMain starts for the run.
var integrationDSN string

// TestMain starts one MySQL server for every test and terminates it after
// the run.
func TestMain(m *testing.M) {
	container, dsn, err := startMySQL()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	integrationDSN = dsn
	code := m.Run()
	terminate(container)
	os.Exit(code)
}

func terminate(container testcontainers.Container) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := container.Terminate(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "terminate mysql container:", err)
	}
}

func startMySQL() (testcontainers.Container, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        integrationMySQLImage,
			ExposedPorts: []string{"3306/tcp"},
			Env: map[string]string{
				"MYSQL_ROOT_PASSWORD": "secret",
				"MYSQL_DATABASE":      "jimu",
			},
			// The entrypoint runs a temporary server for initialization first;
			// newDB pings until the real server answers.
			WaitingFor: wait.ForListeningPort("3306/tcp").WithStartupTimeout(3 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("start mysql container: %w", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "3306/tcp", "")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, "", fmt.Errorf("mysql endpoint: %w", err)
	}
	return container, fmt.Sprintf("root:secret@tcp(%s)/jimu?parseTime=true", endpoint), nil
}

// newDB returns a DB on a fresh, empty item table, and its *sql.DB.
func newDB(t *testing.T, opts ...jimumysql.Option) (*jimumysql.DB, *sql.DB) {
	t.Helper()
	sqlDB, err := sql.Open("mysql", integrationDSN)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := pingUntilReady(sqlDB); err != nil {
		t.Fatalf("ping mysql: %v", err)
	}
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS item",
		"CREATE TABLE item (id VARCHAR(36) NOT NULL PRIMARY KEY, value INT NOT NULL)",
	} {
		if _, err := sqlDB.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	db, err := jimumysql.New(sqlDB, opts...)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return db, sqlDB
}

// pingUntilReady waits out the entrypoint's temporary server, which accepts
// connections and then restarts.
func pingUntilReady(db *sql.DB) error {
	deadline := time.Now().Add(time.Minute)
	for {
		err := db.Ping()
		if err == nil {
			if _, err = db.Exec("SELECT 1"); err == nil {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func insert(ctx context.Context, db *jimumysql.DB, id string, value int) error {
	session, err := db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.ExecContext(ctx, "INSERT INTO item (id, value) VALUES (?, ?)", id, value)
	return err
}

func update(ctx context.Context, db *jimumysql.DB, id string, value int) error {
	session, err := db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.ExecContext(ctx, "UPDATE item SET value = ? WHERE id = ?", value, id)
	return err
}

// count reads committed rows on the pool, outside any transaction.
func count(t *testing.T, sqlDB *sql.DB, ids ...string) int64 {
	t.Helper()
	var total int64
	for _, id := range ids {
		var n int64
		if err := sqlDB.QueryRow("SELECT COUNT(*) FROM item WHERE id = ?", id).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", id, err)
		}
		total += n
	}
	return total
}

func TestIntegrationCommitAndRollback(t *testing.T) {
	db, sqlDB := newDB(t)
	ctx := context.Background()

	if err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "a", 1); err != nil {
			return err
		}
		if n := count(t, sqlDB, "a"); n != 0 {
			t.Errorf("uncommitted row visible on the pool: count = %d", n)
		}
		return insert(ctx, db, "b", 2)
	}); err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if n := count(t, sqlDB, "a", "b"); n != 2 {
		t.Fatalf("committed rows = %d, want 2", n)
	}

	want := errors.New("use case failed")
	err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "c", 3); err != nil {
			return err
		}
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("Within() error = %v, want %v", err, want)
	}
	if n := count(t, sqlDB, "c"); n != 0 {
		t.Fatalf("rolled-back row visible: count = %d", n)
	}
}

func TestIntegrationPreparedStatementRunsInTransaction(t *testing.T) {
	db, sqlDB := newDB(t)
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		stmt, err := session.PrepareContext(ctx, "INSERT INTO item (id, value) VALUES (?, ?)")
		if err != nil {
			return err
		}
		defer stmt.Close()
		if _, err := stmt.ExecContext(ctx, "prepared", 1); err != nil {
			return err
		}
		return errors.New("roll back")
	})
	if err == nil {
		t.Fatal("Within() error = nil, want the rollback error")
	}
	if n := count(t, sqlDB, "prepared"); n != 0 {
		t.Fatalf("prepared statement escaped the transaction: count = %d", n)
	}
}

func TestIntegrationPanicRollsBack(t *testing.T) {
	db, sqlDB := newDB(t)
	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Fatalf("recover() = %v, want boom", r)
			}
		}()
		_ = db.Manager().Within(context.Background(), func(ctx context.Context) error {
			if err := insert(ctx, db, "panicked", 1); err != nil {
				return err
			}
			panic("boom")
		})
	}()
	if n := count(t, sqlDB, "panicked"); n != 0 {
		t.Fatalf("row written before the panic survived: count = %d", n)
	}
}

func TestIntegrationNestedWithinIsRejected(t *testing.T) {
	db, sqlDB := newDB(t)
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		if err := insert(ctx, db, "outer", 1); err != nil {
			return err
		}
		return db.Manager().Within(ctx, func(ctx context.Context) error {
			return insert(ctx, db, "inner", 1)
		})
	})
	if !errors.Is(err, transaction.ErrNested) {
		t.Fatalf("Within() error = %v, want %v", err, transaction.ErrNested)
	}
	if n := count(t, sqlDB, "outer", "inner"); n != 0 {
		t.Fatalf("rows written = %d, want 0", n)
	}
}

func TestIntegrationSessionOutsideTransactionAutocommits(t *testing.T) {
	db, sqlDB := newDB(t)
	if err := insert(context.Background(), db, "a", 1); err != nil {
		t.Fatalf("insert outside a transaction: %v", err)
	}
	if n := count(t, sqlDB, "a"); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
}

func TestIntegrationSessionFailsClosed(t *testing.T) {
	db, sqlDB := newDB(t)
	other, err := jimumysql.New(sqlDB)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	var committed context.Context
	if err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		committed = ctx
		if err := insert(ctx, other, "foreign", 1); !errors.Is(err, transaction.ErrForeignTransaction) {
			t.Errorf("Session() of another DB error = %v, want %v", err, transaction.ErrForeignTransaction)
		}
		return nil
	}); err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	var rolledBack context.Context
	_ = db.Manager().Within(context.Background(), func(ctx context.Context) error {
		rolledBack = ctx
		return errors.New("roll back")
	})

	for name, kept := range map[string]context.Context{"committed": committed, "rolled back": rolledBack} {
		if err := insert(kept, db, "kept", 1); !errors.Is(err, transaction.ErrTransactionDone) {
			t.Errorf("Session() on a ctx kept from a %s transaction error = %v, want %v", name, err, transaction.ErrTransactionDone)
		}
	}
	if n := count(t, sqlDB, "foreign", "kept"); n != 0 {
		t.Fatalf("a rejected write reached the database: count = %d", n)
	}
}

func TestIntegrationTxSessionNeedsTransaction(t *testing.T) {
	db, sqlDB := newDB(t)
	if _, err := db.TxSession(context.Background()); !errors.Is(err, transaction.ErrNoTransaction) {
		t.Fatalf("TxSession() outside a transaction error = %v, want %v", err, transaction.ErrNoTransaction)
	}
	var kept context.Context
	if err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		kept = ctx
		session, err := db.TxSession(ctx)
		if err != nil {
			return err
		}
		_, err = session.ExecContext(ctx, "INSERT INTO item (id, value) VALUES (?, ?)", "strict", 1)
		return err
	}); err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if n := count(t, sqlDB, "strict"); n != 1 {
		t.Fatalf("count = %d, want the committed row", n)
	}
	if _, err := db.TxSession(kept); !errors.Is(err, transaction.ErrTransactionDone) {
		t.Fatalf("TxSession() on a kept ctx error = %v, want %v", err, transaction.ErrTransactionDone)
	}
}

func TestIntegrationWithinOrJoin(t *testing.T) {
	db, sqlDB := newDB(t)
	saveTwo := func(ctx context.Context, prefix string) error {
		return db.Manager().WithinOrJoin(ctx, func(ctx context.Context) error {
			if err := insert(ctx, db, prefix+"-1", 1); err != nil {
				return err
			}
			return insert(ctx, db, prefix+"-1", 2) // duplicate key
		})
	}

	if err := saveTwo(context.Background(), "own"); err == nil {
		t.Fatal("WithinOrJoin() error = nil, want a duplicate key error")
	}
	if n := count(t, sqlDB, "own-1"); n != 0 {
		t.Fatalf("own transaction left a partial write: count = %d", n)
	}

	_ = db.Manager().Within(context.Background(), func(ctx context.Context) error {
		if err := insert(ctx, db, "outer", 1); err != nil {
			return err
		}
		return saveTwo(ctx, "joined")
	})
	if n := count(t, sqlDB, "outer", "joined-1"); n != 0 {
		t.Fatalf("joined failure did not roll back the caller's transaction: count = %d", n)
	}
}

func TestIntegrationTxOptions(t *testing.T) {
	db, sqlDB := newDB(t, jimumysql.WithTxOptions(sql.TxOptions{ReadOnly: true}))
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		return insert(ctx, db, "read-only", 1)
	})
	// ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION
	if mysqlErr, ok := errors.AsType[*mysql.MySQLError](err); !ok || mysqlErr.Number != 1792 {
		t.Fatalf("Within() error = %v, want MySQL error 1792", err)
	}
	if n := count(t, sqlDB, "read-only"); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

func TestIntegrationDeadlockIsConflict(t *testing.T) {
	db, _ := newDB(t)
	for _, id := range []string{"x", "y"} {
		if err := insert(context.Background(), db, id, 0); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}

	// Each transaction locks its first row, waits until both hold one, then
	// locks the other's row: InnoDB picks one as the deadlock victim.
	var holding sync.WaitGroup
	holding.Add(2)
	run := func(first, second string) error {
		return db.Manager().Within(context.Background(), func(ctx context.Context) error {
			err := update(ctx, db, first, 1)
			holding.Done()
			if err != nil {
				return err
			}
			holding.Wait()
			return update(ctx, db, second, 1)
		})
	}
	errs := make(chan error, 2)
	go func() { errs <- run("x", "y") }()
	go func() { errs <- run("y", "x") }()

	var conflicts, successes int
	for range 2 {
		err := <-errs
		switch {
		case err == nil:
			successes++
		case errors.Is(err, transaction.ErrConflict):
			conflicts++
		default:
			t.Errorf("Within() error = %v, want nil or ErrConflict", err)
		}
	}
	if conflicts != 1 || successes != 1 {
		t.Fatalf("conflicts = %d, successes = %d; want one of each", conflicts, successes)
	}
}

func TestIntegrationLockWaitTimeoutIsConflictAndRollsBack(t *testing.T) {
	db, sqlDB := newDB(t)
	if err := insert(context.Background(), db, "locked", 0); err != nil {
		t.Fatalf("seed: %v", err)
	}

	locked := make(chan struct{})
	release := make(chan struct{})
	holder := make(chan error, 1)
	go func() {
		holder <- db.Manager().Within(context.Background(), func(ctx context.Context) error {
			err := update(ctx, db, "locked", 1)
			close(locked)
			if err != nil {
				return err
			}
			<-release
			return nil
		})
	}()
	<-locked

	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		if _, err := session.ExecContext(ctx, "SET SESSION innodb_lock_wait_timeout = 1"); err != nil {
			return err
		}
		if err := insert(ctx, db, "waiter", 1); err != nil {
			return err
		}
		return update(ctx, db, "locked", 2) // waits for the holder, then 1205
	})
	close(release)
	if holdErr := <-holder; holdErr != nil {
		t.Fatalf("holder Within() error = %v", holdErr)
	}
	if !errors.Is(err, transaction.ErrConflict) {
		t.Fatalf("Within() error = %v, want %v", err, transaction.ErrConflict)
	}
	// MySQL rolls back only the statement on 1205; the Manager rolls back
	// the rest.
	if n := count(t, sqlDB, "waiter"); n != 0 {
		t.Fatalf("write before the timeout survived: count = %d", n)
	}
}

func TestIntegrationKilledConnectionIsOutcomeUnknown(t *testing.T) {
	db, sqlDB := newDB(t)
	afterCommit := false
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		if err := insert(ctx, db, "killed", 1); err != nil {
			return err
		}
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		var connectionID int64
		if err := session.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connectionID); err != nil {
			return err
		}
		if _, err := sqlDB.Exec(fmt.Sprintf("KILL %d", connectionID)); err != nil {
			return err
		}
		return transaction.AfterCommit(ctx, func(context.Context) { afterCommit = true })
	})
	if !errors.Is(err, transaction.ErrOutcomeUnknown) {
		t.Fatalf("Within() error = %v, want %v", err, transaction.ErrOutcomeUnknown)
	}
	if afterCommit {
		t.Fatal("AfterCommit hook ran after an unknown outcome")
	}
	// The server rolled back when it killed the connection; a caller could
	// only learn that by reading back.
	if n := count(t, sqlDB, "killed"); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

// TestIntegrationCancelledContextBeforeCommit covers the ctx of Within ending
// after fn's statements and before COMMIT: database/sql rolls back instead.
func TestIntegrationCancelledContextBeforeCommit(t *testing.T) {
	db, sqlDB := newDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	afterCommit := false
	err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "cancelled", 1); err != nil {
			return err
		}
		if err := transaction.AfterCommit(ctx, func(context.Context) { afterCommit = true }); err != nil {
			return err
		}
		return transaction.BeforeCommit(ctx, func(context.Context) error {
			cancel()
			return nil
		})
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, transaction.ErrOutcomeUnknown) {
		t.Fatalf("Within() error = %v, want context.Canceled, not ErrOutcomeUnknown: COMMIT was never sent", err)
	}
	if afterCommit {
		t.Fatal("AfterCommit hook ran after the transaction rolled back")
	}
	if n := count(t, sqlDB, "cancelled"); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

// TestIntegrationCancelledContextInFn covers the ctx of Within ending inside
// fn: database/sql has rolled back, and Within reports fn's error alone.
func TestIntegrationCancelledContextInFn(t *testing.T) {
	db, sqlDB := newDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "cancelled", 1); err != nil {
			return err
		}
		cancel()
		return insert(ctx, db, "after-cancel", 1)
	})
	if !errors.Is(err, context.Canceled) || errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("Within() error = %v, want context.Canceled without a Rollback error", err)
	}
	if n := count(t, sqlDB, "cancelled", "after-cancel"); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}
