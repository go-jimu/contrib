//go:build integration

package pgx_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/transaction"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const integrationPostgresImage = "postgres:18-alpine"

// integrationDSN is the DSN of the PostgreSQL server TestMain starts for the
// run.
var integrationDSN string

// TestMain starts one PostgreSQL server for every test and terminates it
// after the run.
func TestMain(m *testing.M) {
	container, dsn, err := startPostgres()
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
		fmt.Fprintln(os.Stderr, "terminate postgres container:", err)
	}
}

func startPostgres() (testcontainers.Container, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        integrationPostgresImage,
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_USER":     "jimu",
				"POSTGRES_PASSWORD": "secret",
				"POSTGRES_DB":       "jimu",
			},
			// The entrypoint runs a temporary server for initialization
			// first, which logs the same line once.
			WaitingFor: wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(3 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("start postgres container: %w", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "5432/tcp", "")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, "", fmt.Errorf("postgres endpoint: %w", err)
	}
	return container, fmt.Sprintf("postgres://jimu:secret@%s/jimu?sslmode=disable", endpoint), nil
}

// newDB returns a DB on a fresh, empty item table, and its pool.
func newDB(t *testing.T, opts ...jimupgx.Option) (*jimupgx.DB, *pgxpool.Pool) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), integrationDSN)
	if err != nil {
		t.Fatalf("pgxpool.New() error = %v", err)
	}
	t.Cleanup(pool.Close)
	for _, q := range []string{
		"DROP TABLE IF EXISTS item",
		"CREATE TABLE item (id TEXT PRIMARY KEY, value INT NOT NULL)",
	} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	db, err := jimupgx.New(pool, opts...)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return db, pool
}

func insert(ctx context.Context, db *jimupgx.DB, id string, value int) error {
	session, err := db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.Exec(ctx, "INSERT INTO item (id, value) VALUES ($1, $2)", id, value)
	return err
}

func update(ctx context.Context, db *jimupgx.DB, id string, value int) error {
	session, err := db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.Exec(ctx, "UPDATE item SET value = $1 WHERE id = $2", value, id)
	return err
}

// count reads committed rows on the pool, outside any transaction.
func count(t *testing.T, pool *pgxpool.Pool, ids ...string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM item WHERE id = ANY($1)", ids).Scan(&n); err != nil {
		t.Fatalf("count %v: %v", ids, err)
	}
	return n
}

func TestIntegrationCommitAndRollback(t *testing.T) {
	db, pool := newDB(t)
	ctx := context.Background()

	if err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "a", 1); err != nil {
			return err
		}
		if n := count(t, pool, "a"); n != 0 {
			t.Errorf("uncommitted row visible on the pool: count = %d", n)
		}
		return insert(ctx, db, "b", 2)
	}); err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if n := count(t, pool, "a", "b"); n != 2 {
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
	if n := count(t, pool, "c"); n != 0 {
		t.Fatalf("rolled-back row visible: count = %d", n)
	}
}

func TestIntegrationPanicRollsBack(t *testing.T) {
	db, pool := newDB(t)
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
	if n := count(t, pool, "panicked"); n != 0 {
		t.Fatalf("row written before the panic survived: count = %d", n)
	}
}

func TestIntegrationNestedWithinIsRejected(t *testing.T) {
	db, pool := newDB(t)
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
	if n := count(t, pool, "outer", "inner"); n != 0 {
		t.Fatalf("rows written = %d, want 0", n)
	}
}

func TestIntegrationSessionOutsideTransactionAutocommits(t *testing.T) {
	db, pool := newDB(t)
	if err := insert(context.Background(), db, "a", 1); err != nil {
		t.Fatalf("insert outside a transaction: %v", err)
	}
	if n := count(t, pool, "a"); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
}

func TestIntegrationSessionFailsClosed(t *testing.T) {
	db, pool := newDB(t)
	other, err := jimupgx.New(pool)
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
	if n := count(t, pool, "foreign", "kept"); n != 0 {
		t.Fatalf("a rejected write reached the database: count = %d", n)
	}
}

func TestIntegrationTxSessionNeedsTransaction(t *testing.T) {
	db, pool := newDB(t)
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
		if _, isTx := session.(pgx.Tx); isTx {
			t.Error("TxSession() returned a pgx.Tx, which lets a repository commit")
		}
		_, err = session.Exec(ctx, "INSERT INTO item (id, value) VALUES ($1, $2)", "strict", 1)
		return err
	}); err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if n := count(t, pool, "strict"); n != 1 {
		t.Fatalf("count = %d, want the committed row", n)
	}
	if _, err := db.TxSession(kept); !errors.Is(err, transaction.ErrTransactionDone) {
		t.Fatalf("TxSession() on a kept ctx error = %v, want %v", err, transaction.ErrTransactionDone)
	}
}

// TestIntegrationExecutorRunsEveryStatementKind checks that Query, QueryRow,
// SendBatch, and CopyFrom of the transaction's Executor run in the
// transaction.
func TestIntegrationExecutorRunsEveryStatementKind(t *testing.T) {
	db, pool := newDB(t)
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		session, err := db.TxSession(ctx)
		if err != nil {
			return err
		}
		if _, err := session.CopyFrom(ctx, pgx.Identifier{"item"}, []string{"id", "value"},
			pgx.CopyFromRows([][]any{{"copied-1", 1}, {"copied-2", 2}})); err != nil {
			return fmt.Errorf("CopyFrom: %w", err)
		}
		batch := &pgx.Batch{}
		batch.Queue("INSERT INTO item (id, value) VALUES ($1, $2)", "batched", 3)
		if err := session.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("SendBatch: %w", err)
		}
		var sum int
		if err := session.QueryRow(ctx, "SELECT SUM(value) FROM item").Scan(&sum); err != nil || sum != 6 {
			return fmt.Errorf("QueryRow sum = %d, %w; want 6", sum, err)
		}
		rows, err := session.Query(ctx, "SELECT id FROM item ORDER BY id")
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || strings.Join(ids, ",") != "batched,copied-1,copied-2" {
			return fmt.Errorf("Query ids = %v, %w", ids, err)
		}
		if n := count(t, pool, ids...); n != 0 {
			t.Errorf("uncommitted rows visible on the pool: count = %d", n)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within() error = %v", err)
	}
	if n := count(t, pool, "copied-1", "copied-2", "batched"); n != 3 {
		t.Fatalf("committed rows = %d, want 3", n)
	}
}

// TestIntegrationSessionEndedByRepository covers a repository that ends the
// transaction with a statement; PostgreSQL then autocommits later statements
// on that connection.
func TestIntegrationSessionEndedByRepository(t *testing.T) {
	for _, ending := range []string{"COMMIT", "ROLLBACK"} {
		t.Run(ending+" then another statement", func(t *testing.T) {
			db, pool := newDB(t)
			err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
				session, err := db.Session(ctx)
				if err != nil {
					return err
				}
				if _, err := session.Exec(ctx, ending); err != nil {
					return err
				}
				return insert(ctx, db, "after", 1)
			})
			if !errors.Is(err, jimupgx.ErrSessionEnded) || !errors.Is(err, transaction.ErrTransactionDone) {
				t.Fatalf("Within() error = %v, want ErrSessionEnded and ErrTransactionDone", err)
			}
			if n := count(t, pool, "after"); n != 0 {
				t.Fatalf("statement after the transaction ended autocommitted: count = %d", n)
			}
		})
		t.Run(ending+" then return nil", func(t *testing.T) {
			db, pool := newDB(t)
			afterCommit := false
			err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
				if err := transaction.AfterCommit(ctx, func(context.Context) { afterCommit = true }); err != nil {
					return err
				}
				session, err := db.Session(ctx)
				if err != nil {
					return err
				}
				_, err = session.Exec(ctx, ending)
				return err
			})
			if !errors.Is(err, jimupgx.ErrSessionEnded) || !errors.Is(err, transaction.ErrOutcomeUnknown) {
				t.Fatalf("Within() error = %v, want ErrSessionEnded and ErrOutcomeUnknown", err)
			}
			if afterCommit {
				t.Fatal("AfterCommit hook ran although the Manager never committed")
			}
			// The connection went back to the pool idle.
			if err := insert(context.Background(), db, "next", 1); err != nil {
				t.Fatalf("insert after the ended transaction: %v", err)
			}
			if n := count(t, pool, "next"); n != 1 {
				t.Fatalf("count = %d, want 1", n)
			}
		})
	}
}

// TestIntegrationClosedConnectionAtCommitIsOutcomeUnknown covers a
// repository that committed through its Executor before a cancelled statement
// closed the connection: COMMIT then never reaches the server, yet the work
// committed, so Within must not report a rollback.
func TestIntegrationClosedConnectionAtCommitIsOutcomeUnknown(t *testing.T) {
	db, pool := newDB(t)
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		if _, err := session.Exec(ctx, "INSERT INTO item (id, value) VALUES ('committed', 1)"); err != nil {
			return err
		}
		if _, err := session.Exec(ctx, "COMMIT"); err != nil {
			return err
		}
		short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		_, _ = session.Exec(short, "SELECT pg_sleep(5)") // closes the connection, swallowed
		return nil
	})
	if !errors.Is(err, transaction.ErrOutcomeUnknown) {
		t.Fatalf("Within() error = %v, want ErrOutcomeUnknown: the repository committed", err)
	}
	if n := count(t, pool, "committed"); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
	if acquired := pool.Stat().AcquiredConns(); acquired != 0 {
		t.Fatalf("acquired connections = %d, want 0: Commit must release the closed connection", acquired)
	}
}

func TestIntegrationWithinOrJoin(t *testing.T) {
	db, pool := newDB(t)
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
	if n := count(t, pool, "own-1"); n != 0 {
		t.Fatalf("own transaction left a partial write: count = %d", n)
	}

	_ = db.Manager().Within(context.Background(), func(ctx context.Context) error {
		if err := insert(ctx, db, "outer", 1); err != nil {
			return err
		}
		return saveTwo(ctx, "joined")
	})
	if n := count(t, pool, "outer", "joined-1"); n != 0 {
		t.Fatalf("joined failure did not roll back the caller's transaction: count = %d", n)
	}
}

// TestIntegrationSwallowedErrorRollsBackAtCommit covers fn ignoring a failed
// statement: PostgreSQL aborted the transaction, so COMMIT rolls back.
func TestIntegrationSwallowedErrorRollsBackAtCommit(t *testing.T) {
	db, pool := newDB(t)
	if err := insert(context.Background(), db, "taken", 0); err != nil {
		t.Fatalf("seed: %v", err)
	}
	afterCommit := false
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		if err := insert(ctx, db, "first", 1); err != nil {
			return err
		}
		_ = insert(ctx, db, "taken", 1) // duplicate key, ignored
		if err := insert(ctx, db, "second", 1); err == nil {
			t.Error("statement after a failed one succeeded, want SQLSTATE 25P02")
		}
		return transaction.AfterCommit(ctx, func(context.Context) { afterCommit = true })
	})
	if !errors.Is(err, pgx.ErrTxCommitRollback) || errors.Is(err, transaction.ErrOutcomeUnknown) {
		t.Fatalf("Within() error = %v, want pgx.ErrTxCommitRollback, not ErrOutcomeUnknown: the server reported the rollback", err)
	}
	if afterCommit {
		t.Fatal("AfterCommit hook ran after COMMIT rolled back")
	}
	if n := count(t, pool, "first", "second"); n != 0 {
		t.Fatalf("rows of the rolled back transaction = %d, want 0", n)
	}
}

// TestIntegrationDeferredConstraintFailsAtCommit covers a constraint checked
// at COMMIT: the server answers COMMIT with an error and rolls back, so
// Within returns that error as it returns fn's own.
func TestIntegrationDeferredConstraintFailsAtCommit(t *testing.T) {
	db, pool := newDB(t)
	for _, q := range []string{
		"DROP TABLE IF EXISTS deferred_item",
		"CREATE TABLE deferred_item (id TEXT, CONSTRAINT deferred_item_id_key UNIQUE (id) DEFERRABLE INITIALLY DEFERRED)",
	} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	afterCommit := false
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		for range 2 {
			if _, err := session.Exec(ctx, "INSERT INTO deferred_item (id) VALUES ('dup')"); err != nil {
				return fmt.Errorf("deferred check failed at the statement: %w", err)
			}
		}
		return transaction.AfterCommit(ctx, func(context.Context) { afterCommit = true })
	})
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || pgErr.Code != "23505" {
		t.Fatalf("Within() error = %v, want SQLSTATE 23505 from COMMIT", err)
	}
	if errors.Is(err, transaction.ErrOutcomeUnknown) || errors.Is(err, transaction.ErrConflict) {
		t.Fatalf("Within() error = %v, want neither ErrOutcomeUnknown nor ErrConflict", err)
	}
	if afterCommit {
		t.Fatal("AfterCommit hook ran after COMMIT failed")
	}
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM deferred_item").Scan(&n); err != nil || n != 0 {
		t.Fatalf("committed rows = %d, %v; want 0", n, err)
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
	// locks the other's row: PostgreSQL picks one as the deadlock victim.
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

func TestIntegrationLockTimeoutIsConflictAndRollsBack(t *testing.T) {
	db, pool := newDB(t)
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
		if _, err := session.Exec(ctx, "SET LOCAL lock_timeout = '200ms'"); err != nil {
			return err
		}
		if err := insert(ctx, db, "waiter", 1); err != nil {
			return err
		}
		return update(ctx, db, "locked", 2) // waits for the holder, then 55P03
	})
	close(release)
	if holdErr := <-holder; holdErr != nil {
		t.Fatalf("holder Within() error = %v", holdErr)
	}
	if !errors.Is(err, transaction.ErrConflict) {
		t.Fatalf("Within() error = %v, want %v", err, transaction.ErrConflict)
	}
	if n := count(t, pool, "waiter"); n != 0 {
		t.Fatalf("write before the timeout survived: count = %d", n)
	}
}

// TestIntegrationSerializationFailureIsConflict runs write skew under
// pgx.Serializable: two transactions each read both rows and write one. One
// must fail with SQLSTATE 40001, at a statement or at COMMIT.
func TestIntegrationSerializationFailureIsConflict(t *testing.T) {
	db, pool := newDB(t, jimupgx.WithTxOptions(pgx.TxOptions{IsoLevel: pgx.Serializable}))
	for _, id := range []string{"x", "y"} {
		if err := insert(context.Background(), db, id, 1); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}

	var read sync.WaitGroup
	read.Add(2)
	run := func(target string) error {
		return db.Manager().Within(context.Background(), func(ctx context.Context) error {
			session, err := db.Session(ctx)
			if err != nil {
				read.Done()
				return err
			}
			var sum int
			err = session.QueryRow(ctx, "SELECT SUM(value) FROM item").Scan(&sum)
			read.Done()
			if err != nil {
				return err
			}
			read.Wait()
			return update(ctx, db, target, sum)
		})
	}
	errs := make(chan error, 2)
	go func() { errs <- run("x") }()
	go func() { errs <- run("y") }()

	var conflicts, successes int
	for range 2 {
		err := <-errs
		switch {
		case err == nil:
			successes++
		case errors.Is(err, transaction.ErrConflict) && !errors.Is(err, transaction.ErrOutcomeUnknown):
			conflicts++
		default:
			t.Errorf("Within() error = %v, want nil or ErrConflict", err)
		}
	}
	if conflicts != 1 || successes != 1 {
		t.Fatalf("conflicts = %d, successes = %d; want one of each", conflicts, successes)
	}
	var sum int
	if err := pool.QueryRow(context.Background(), "SELECT SUM(value) FROM item").Scan(&sum); err != nil || sum != 3 {
		t.Fatalf("committed sum = %d, %v; want 3, as one transaction after the other", sum, err)
	}
}

func TestIntegrationKilledConnectionIsOutcomeUnknown(t *testing.T) {
	db, pool := newDB(t)
	afterCommit := false
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		if err := insert(ctx, db, "killed", 1); err != nil {
			return err
		}
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		var pid int32
		if err := session.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return err
		}
		var terminated bool
		if err := pool.QueryRow(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated); err != nil || !terminated {
			return fmt.Errorf("pg_terminate_backend = %v, %w", terminated, err)
		}
		return transaction.AfterCommit(ctx, func(context.Context) { afterCommit = true })
	})
	if !errors.Is(err, transaction.ErrOutcomeUnknown) {
		t.Fatalf("Within() error = %v, want %v", err, transaction.ErrOutcomeUnknown)
	}
	if errors.Is(err, jimupgx.ErrSessionEnded) {
		t.Fatalf("Within() error = %v, a killed connection is not a session a repository ended", err)
	}
	if afterCommit {
		t.Fatal("AfterCommit hook ran after an unknown outcome")
	}
	// The server rolled back when it terminated the backend; a caller could
	// only learn that by reading back.
	if n := count(t, pool, "killed"); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

// TestIntegrationCancelledContextBeforeCommit covers the ctx of Within ending
// after fn's statements and before COMMIT.
func TestIntegrationCancelledContextBeforeCommit(t *testing.T) {
	db, pool := newDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "cancelled", 1); err != nil {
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
	if n := count(t, pool, "cancelled"); n != 0 {
		t.Fatalf("count = %d, want 0: COMMIT never reached the server", n)
	}
}

// TestIntegrationCancelledUseCaseRollsBackCleanly covers a caller cancelling
// a use case that returns the ctx error: ROLLBACK still runs, so Within
// returns fn's error alone and the connection goes back to the pool idle.
func TestIntegrationCancelledUseCaseRollsBackCleanly(t *testing.T) {
	db, pool := newDB(t)
	newConns := pool.Stat().NewConnsCount()
	ctx, cancel := context.WithCancel(context.Background())
	err := db.Manager().Within(ctx, func(ctx context.Context) error {
		if err := insert(ctx, db, "cancelled", 1); err != nil {
			return err
		}
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Within() error = %v, want context.Canceled", err)
	}
	if strings.Contains(err.Error(), "rollback") {
		t.Fatalf("Within() error = %v, want no rollback error", err)
	}
	if n := count(t, pool, "cancelled"); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
	// newDB left one idle connection: the transaction took it, and count
	// reused it after ROLLBACK.
	if opened := pool.Stat().NewConnsCount() - newConns; opened != 0 {
		t.Fatalf("pool opened %d connections, want 0: the transaction's connection was discarded", opened)
	}
}
