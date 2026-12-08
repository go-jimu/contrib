//go:build integration

package pgx_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/message/inbox"
	"github.com/go-jimu/components/message/inbox/inboxtest"
	inboxpgx "github.com/go-jimu/contrib/message/inbox/pgx"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const integrationPostgresImage = "postgres:18-alpine"

// integrationDSN is the DSN of the PostgreSQL server TestMain starts for the
// run. Its session time zone checks that stored times do not depend on it.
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
			Env:          map[string]string{"POSTGRES_USER": "jimu", "POSTGRES_PASSWORD": "secret", "POSTGRES_DB": "jimu"},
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
	return container, fmt.Sprintf("postgres://jimu:secret@%s/jimu?sslmode=disable&timezone=Asia/Shanghai", endpoint), nil
}

// newStore returns a Store on a fresh, empty table, its DB, and its pool.
// params are extra connection parameters, such as a query exec mode.
func newStore(t *testing.T, params ...string) (*inboxpgx.Store, *jimupgx.DB, *pgxpool.Pool) {
	t.Helper()
	dsn := integrationDSN
	for _, p := range params {
		dsn += "&" + p
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New() error = %v", err)
	}
	t.Cleanup(pool.Close)
	db, err := jimupgx.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	store, err := inboxpgx.New(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+inboxpgx.DefaultTable); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateTable(context.Background()); err != nil {
		t.Fatalf("CreateTable() error = %v", err)
	}
	return store, db, pool
}

func TestIntegrationStoreConformance(t *testing.T) {
	// The simple protocol, which PgBouncer in transaction mode needs, sends
	// arguments as text the server types from the statement.
	for _, mode := range []string{"cache_statement", "simple_protocol"} {
		t.Run(mode, func(t *testing.T) {
			inboxtest.TestStore(t, func(t *testing.T) inboxtest.Harness {
				store, db, pool := newStore(t, "default_query_exec_mode="+mode)
				other, err := jimupgx.New(pool)
				if err != nil {
					t.Fatal(err)
				}
				return inboxtest.Harness{Store: store, Transactor: db.Manager(), Foreign: other.Manager()}
			})
		})
	}
}

func TestIntegrationInboxMiddlewareDeduplicates(t *testing.T) {
	store, db, pool := newStore(t)
	for _, q := range []string{"DROP TABLE IF EXISTS deliveries", "CREATE TABLE deliveries (msg_id TEXT NOT NULL)"} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}

	ib, err := inbox.New(store, db.Manager())
	if err != nil {
		t.Fatal(err)
	}

	calls := 0
	failOnce := true
	h, err := message.NewHandler(
		func(ctx context.Context, msg message.Message, _ *wrapperspb.StringValue) error {
			calls++
			session, err := db.Session(ctx)
			if err != nil {
				return err
			}
			if _, err := session.Exec(ctx, "INSERT INTO deliveries (msg_id) VALUES ($1)", msg.ID()); err != nil {
				return err
			}
			if failOnce {
				failOnce = false
				return errors.New("transient error")
			}
			return nil
		},
		message.WithMiddleware(ib.Middleware("billing.invoice")),
	)
	if err != nil {
		t.Fatal(err)
	}

	msg, err := message.New(message.KindOf(&wrapperspb.StringValue{}), wrapperspb.String("ord-1"), message.WithID("msg-1"))
	if err != nil {
		t.Fatal(err)
	}

	// Attempt 1 rolls back both business row and inbox record.
	if err := h.Handle(t.Context(), msg); err == nil {
		t.Fatal("first Handle succeeded, want rollback error")
	}
	// Attempt 2 commits both business row and inbox record.
	if err := h.Handle(t.Context(), msg); err != nil {
		t.Fatalf("second Handle = %v, want nil", err)
	}
	// Attempt 3 is deduplicated cleanly without calling the handler.
	if err := h.Handle(t.Context(), msg); err != nil {
		t.Fatalf("third Handle = %v, want nil", err)
	}

	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2 (one rolled back, one committed)", calls)
	}
	var count int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM deliveries WHERE msg_id = $1", "msg-1").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("delivery rows = %d, want 1", count)
	}
}

// TestIntegrationWaiterInsertsAfterRollback covers the other half of
// "Deduplication": a transaction waiting on the same key records it once the
// first transaction rolls back.
func TestIntegrationWaiterInsertsAfterRollback(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)
	recorded := make(chan struct{})
	release := make(chan struct{})
	first := make(chan error, 1)
	rollback := errors.New("roll back")
	go func() {
		first <- db.Manager().Within(context.Background(), func(ctx context.Context) error {
			err := store.Record(ctx, "consumer-a", "race-1", now)
			close(recorded)
			if err != nil {
				return err
			}
			<-release
			return rollback
		})
	}()
	<-recorded

	waiter := make(chan error, 1)
	go func() {
		waiter <- db.Manager().Within(context.Background(), func(ctx context.Context) error {
			return store.Record(ctx, "consumer-a", "race-1", now)
		})
	}()
	select {
	case err := <-waiter:
		t.Fatalf("waiter returned %v before the first transaction ended, want it to wait", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-first; !errors.Is(err, rollback) {
		t.Fatalf("first Within = %v, want the rollback", err)
	}
	if err := <-waiter; err != nil {
		t.Fatalf("waiter Within = %v, want nil: the first transaction rolled back", err)
	}
	err := db.Manager().Within(context.Background(), func(ctx context.Context) error {
		return store.Record(ctx, "consumer-a", "race-1", now)
	})
	if !errors.Is(err, inbox.ErrDuplicate) {
		t.Fatalf("Record after the waiter committed = %v, want ErrDuplicate", err)
	}
}

func TestIntegrationKeysAreExactAndBounded(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)

	// Case-differing message IDs and consumers must not collide.
	err := db.Manager().Within(t.Context(), func(ctx context.Context) error {
		for _, key := range [][2]string{{"ConsumerA", "AbC123"}, {"ConsumerA", "abc123"}, {"consumera", "AbC123"}} {
			if err := store.Record(ctx, key[0], key[1], now); err != nil {
				return fmt.Errorf("Record %v: %w", key, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("case sensitivity: %v", err)
	}

	// Keys PostgreSQL cannot store as given fail as storage errors: never
	// cut, never ErrDuplicate.
	for name, id := range map[string]string{
		"overlong":      strings.Repeat("x", 192),
		"invalid UTF-8": "msg-\xff",
		"NUL byte":      "msg-\x00",
	} {
		err := db.Manager().Within(t.Context(), func(ctx context.Context) error {
			return store.Record(ctx, "ConsumerA", id, now)
		})
		if err == nil || errors.Is(err, inbox.ErrDuplicate) {
			t.Errorf("Record(%s message ID) = %v, want a storage error", name, err)
		}
	}
	err = db.Manager().Within(t.Context(), func(ctx context.Context) error {
		return store.Record(ctx, "ConsumerA", strings.Repeat("x", 191), now)
	})
	if err != nil {
		t.Fatalf("Record(191-character message ID) = %v, want nil", err)
	}
	// VARCHAR(191) would cut the trailing space and report the longest ID
	// as a duplicate of the one above: a distinct message dropped.
	err = db.Manager().Within(t.Context(), func(ctx context.Context) error {
		return store.Record(ctx, "ConsumerA", strings.Repeat("x", 191)+" ", now)
	})
	if err == nil || errors.Is(err, inbox.ErrDuplicate) {
		t.Fatalf("Record(191 characters and a space) = %v, want a storage error", err)
	}
}

func TestIntegrationPurgeInBatches(t *testing.T) {
	store, _, pool := newStore(t)
	base := time.Now().Truncate(time.Millisecond)
	if _, err := pool.Exec(context.Background(), fmt.Sprintf(
		"INSERT INTO %s (consumer, message_id, processed_at) "+
			"SELECT 'c', 'old-' || i, $1::timestamptz - make_interval(secs => i) FROM generate_series(1, 2500) AS i",
		inboxpgx.DefaultTable), base); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), fmt.Sprintf(
		"INSERT INTO %s (consumer, message_id, processed_at) VALUES ('c', 'new', $1)", inboxpgx.DefaultTable), base); err != nil {
		t.Fatal(err)
	}
	n, err := store.Purge(t.Context(), base)
	if err != nil || n != 2500 {
		t.Fatalf("Purge = (%d, %v), want (2500, nil)", n, err)
	}
	var left int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM "+inboxpgx.DefaultTable).Scan(&left); err != nil || left != 1 {
		t.Fatalf("records left = %d, %v; want the one at the cutoff", left, err)
	}
}
