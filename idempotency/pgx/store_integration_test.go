//go:build integration

package pgx_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/idempotency"
	"github.com/go-jimu/components/idempotency/idempotencytest"
	idempgx "github.com/go-jimu/contrib/idempotency/pgx"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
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
// configure, when not nil, changes the pool's configuration.
func newStore(t *testing.T, configure func(*pgxpool.Config)) (*idempgx.Store, *jimupgx.DB, *pgxpool.Pool) {
	t.Helper()
	config, err := pgxpool.ParseConfig(integrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	if configure != nil {
		configure(config)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatalf("pgxpool.NewWithConfig() error = %v", err)
	}
	t.Cleanup(pool.Close)
	db, err := jimupgx.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	store, err := idempgx.New(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+idempgx.DefaultTable); err != nil {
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
	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeSimpleProtocol} {
		t.Run(mode.String(), func(t *testing.T) {
			idempotencytest.TestStore(t, func(t *testing.T) idempotencytest.Harness {
				store, db, pool := newStore(t, func(c *pgxpool.Config) { c.ConnConfig.DefaultQueryExecMode = mode })
				other, err := jimupgx.New(pool)
				if err != nil {
					t.Fatal(err)
				}
				return idempotencytest.Harness{Store: store, Transactor: db.Manager(), Foreign: other.Manager()}
			})
		})
	}
}

func TestIntegrationGuardDoWithinCommitsAndReplays(t *testing.T) {
	store, db, pool := newStore(t, nil)
	for _, q := range []string{"DROP TABLE IF EXISTS orders", "CREATE TABLE orders (id TEXT NOT NULL)"} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}

	guard, err := idempotency.New(store, idempotency.WithTransactor(db.Manager()))
	if err != nil {
		t.Fatal(err)
	}

	type createOrderResp struct {
		OrderID string `json:"order_id"`
	}
	fp, err := idempotency.Fingerprint(map[string]any{"sku": "book-1", "qty": 2})
	if err != nil {
		t.Fatal(err)
	}
	req := idempotency.Request{Scope: "order.create", Key: "req-1", Fingerprint: fp}
	insertOrder := func(ctx context.Context) error {
		session, err := db.Session(ctx)
		if err != nil {
			return err
		}
		_, err = session.Exec(ctx, "INSERT INTO orders (id) VALUES ($1)", "ord-1")
		return err
	}

	// 1. A failing attempt rolls back the business row and releases the lease.
	_, _, err = idempotency.DoWithin(t.Context(), guard, req, func(ctx context.Context) (createOrderResp, error) {
		if err := insertOrder(ctx); err != nil {
			return createOrderResp{}, err
		}
		return createOrderResp{}, errors.New("inventory check failed")
	})
	if err == nil {
		t.Fatal("first DoWithin succeeded, want error")
	}

	// 2. The retry commits the business row and the completed snapshot
	// atomically.
	calls := 0
	res1, replayed1, err := idempotency.DoWithin(t.Context(), guard, req, func(ctx context.Context) (createOrderResp, error) {
		calls++
		if err := insertOrder(ctx); err != nil {
			return createOrderResp{}, err
		}
		return createOrderResp{OrderID: "ord-1"}, nil
	})
	if err != nil || replayed1 || res1.OrderID != "ord-1" {
		t.Fatalf("second DoWithin = (%+v, %v, %v), want (ord-1, false, nil)", res1, replayed1, err)
	}

	// 3. A duplicate replays the snapshot without running fn.
	res2, replayed2, err := idempotency.DoWithin(t.Context(), guard, req, func(context.Context) (createOrderResp, error) {
		calls++
		return createOrderResp{OrderID: "ord-2"}, nil
	})
	if err != nil || !replayed2 || res2.OrderID != "ord-1" {
		t.Fatalf("replay DoWithin = (%+v, %v, %v), want (ord-1, true, nil)", res2, replayed2, err)
	}
	if calls != 1 {
		t.Fatalf("fn calls = %d, want 1", calls)
	}

	var count int
	if err := pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM orders WHERE id = $1", "ord-1").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("order rows = %d, want 1", count)
	}
}

type callerKey struct{}

// valueTracer records the callerKey value of every statement's ctx.
type valueTracer struct {
	mu   sync.Mutex
	seen []any
}

func (v *valueTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.seen = append(v.seen, ctx.Value(callerKey{}))
	return ctx
}

func (*valueTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (v *valueTracer) reset() []any {
	v.mu.Lock()
	defer v.mu.Unlock()
	seen := v.seen
	v.seen = nil
	return seen
}

// The conformance suite checks that Acquire, Release, and Purge commit outside
// a caller's transaction; this checks that they keep the caller's ctx values,
// such as a trace, on the statements they run there.
func TestIntegrationDetachedStatementsKeepCallerValues(t *testing.T) {
	tracer := &valueTracer{}
	store, db, _ := newStore(t, func(c *pgxpool.Config) { c.ConnConfig.Tracer = tracer })
	now := time.Now().Truncate(time.Millisecond)
	req := idempotency.AcquireRequest{
		Scope: "scope.detached", Key: "key-1", Fingerprint: "fp-1", Owner: "owner-1",
		Now: now, LeaseUntil: now.Add(time.Minute), ExpiresAt: now.Add(time.Hour),
	}
	ctx := context.WithValue(t.Context(), callerKey{}, "caller")

	err := db.Manager().Within(ctx, func(txCtx context.Context) error {
		tracer.reset()
		// Twice: a fresh key, then the existing-key transaction.
		for range 2 {
			if _, err := store.Acquire(txCtx, req); err != nil {
				return fmt.Errorf("Acquire: %w", err)
			}
		}
		if err := store.Release(txCtx, idempotency.Lease{Scope: req.Scope, Key: req.Key, Owner: req.Owner, Attempt: 1}); err != nil {
			return fmt.Errorf("Release: %w", err)
		}
		if _, err := store.Purge(txCtx, now.Add(2*time.Hour)); err != nil {
			return fmt.Errorf("Purge: %w", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within = %v, want nil", err)
	}
	seen := tracer.reset()
	if len(seen) < 6 { // insert, insert, BEGIN, SELECT, COMMIT, DELETE, ...
		t.Fatalf("tracer saw %d statements, want every statement of Acquire, Release, and Purge", len(seen))
	}
	for i, v := range seen {
		if v != "caller" {
			t.Fatalf("statement %d ran with callerKey %v, want the caller's value", i, v)
		}
	}
}

func TestIntegrationKeysAreExactAndBounded(t *testing.T) {
	store, _, _ := newStore(t, nil)
	now := time.Now() // nanoseconds, which the Store truncates
	acquire := func(key, fingerprint, owner string) (idempotency.AcquireResult, error) {
		return store.Acquire(t.Context(), idempotency.AcquireRequest{
			Scope: "ScopeA", Key: key, Fingerprint: fingerprint, Owner: owner,
			Now: now, LeaseUntil: now.Add(time.Minute), ExpiresAt: now.Add(time.Hour),
		})
	}

	// Case-differing keys and owners must not collide.
	upper, err := acquire("KeyAbC", "fp-1", "Pod-A")
	if err != nil || upper.Outcome != idempotency.AcquireNew {
		t.Fatalf("Acquire KeyAbC = (%+v, %v), want AcquireNew", upper, err)
	}
	if lower, err := acquire("keyabc", "fp-2", "pod-a"); err != nil || lower.Outcome != idempotency.AcquireNew {
		t.Fatalf("Acquire keyabc = (%+v, %v), want AcquireNew (no case collision)", lower, err)
	}

	// A wrong-case owner must not pass the lease fence.
	wrongOwner := upper.Lease
	wrongOwner.Owner = "pod-a"
	if err := store.Complete(t.Context(), wrongOwner, []byte("bad"), now.Add(time.Hour)); !errors.Is(err, idempotency.ErrLeaseLost) {
		t.Fatalf("Complete with wrong-case owner = %v, want ErrLeaseLost", err)
	}

	// An overlong key fails as a storage error, never cut: VARCHAR(191)
	// would cut a trailing space and merge the key with a shorter one.
	if res, err := acquire(strings.Repeat("k", 191), "fp-3", "Pod-A"); err != nil || res.Outcome != idempotency.AcquireNew {
		t.Fatalf("Acquire(191-character key) = (%+v, %v), want AcquireNew", res, err)
	}
	for _, key := range []string{strings.Repeat("k", 192), strings.Repeat("k", 191) + " "} {
		if res, err := acquire(key, "fp-4", "Pod-A"); err == nil {
			t.Fatalf("Acquire(%d-character key) = %+v, want SQLSTATE 23514", len(key), res)
		}
	}

	// The returned record matches the stored one, to the microsecond.
	stored, err := acquire("KeyAbC", "fp-1", "Pod-A")
	if err != nil || stored.Outcome != idempotency.AcquireInProgress {
		t.Fatalf("Acquire KeyAbC again = (%+v, %v), want AcquireInProgress", stored, err)
	}
	if got, want := stored.Record, upper.Record; !got.CreatedAt.Equal(want.CreatedAt) ||
		!got.UpdatedAt.Equal(want.UpdatedAt) || !got.LeaseUntil.Equal(want.LeaseUntil) || !got.ExpiresAt.Equal(want.ExpiresAt) {
		t.Fatalf("stored record %+v, want the times Acquire returned: %+v", got, want)
	}
}

// TestIntegrationNoExpiryAndBinaryResponse covers a completed record that
// never expires and a response that is not text.
func TestIntegrationNoExpiryAndBinaryResponse(t *testing.T) {
	store, _, _ := newStore(t, nil)
	now := time.Now().Truncate(time.Millisecond)
	req := idempotency.AcquireRequest{
		Scope: "s", Key: "forever", Fingerprint: "fp", Owner: "pod",
		Now: now, LeaseUntil: now.Add(time.Minute),
	}
	res, err := store.Acquire(t.Context(), req)
	if err != nil || res.Outcome != idempotency.AcquireNew || !res.Record.ExpiresAt.IsZero() {
		t.Fatalf("Acquire = (%+v, %v), want AcquireNew without ExpiresAt", res, err)
	}
	response := []byte{0x00, 0xff, 0xfe, '\\', 'x'}
	if err := store.Complete(t.Context(), res.Lease, response, time.Time{}); err != nil {
		t.Fatalf("Complete = %v", err)
	}
	if n, err := store.Purge(t.Context(), now.Add(100*365*24*time.Hour)); err != nil || n != 0 {
		t.Fatalf("Purge = (%d, %v), want a record without ExpiresAt kept", n, err)
	}
	req.Now = now.Add(time.Hour)
	replay, err := store.Acquire(t.Context(), req)
	if err != nil || replay.Outcome != idempotency.AcquireCompleted {
		t.Fatalf("Acquire after Complete = (%+v, %v), want AcquireCompleted", replay, err)
	}
	if !bytes.Equal(replay.Record.Response, response) || !replay.Record.ExpiresAt.IsZero() {
		t.Fatalf("replayed response %x, ExpiresAt %v; want %x and none", replay.Record.Response, replay.Record.ExpiresAt, response)
	}
}

// TestIntegrationPurgeSkipsLockedRecords covers Purge while a transaction
// holds an expired record's row: Purge deletes the rest and does not wait.
func TestIntegrationPurgeSkipsLockedRecords(t *testing.T) {
	store, db, pool := newStore(t, nil)
	base := time.Now().Truncate(time.Millisecond)
	if _, err := pool.Exec(context.Background(), fmt.Sprintf(
		"INSERT INTO %s (scope, idem_key, fingerprint, status, owner, attempt, lease_until, created_at, updated_at, expires_at) "+
			"SELECT 's', 'k-' || i, 'fp', 2, 'pod', 1, $1, $1, $1, $1 FROM generate_series(1, 2500) AS i",
		idempgx.DefaultTable), base); err != nil {
		t.Fatal(err)
	}
	locked := make(chan struct{})
	release := make(chan struct{})
	holder := make(chan error, 1)
	go func() {
		holder <- db.Manager().Within(context.Background(), func(ctx context.Context) error {
			session, err := db.TxSession(ctx)
			if err != nil {
				return err
			}
			_, err = session.Exec(ctx, "SELECT 1 FROM "+idempgx.DefaultTable+" WHERE scope = 's' AND idem_key = 'k-1' FOR UPDATE")
			close(locked)
			<-release
			return err
		})
	}()
	<-locked
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	n, err := store.Purge(ctx, base.Add(time.Second))
	close(release)
	if err != nil || n != 2499 {
		t.Fatalf("Purge = (%d, %v), want every record but the locked one", n, err)
	}
	if err := <-holder; err != nil {
		t.Fatal(err)
	}
	if n, err := store.Purge(t.Context(), base.Add(time.Second)); err != nil || n != 1 {
		t.Fatalf("second Purge = (%d, %v), want the record once unlocked", n, err)
	}
}
