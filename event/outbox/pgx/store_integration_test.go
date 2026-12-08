//go:build integration

package pgx_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-jimu/components/event"
	"github.com/go-jimu/components/event/outbox"
	"github.com/go-jimu/components/event/outbox/outboxtest"
	"github.com/go-jimu/components/retry"
	"github.com/go-jimu/components/transaction"
	outboxpgx "github.com/go-jimu/contrib/event/outbox/pgx"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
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
// params are extra connection parameters, such as a query exec mode.
func newStore(t *testing.T, params ...string) (*outboxpgx.Store, *jimupgx.DB, *pgxpool.Pool) {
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
	store, err := outboxpgx.New(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+outboxpgx.DefaultTable); err != nil {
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
			outboxtest.TestStore(t, func(t *testing.T) outboxtest.Harness {
				store, db, pool := newStore(t, "default_query_exec_mode="+mode)
				// A second DB on the same pool has its own Manager, so its
				// transactions are foreign to store.
				other, err := jimupgx.New(pool)
				if err != nil {
					t.Fatal(err)
				}
				return outboxtest.Harness{Store: store, Transactor: db.Manager(), Foreign: other.Manager()}
			})
		})
	}
}

func TestIntegrationCreateTableIsIdempotent(t *testing.T) {
	store, _, pool := newStore(t)
	if err := store.CreateTable(context.Background()); err != nil {
		t.Fatalf("second CreateTable() error = %v", err)
	}
	var indexes int
	if err := pool.QueryRow(context.Background(),
		"SELECT COUNT(*) FROM pg_indexes WHERE tablename = $1", outboxpgx.DefaultTable).Scan(&indexes); err != nil {
		t.Fatal(err)
	}
	if indexes != 4 {
		t.Fatalf("indexes = %d, want the primary key and three partial indexes", indexes)
	}
}

type OrderPaid struct {
	OrderID string `json:"order_id"`
}

func (OrderPaid) Kind() event.Kind { return "order.paid" }

type projector struct {
	mu   sync.Mutex
	runs map[string]int
}

func (*projector) Name() string            { return "projector" }
func (*projector) Listening() []event.Kind { return []event.Kind{OrderPaid{}.Kind()} }

func (p *projector) Handle(_ context.Context, e event.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runs[e.(OrderPaid).OrderID]++
	return nil
}

func (p *projector) count() (orders, runs int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, n := range p.runs {
		orders++
		runs += n
	}
	return orders, runs
}

func waitSettled(t *testing.T, store *outboxpgx.Store) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		counts, err := store.Counts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(counts) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("records still open: %+v", counts)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func runOutbox(t *testing.T, ob *outbox.Outbox) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ob.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run() error = %v", err)
		}
	})
}

// TestIntegrationRelaysShareRecords runs two Outboxes, as two processes,
// over one table: every committed order runs once, and a rolled back one
// never runs.
func TestIntegrationRelaysShareRecords(t *testing.T) {
	store, db, pool := newStore(t)
	for _, q := range []string{"DROP TABLE IF EXISTS orders", "CREATE TABLE orders (id TEXT PRIMARY KEY)"} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}
	handler := &projector{runs: map[string]int{}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var outboxes []*outbox.Outbox
	for i := range 2 {
		registry := outbox.NewRegistry()
		if err := outbox.Register[OrderPaid](registry); err != nil {
			t.Fatal(err)
		}
		ob, err := outbox.New(store, registry, outbox.WithLogger(logger),
			outbox.WithOwner(fmt.Sprintf("relay-%d", i)), outbox.WithPollInterval(10*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		if err := ob.Subscribe(handler); err != nil {
			t.Fatal(err)
		}
		runOutbox(t, ob)
		outboxes = append(outboxes, ob)
	}

	const orders = 30
	placeOrder := func(i int, fail bool) error {
		return db.Manager().Within(context.Background(), func(ctx context.Context) error {
			session, err := db.Session(ctx)
			if err != nil {
				return err
			}
			id := fmt.Sprintf("o-%d", i)
			if _, err := session.Exec(ctx, "INSERT INTO orders (id) VALUES ($1)", id); err != nil {
				return err
			}
			if err := outboxes[i%2].Dispatch(ctx, OrderPaid{OrderID: id}); err != nil {
				return err
			}
			if fail {
				return errors.New("payment declined")
			}
			return nil
		})
	}
	var wg sync.WaitGroup
	for i := range orders {
		wg.Go(func() {
			if err := placeOrder(i, false); err != nil {
				t.Errorf("order %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if err := placeOrder(orders, true); err == nil {
		t.Fatal("declined order committed")
	}

	waitSettled(t, store)
	if n, runs := handler.count(); n != orders || runs != orders {
		t.Fatalf("handled %d orders in %d runs, want %d orders run once each", n, runs, orders)
	}
}

// projectOnce writes each order into the projection table and calls
// MarkDone in one transaction of db, on the ctx Handle received; the first
// transaction of every order rolls back at commit time.
type projectOnce struct {
	db       *jimupgx.DB
	mu       sync.Mutex
	attempts map[string]int
}

func (*projectOnce) Name() string            { return "projection" }
func (*projectOnce) Listening() []event.Kind { return []event.Kind{OrderPaid{}.Kind()} }

func (p *projectOnce) Handle(ctx context.Context, e event.Event) error {
	id := e.(OrderPaid).OrderID
	p.mu.Lock()
	p.attempts[id]++
	first := p.attempts[id] == 1
	p.mu.Unlock()
	return p.db.Manager().Within(ctx, func(ctx context.Context) error {
		session, err := p.db.Session(ctx)
		if err != nil {
			return err
		}
		if _, err := session.Exec(ctx, "INSERT INTO projection (order_id) VALUES ($1)", id); err != nil {
			return err
		}
		if err := outbox.MarkDone(ctx); err != nil {
			return err
		}
		if !first {
			return nil
		}
		// Fail at commit time, after MarkDone advanced the progress in this
		// transaction: the rollback must undo both.
		return transaction.BeforeCommit(ctx, func(context.Context) error {
			return errors.New("deadlock at commit, retry")
		})
	})
}

// TestIntegrationHandlerWritesOnce runs a handler whose writes go to the
// Store's database: a rolled back attempt leaves neither a row nor progress,
// and every order ends with exactly one row.
func TestIntegrationHandlerWritesOnce(t *testing.T) {
	store, db, pool := newStore(t)
	for _, q := range []string{
		"DROP TABLE IF EXISTS projection",
		"CREATE TABLE projection (order_id TEXT NOT NULL)", // no key: a duplicate write would show
	} {
		if _, err := pool.Exec(context.Background(), q); err != nil {
			t.Fatal(err)
		}
	}
	registry := outbox.NewRegistry()
	if err := outbox.Register[OrderPaid](registry); err != nil {
		t.Fatal(err)
	}
	ob, err := outbox.New(store, registry, outbox.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		outbox.WithPollInterval(10*time.Millisecond),
		outbox.WithBackoff(retry.Constant(retry.ConstantConfig{Delay: time.Millisecond, Jitter: retry.JitterNone})))
	if err != nil {
		t.Fatal(err)
	}
	handler := &projectOnce{db: db, attempts: map[string]int{}}
	if err := ob.Subscribe(handler); err != nil {
		t.Fatal(err)
	}
	runOutbox(t, ob)

	// Two events in one record: the second's progress commits with its row.
	err = db.Manager().Within(context.Background(), func(ctx context.Context) error {
		return ob.DispatchAll(ctx, []event.Event{OrderPaid{OrderID: "o-1"}, OrderPaid{OrderID: "o-2"}})
	})
	if err != nil {
		t.Fatal(err)
	}
	waitSettled(t, store)

	rows, err := pool.Query(context.Background(), "SELECT order_id, COUNT(*) FROM projection GROUP BY order_id ORDER BY order_id")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			t.Fatal(err)
		}
		got[id] = n
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["o-1"] != 1 || got["o-2"] != 1 {
		t.Fatalf("projection rows %v, want o-1 and o-2 once each", got)
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	if handler.attempts["o-1"] != 2 || handler.attempts["o-2"] != 2 {
		t.Fatalf("attempts %v, want two per order: one rolled back, one committed", handler.attempts)
	}
}

func pendingRecord(id, handler string, at time.Time) outbox.Record {
	return outbox.Record{
		ID: id, Handler: handler,
		Events: []outbox.EncodedEvent{{Kind: "order.paid", Payload: []byte(`{"html":"<b>&</b>"}`)}},
		Status: outbox.StatusPending, CreatedAt: at, UpdatedAt: at, NextAttemptAt: at,
	}
}

// TestIntegrationIdentifiersAndCauses checks what PostgreSQL itself would
// change: identifiers keep case, payloads keep their bytes, and a cause the
// database could not store as given is made storable.
func TestIntegrationIdentifiersAndCauses(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)
	err := db.Manager().Within(t.Context(), func(ctx context.Context) error {
		return store.Insert(ctx, []outbox.Record{
			pendingRecord("rec-upper", "OrderProjector", now),
			pendingRecord("rec-lower", "orderprojector", now.Add(time.Millisecond)),
		})
	})
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Claiming only "OrderProjector" must not claim "orderprojector".
	claimed, err := store.Claim(t.Context(), outbox.ClaimRequest{
		Handlers: []string{"OrderProjector"}, Owner: "relay-A", Limit: 10,
		Now: now, LeaseUntil: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "rec-upper" {
		t.Fatalf("Claim returned %+v, want only rec-upper", claimed)
	}
	if got := string(claimed[0].Events[0].Payload); got != `{"html":"<b>&</b>"}` {
		t.Fatalf("payload = %s, want it unescaped", got)
	}
	if !claimed[0].CreatedAt.Equal(now) || !claimed[0].LeaseUntil.Equal(now.Add(time.Minute)) {
		t.Fatalf("CreatedAt = %v, LeaseUntil = %v; want %v and a minute later", claimed[0].CreatedAt, claimed[0].LeaseUntil, now)
	}

	// The same progress twice is no lost lease: the fence matches the
	// lease, not a progress below the new one.
	lease := outbox.LeaseOf(claimed[0])
	for i := range 2 {
		if err := store.Advance(t.Context(), lease, 1); err != nil {
			t.Fatalf("Advance #%d: %v", i+1, err)
		}
	}

	// An oversized cause, cut inside a rune, with invalid UTF-8 and a NUL
	// byte, all of which PostgreSQL would refuse or keep too long.
	cause := "bad\x00byte \xff " + strings.Repeat("错", 30000)
	if err := store.Fail(t.Context(), lease, cause); err != nil {
		t.Fatalf("Fail with an unstorable cause: %v", err)
	}
	failed, err := store.Failed(t.Context(), 10)
	if err != nil || len(failed) != 1 {
		t.Fatalf("Failed = (%d, %v), want 1 record", len(failed), err)
	}
	stored := failed[0].LastError
	if len(stored) > 65535 || !utf8.ValidString(stored) || strings.ContainsRune(stored, 0) ||
		!strings.HasPrefix(stored, "bad�byte � 错") {
		t.Fatalf("LastError = %.40q... (%d bytes), want valid UTF-8 without NUL, at most 65535 bytes", stored, len(stored))
	}
	if !failed[0].LeaseUntil.IsZero() || failed[0].LeaseOwner != "" {
		t.Fatalf("lease after Fail = %q until %v, want released", failed[0].LeaseOwner, failed[0].LeaseUntil)
	}
}

func TestIntegrationIDsAreNotCut(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)
	id := strings.Repeat("r", 64)
	for _, r := range []outbox.Record{pendingRecord(id, "a", now), pendingRecord(id+" ", "a", now)} {
		err := db.Manager().Within(t.Context(), func(ctx context.Context) error {
			return store.Insert(ctx, []outbox.Record{r})
		})
		if (err == nil) != (r.ID == id) {
			t.Fatalf("Insert(%d-character ID) = %v; want only the 64-character ID stored", len(r.ID), err)
		}
	}
}

// TestIntegrationInsertManyRecords covers a transaction writing more records
// than one INSERT statement takes.
func TestIntegrationInsertManyRecords(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)
	records := make([]outbox.Record, 2500)
	for i := range records {
		records[i] = pendingRecord(fmt.Sprintf("rec-%04d", i), "a", now)
	}
	if err := db.Manager().Within(t.Context(), func(ctx context.Context) error {
		return store.Insert(ctx, records)
	}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	counts, err := store.Counts(t.Context())
	if err != nil || len(counts) != 1 || counts[0].Records != len(records) {
		t.Fatalf("Counts = (%+v, %v), want %d pending records", counts, err, len(records))
	}
	claimed, err := store.Claim(t.Context(), outbox.ClaimRequest{
		Handlers: []string{"a"}, Owner: "relay", Limit: 3, Now: now, LeaseUntil: now.Add(time.Minute),
	})
	if err != nil || len(claimed) != 3 || claimed[0].ID != "rec-0000" || claimed[2].ID != "rec-0002" {
		t.Fatalf("Claim = (%v, %v), want the oldest three in order", claimed, err)
	}
}
