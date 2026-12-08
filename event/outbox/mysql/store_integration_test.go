//go:build integration

package mysql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jimu/components/event"
	"github.com/go-jimu/components/event/outbox"
	"github.com/go-jimu/components/event/outbox/outboxtest"
	"github.com/go-jimu/components/retry"
	"github.com/go-jimu/components/transaction"
	outboxmysql "github.com/go-jimu/contrib/event/outbox/mysql"
	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
	_ "github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const integrationMySQLImage = "mysql:8.4"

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
			Env:          map[string]string{"MYSQL_ROOT_PASSWORD": "secret", "MYSQL_DATABASE": "jimu"},
			WaitingFor:   wait.ForListeningPort("3306/tcp").WithStartupTimeout(3 * time.Minute),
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
	// loc=Asia/Shanghai checks that stored times do not depend on the DSN.
	return container, fmt.Sprintf("root:secret@tcp(%s)/jimu?parseTime=true&loc=Asia%%2FShanghai", endpoint), nil
}

// newStore returns a Store on a fresh, empty table, and its DB.
func newStore(t *testing.T) (*outboxmysql.Store, *jimumysql.DB, *sql.DB) {
	t.Helper()
	sqlDB, err := sql.Open("mysql", integrationDSN)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if err := pingUntilReady(sqlDB); err != nil {
		t.Fatalf("ping mysql: %v", err)
	}
	db, err := jimumysql.New(sqlDB)
	if err != nil {
		t.Fatal(err)
	}
	store, err := outboxmysql.New(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("DROP TABLE IF EXISTS " + outboxmysql.DefaultTable); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateTable(context.Background()); err != nil {
		t.Fatalf("CreateTable() error = %v", err)
	}
	return store, db, sqlDB
}

// pingUntilReady waits out the entrypoint's temporary server, which accepts
// connections and then restarts.
func pingUntilReady(sqlDB *sql.DB) error {
	deadline := time.Now().Add(time.Minute)
	for {
		err := sqlDB.Ping()
		if err == nil {
			if _, err = sqlDB.Exec("SELECT 1"); err == nil {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Second)
	}
}

func TestIntegrationStoreConformance(t *testing.T) {
	outboxtest.TestStore(t, func(t *testing.T) outboxtest.Harness {
		store, db, sqlDB := newStore(t)
		// A second DB on the same *sql.DB has its own Manager, so its
		// transactions are foreign to store.
		other, err := jimumysql.New(sqlDB)
		if err != nil {
			t.Fatal(err)
		}
		return outboxtest.Harness{Store: store, Transactor: db.Manager(), Foreign: other.Manager()}
	})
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

// TestIntegrationRelaysShareRecords runs two Outboxes, as two processes,
// over one table: every committed order runs once, and a rolled back one
// never runs.
func TestIntegrationRelaysShareRecords(t *testing.T) {
	store, db, sqlDB := newStore(t)
	if _, err := sqlDB.Exec("CREATE TABLE IF NOT EXISTS orders (id VARCHAR(36) PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.Exec("DELETE FROM orders"); err != nil {
		t.Fatal(err)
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
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- ob.Run(ctx) }()
		t.Cleanup(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Run() error = %v", err)
			}
		})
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
			if _, err := session.ExecContext(ctx, "INSERT INTO orders (id) VALUES (?)", id); err != nil {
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

	deadline := time.Now().Add(10 * time.Second)
	for {
		counts, err := store.Counts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(counts) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("records still open: %+v", counts)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n, runs := handler.count(); n != orders || runs != orders {
		t.Fatalf("handled %d orders in %d runs, want %d orders run once each", n, runs, orders)
	}
}

func TestIntegrationInsertNeedsTransaction(t *testing.T) {
	store, _, _ := newStore(t)
	err := store.Insert(context.Background(), []outbox.Record{{ID: "r-1", Handler: "a"}})
	if err == nil {
		t.Fatal("Insert outside a transaction succeeded")
	}
}

func TestNewRejectsInvalidTable(t *testing.T) {
	_, db, _ := newStore(t)
	if _, err := outboxmysql.New(db, outboxmysql.WithTable("outbox; DROP TABLE x")); !errors.Is(err, outboxmysql.ErrInvalidTable) {
		t.Fatalf("New() error = %v, want ErrInvalidTable", err)
	}
	if _, err := outboxmysql.New(nil); !errors.Is(err, outboxmysql.ErrNilDB) {
		t.Fatalf("New(nil) error = %v, want ErrNilDB", err)
	}
}

// projectOnce writes each order into the projection table and calls
// MarkDone in one transaction of db, on the ctx Handle received; the first
// transaction of every order rolls back at commit time.
type projectOnce struct {
	db       *jimumysql.DB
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
		if _, err := session.ExecContext(ctx, "INSERT INTO projection (order_id) VALUES (?)", id); err != nil {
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
	store, db, sqlDB := newStore(t)
	for _, q := range []string{
		"DROP TABLE IF EXISTS projection",
		"CREATE TABLE projection (order_id VARCHAR(36) NOT NULL)", // no key: a duplicate write would show
	} {
		if _, err := sqlDB.Exec(q); err != nil {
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
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ob.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run() error = %v", err)
		}
	})

	// Two events in one record: the second's progress commits with its row.
	err = db.Manager().Within(context.Background(), func(ctx context.Context) error {
		return ob.DispatchAll(ctx, []event.Event{OrderPaid{OrderID: "o-1"}, OrderPaid{OrderID: "o-2"}})
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		counts, err := store.Counts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(counts) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("records still open: %+v", counts)
		}
		time.Sleep(20 * time.Millisecond)
	}
	type projected struct {
		OrderID string
		N       int
	}
	result, err := sqlDB.Query("SELECT order_id, COUNT(*) AS n FROM projection GROUP BY order_id ORDER BY order_id")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = result.Close() }()
	var rows []projected
	for result.Next() {
		var r projected
		if err := result.Scan(&r.OrderID, &r.N); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, r)
	}
	if err := result.Err(); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].N != 1 || rows[1].N != 1 {
		t.Fatalf("projection rows %+v, want o-1 and o-2 once each", rows)
	}
	handler.mu.Lock()
	defer handler.mu.Unlock()
	if handler.attempts["o-1"] != 2 || handler.attempts["o-2"] != 2 {
		t.Fatalf("attempts %v, want two per order: one rolled back, one committed", handler.attempts)
	}
}

func TestIntegrationBinaryCollationAndLargeErrorTruncation(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)

	err := db.Manager().Within(t.Context(), func(txCtx context.Context) error {
		return store.Insert(txCtx, []outbox.Record{
			{
				ID: "rec-upper", Handler: "OrderProjector",
				Events: []outbox.EncodedEvent{{Kind: "order.paid", Payload: []byte(`{}`)}},
				Status: outbox.StatusPending, CreatedAt: now, UpdatedAt: now, NextAttemptAt: now,
			},
			{
				ID: "rec-lower", Handler: "orderprojector",
				Events: []outbox.EncodedEvent{{Kind: "order.paid", Payload: []byte(`{}`)}},
				Status: outbox.StatusPending, CreatedAt: now, UpdatedAt: now, NextAttemptAt: now,
			},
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

	// Calling Advance twice back-to-back with same progress must never falsely return ErrLeaseLost.
	lease := outbox.Lease{RecordID: claimed[0].ID, Owner: "relay-A", Attempt: claimed[0].Attempts}
	if err := store.Advance(t.Context(), lease, 1); err != nil {
		t.Fatalf("first Advance: %v", err)
	}
	if err := store.Advance(t.Context(), lease, 1); err != nil {
		t.Fatalf("second same-progress Advance: %v", err)
	}

	// Oversized cause (> 64 KiB) must succeed without MySQL 1406.
	hugeCause := strings.Repeat("错", 30000) // 90,000 bytes UTF-8
	if err := store.Fail(t.Context(), lease, hugeCause); err != nil {
		t.Fatalf("Fail with huge cause: %v", err)
	}
	failed, err := store.Failed(t.Context(), 10)
	if err != nil || len(failed) != 1 {
		t.Fatalf("Failed = (%d, %v), want 1 record", len(failed), err)
	}
	if len(failed[0].LastError) > 65535 {
		t.Fatalf("LastError length = %d, want <= 65535", len(failed[0].LastError))
	}
}

// TestIntegrationKeysAreExactAndBounded covers record IDs, handlers, and
// lease owners at and past the character lengths of their columns: MySQL
// cuts excess trailing spaces even in strict mode, which would store one
// value as another.
func TestIntegrationKeysAreExactAndBounded(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now()
	id, handler := strings.Repeat("i", 64), strings.Repeat("h", 191)
	record := func(id, handler string) outbox.Record {
		return outbox.Record{
			ID: id, Handler: handler, Status: outbox.StatusPending,
			Events:    []outbox.EncodedEvent{{Kind: "order.paid", Payload: []byte("{}")}},
			CreatedAt: now, UpdatedAt: now, NextAttemptAt: now,
		}
	}
	insert := func(r outbox.Record) error {
		return db.Manager().Within(t.Context(), func(ctx context.Context) error {
			return store.Insert(ctx, []outbox.Record{r})
		})
	}
	if err := insert(record(id, handler)); err != nil {
		t.Fatalf("Insert(ID of 64 and handler of 191 characters) = %v, want nil", err)
	}
	for name, r := range map[string]outbox.Record{
		"ID with a space":      record(strings.Repeat("j", 64)+" ", "a"),
		"ID of 65 characters":  record(strings.Repeat("j", 65), "a"),
		"handler with a space": record("r-2", handler+" "),
		"ID not valid UTF-8":   record("r-\xff", "a"),
		"lease owner with a space": func() outbox.Record {
			r := record("r-3", "a")
			r.LeaseOwner = handler + " "
			return r
		}(),
	} {
		if err := insert(r); !errors.Is(err, outboxmysql.ErrInvalidKey) {
			t.Fatalf("Insert(%s) = %v, want ErrInvalidKey", name, err)
		}
	}
	claim := func(owner string) ([]outbox.Record, error) {
		return store.Claim(t.Context(), outbox.ClaimRequest{
			Owner: owner, Handlers: []string{handler}, Now: now.Add(time.Second),
			LeaseUntil: now.Add(time.Minute), Limit: 10,
		})
	}
	if got, err := claim(handler + " "); !errors.Is(err, outboxmysql.ErrInvalidKey) {
		t.Fatalf("Claim(owner with a space) = (%d records, %v), want ErrInvalidKey", len(got), err)
	}
	got, err := claim(handler)
	if err != nil || len(got) != 1 || got[0].ID != id || got[0].LeaseOwner != handler {
		t.Fatalf("Claim(owner of 191 characters) = (%v, %v), want the record leased to that owner", got, err)
	}
	if err := store.Complete(t.Context(), outbox.LeaseOf(got[0])); err != nil {
		t.Fatalf("Complete(lease of owner of 191 characters) = %v", err)
	}
}
