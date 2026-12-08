//go:build integration

package xorm_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-jimu/components/idempotency"
	"github.com/go-jimu/components/idempotency/idempotencytest"
	idemxorm "github.com/go-jimu/contrib/idempotency/xorm"
	jimuxorm "github.com/go-jimu/contrib/transaction/xorm"
	_ "github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	xormio "xorm.io/xorm"
)

const integrationMySQLImage = "mysql:8.4"

var integrationDSN string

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

func newStore(t *testing.T) (*idemxorm.Store, *jimuxorm.DB, *xormio.Engine) {
	t.Helper()
	engine, err := xormio.NewEngine("mysql", integrationDSN)
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	if err := pingUntilReady(engine); err != nil {
		t.Fatalf("ping mysql: %v", err)
	}
	db, err := jimuxorm.New(engine)
	if err != nil {
		t.Fatal(err)
	}
	store, err := idemxorm.New(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Exec("DROP TABLE IF EXISTS " + idemxorm.DefaultTable); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateTable(context.Background()); err != nil {
		t.Fatalf("CreateTable() error = %v", err)
	}
	return store, db, engine
}

func pingUntilReady(engine *xormio.Engine) error {
	deadline := time.Now().Add(time.Minute)
	for {
		err := engine.Ping()
		if err == nil {
			if _, err = engine.Exec("SELECT 1"); err == nil {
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
	idempotencytest.TestStore(t, func(t *testing.T) idempotencytest.Harness {
		store, db, engine := newStore(t)
		other, err := jimuxorm.New(engine)
		if err != nil {
			t.Fatal(err)
		}
		return idempotencytest.Harness{Store: store, Transactor: db.Manager(), Foreign: other.Manager()}
	})
}

func TestIntegrationGuardDoWithinCommitsAndReplaysInMySQL(t *testing.T) {
	store, db, engine := newStore(t)
	for _, q := range []string{
		"DROP TABLE IF EXISTS orders",
		"CREATE TABLE orders (id VARCHAR(64) NOT NULL)",
	} {
		if _, err := engine.Exec(q); err != nil {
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

	// 1. Failing attempt rolls back both business row and releases the lease.
	_, _, err = idempotency.DoWithin(t.Context(), guard, req, func(txCtx context.Context) (createOrderResp, error) {
		session, err := db.Session(txCtx)
		if err != nil {
			return createOrderResp{}, err
		}
		if _, err := session.Exec("INSERT INTO orders (id) VALUES (?)", "ord-1"); err != nil {
			return createOrderResp{}, err
		}
		return createOrderResp{}, errors.New("inventory check failed")
	})
	if err == nil {
		t.Fatal("first DoWithin succeeded, want error")
	}

	// 2. Retry succeeds and commits business row + completed snapshot atomically.
	calls := 0
	res1, replayed1, err := idempotency.DoWithin(t.Context(), guard, req, func(txCtx context.Context) (createOrderResp, error) {
		calls++
		session, err := db.Session(txCtx)
		if err != nil {
			return createOrderResp{}, err
		}
		if _, err := session.Exec("INSERT INTO orders (id) VALUES (?)", "ord-1"); err != nil {
			return createOrderResp{}, err
		}
		return createOrderResp{OrderID: "ord-1"}, nil
	})
	if err != nil || replayed1 || res1.OrderID != "ord-1" {
		t.Fatalf("second DoWithin = (%+v, %v, %v), want (ord-1, false, nil)", res1, replayed1, err)
	}

	// 3. Duplicate retry replays cached response without re-running fn.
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
	if _, err := engine.SQL("SELECT COUNT(*) FROM orders WHERE id = ?", "ord-1").Get(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("order rows = %d, want 1", count)
	}
}

func TestIntegrationAcquireReleasePurgeIgnoreCallerTransaction(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)
	req := idempotency.AcquireRequest{
		Scope:       "scope.detached",
		Key:         "key-1",
		Fingerprint: "fp-1",
		Owner:       "owner-1",
		Now:         now,
		LeaseUntil:  now.Add(time.Minute),
		ExpiresAt:   now.Add(time.Hour),
	}

	// Acquire, Release, and Purge must succeed even when called with a ctx
	// carrying an active transaction of db (running outside that transaction).
	err := db.Manager().Within(t.Context(), func(txCtx context.Context) error {
		res, err := store.Acquire(txCtx, req)
		if err != nil || res.Outcome != idempotency.AcquireNew {
			return fmt.Errorf("Acquire inside caller tx = (%+v, %v)", res, err)
		}
		if err := store.Release(txCtx, res.Lease); err != nil {
			return fmt.Errorf("Release inside caller tx = %v", err)
		}
		if _, err := store.Purge(txCtx, now.Add(2*time.Hour)); err != nil {
			return fmt.Errorf("Purge inside caller tx = %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Within = %v, want nil", err)
	}
}

func TestIntegrationCaseSensitivityAndStrictOverflow(t *testing.T) {
	store, _, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)

	// Case-differing keys and owners must not collide.
	resUpper, err := store.Acquire(t.Context(), idempotency.AcquireRequest{
		Scope: "ScopeA", Key: "KeyAbC", Fingerprint: "fp-1", Owner: "Pod-A",
		Now: now, LeaseUntil: now.Add(time.Minute), ExpiresAt: now.Add(time.Hour),
	})
	if err != nil || resUpper.Outcome != idempotency.AcquireNew {
		t.Fatalf("Acquire KeyAbC = (%+v, %v), want AcquireNew", resUpper, err)
	}
	resLower, err := store.Acquire(t.Context(), idempotency.AcquireRequest{
		Scope: "ScopeA", Key: "keyabc", Fingerprint: "fp-2", Owner: "pod-a",
		Now: now, LeaseUntil: now.Add(time.Minute), ExpiresAt: now.Add(time.Hour),
	})
	if err != nil || resLower.Outcome != idempotency.AcquireNew {
		t.Fatalf("Acquire keyabc = (%+v, %v), want AcquireNew (no case collision)", resLower, err)
	}

	// Wrong-case owner must not satisfy Complete lease fencing.
	wrongOwner := resUpper.Lease
	wrongOwner.Owner = "pod-a"
	if err := store.Complete(t.Context(), wrongOwner, []byte("bad"), now.Add(time.Hour)); !errors.Is(err, idempotency.ErrLeaseLost) {
		t.Fatalf("Complete with wrong-case owner = %v, want ErrLeaseLost", err)
	}

	// Overlong key must fail directly with storage error (no silent truncation).
	_, err = store.Acquire(t.Context(), idempotency.AcquireRequest{
		Scope: "ScopeA", Key: strings.Repeat("k", 200), Fingerprint: "fp-3", Owner: "Pod-A",
		Now: now, LeaseUntil: now.Add(time.Minute), ExpiresAt: now.Add(time.Hour),
	})
	if err == nil {
		t.Fatal("overlong key succeeded, want MySQL strict-mode error")
	}
}
