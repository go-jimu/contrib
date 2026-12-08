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
	"unicode/utf8"

	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/message/inbox"
	"github.com/go-jimu/components/message/inbox/inboxtest"
	inboxxorm "github.com/go-jimu/contrib/message/inbox/xorm"
	jimuxorm "github.com/go-jimu/contrib/transaction/xorm"
	_ "github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/types/known/wrapperspb"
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

func newStore(t *testing.T) (*inboxxorm.Store, *jimuxorm.DB, *xormio.Engine) {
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
	store, err := inboxxorm.New(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Exec("DROP TABLE IF EXISTS " + inboxxorm.DefaultTable); err != nil {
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
	inboxtest.TestStore(t, func(t *testing.T) inboxtest.Harness {
		store, db, engine := newStore(t)
		other, err := jimuxorm.New(engine)
		if err != nil {
			t.Fatal(err)
		}
		return inboxtest.Harness{Store: store, Transactor: db.Manager(), Foreign: other.Manager()}
	})
}

func TestIntegrationInboxMiddlewareDeduplicatesInMySQL(t *testing.T) {
	store, db, engine := newStore(t)
	for _, q := range []string{
		"DROP TABLE IF EXISTS deliveries",
		"CREATE TABLE deliveries (msg_id VARCHAR(64) NOT NULL)",
	} {
		if _, err := engine.Exec(q); err != nil {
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
			if _, err := session.Exec("INSERT INTO deliveries (msg_id) VALUES (?)", msg.ID()); err != nil {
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
	if _, err := engine.SQL("SELECT COUNT(*) FROM deliveries WHERE msg_id = ?", "msg-1").Get(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("delivery rows = %d, want 1", count)
	}
}

func TestIntegrationCaseSensitivityAndStrictOverflow(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)

	// Case-differing message IDs and consumers must not collide.
	err := db.Manager().Within(t.Context(), func(txCtx context.Context) error {
		if err := store.Record(txCtx, "ConsumerA", "AbC123", now); err != nil {
			return fmt.Errorf("Record AbC123: %w", err)
		}
		if err := store.Record(txCtx, "ConsumerA", "abc123", now); err != nil {
			return fmt.Errorf("Record abc123 collided with AbC123: %w", err)
		}
		if err := store.Record(txCtx, "consumera", "AbC123", now); err != nil {
			return fmt.Errorf("Record consumera collided with ConsumerA: %w", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("case sensitivity check failed: %v", err)
	}

	// Overlong message_id must return a storage error, never silently truncate or wrap ErrDuplicate.
	overlong := strings.Repeat("x", 200)
	err = db.Manager().Within(t.Context(), func(txCtx context.Context) error {
		return store.Record(txCtx, "ConsumerA", overlong, now)
	})
	if err == nil {
		t.Fatal("overlong message_id succeeded, want MySQL strict-mode error")
	}
	if errors.Is(err, inbox.ErrDuplicate) {
		t.Fatalf("overlong message_id returned ErrDuplicate: %v", err)
	}
}

// TestIntegrationKeysAreExactAndBounded covers keys at and past the 191
// characters of their columns: MySQL cuts excess trailing spaces even in
// strict mode, which would store a different message ID as one already
// processed.
func TestIntegrationKeysAreExactAndBounded(t *testing.T) {
	store, db, _ := newStore(t)
	now := time.Now().Truncate(time.Millisecond)
	record := func(consumer, messageID string) error {
		return db.Manager().Within(t.Context(), func(ctx context.Context) error {
			return store.Record(ctx, consumer, messageID, now)
		})
	}
	full := strings.Repeat("k", 191)
	accented := strings.Repeat("é", 191) // 191 characters in 382 bytes
	for _, key := range []string{full, accented} {
		if err := record("consumer-a", key); err != nil {
			t.Fatalf("Record(message ID of 191 characters) = %v, want nil", err)
		}
		if err := record(key, "msg-1"); err != nil {
			t.Fatalf("Record(consumer of 191 characters) = %v, want nil", err)
		}
	}
	for _, key := range []string{full + " ", full + "k", accented + " ", "m\xff1"} {
		if err := record("consumer-a", key); !errors.Is(err, inboxxorm.ErrInvalidKey) {
			t.Fatalf("Record(message ID of %d characters) = %v, want ErrInvalidKey", utf8.RuneCountInString(key), err)
		}
		if err := record(key, "msg-1"); !errors.Is(err, inboxxorm.ErrInvalidKey) {
			t.Fatalf("Record(consumer of %d characters) = %v, want ErrInvalidKey", utf8.RuneCountInString(key), err)
		}
	}
}
