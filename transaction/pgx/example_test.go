package pgx_test

import (
	"context"

	"github.com/go-jimu/components/transaction"
	jimupgx "github.com/go-jimu/contrib/transaction/pgx"
	"github.com/jackc/pgx/v5/pgxpool"
)

// accountRepository resolves its Executor per statement, so it joins the
// transaction of the ctx it receives.
type accountRepository struct {
	db *jimupgx.DB
}

func (r accountRepository) SetBalance(ctx context.Context, id string, balance int64) error {
	session, err := r.db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = $2", balance, id)
	return err
}

// transfer is a use case: it sees only transaction.Transactor.
func transfer(ctx context.Context, transactor transaction.Transactor, accounts accountRepository) error {
	return transactor.Within(ctx, func(ctx context.Context) error {
		if err := accounts.SetBalance(ctx, "alice", 90); err != nil {
			return err
		}
		return accounts.SetBalance(ctx, "bob", 110)
	})
}

func Example() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, "postgres://user:password@127.0.0.1:5432/app")
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	db, err := jimupgx.New(pool)
	if err != nil {
		panic(err)
	}
	accounts := accountRepository{db: db}

	_ = transfer(ctx, db.Manager(), accounts)
}
