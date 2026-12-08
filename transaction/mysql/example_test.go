package mysql_test

import (
	"context"
	"database/sql"

	"github.com/go-jimu/components/transaction"
	jimumysql "github.com/go-jimu/contrib/transaction/mysql"
	_ "github.com/go-sql-driver/mysql" // registers the "mysql" database/sql driver
)

// dbtx is the interface sqlc generates for database/sql; an Executor must
// satisfy it so generated queries run in the use case's transaction.
type dbtx interface {
	ExecContext(context.Context, string, ...interface{}) (sql.Result, error)
	PrepareContext(context.Context, string) (*sql.Stmt, error)
	QueryContext(context.Context, string, ...interface{}) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...interface{}) *sql.Row
}

var _ dbtx = jimumysql.Executor(nil)

// accountRepository resolves its Executor per statement, so it joins the
// transaction of the ctx it receives.
type accountRepository struct {
	db *jimumysql.DB
}

func (r accountRepository) SetBalance(ctx context.Context, id string, balance int64) error {
	session, err := r.db.Session(ctx)
	if err != nil {
		return err
	}
	_, err = session.ExecContext(ctx, "UPDATE accounts SET balance = ? WHERE id = ?", balance, id)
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
	sqlDB, err := sql.Open("mysql", "user:password@tcp(127.0.0.1:3306)/app?parseTime=true")
	if err != nil {
		panic(err)
	}
	defer sqlDB.Close()
	db, err := jimumysql.New(sqlDB)
	if err != nil {
		panic(err)
	}
	accounts := accountRepository{db: db}

	_ = transfer(context.Background(), db.Manager(), accounts)
}
