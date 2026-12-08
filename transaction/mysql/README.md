# MySQL Transaction

MySQL adapter for `github.com/go-jimu/components/transaction`, built on
`database/sql` and `github.com/go-sql-driver/mysql`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/transaction/mysql` prints: runtime composition, how
repositories resolve their `Executor`, conflict classification, commit
errors, isolation, and context binding. The transaction rules, errors, and
hooks are those of `go doc -all github.com/go-jimu/components/transaction`.
`example_test.go` compiles a use case running two repository writes in one
transaction.

`Executor` matches the `DBTX` interface sqlc generates for `database/sql`, so
sqlc queries run inside the use case's transaction with
`queries.New(session)`.

## Install

```sh
go get github.com/go-jimu/contrib/transaction/mysql@latest
```

## Integration Tests

The integration tests run MySQL 8.4 through testcontainers and require
Docker:

```sh
cd transaction/mysql
go test -tags=integration ./...
```
