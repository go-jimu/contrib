# pgx Transaction

PostgreSQL adapter for `github.com/go-jimu/components/transaction`, built on
`github.com/jackc/pgx/v5`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/transaction/pgx` prints: runtime composition, how
repositories resolve their `Executor`, failed statements, conflict
classification, isolation, and context binding. The transaction rules,
errors, and hooks are those of `go doc -all
github.com/go-jimu/components/transaction`. `example_test.go` compiles a use
case running two repository writes in one transaction.

`Executor` matches the `DBTX` interface sqlc generates for pgx/v5, so sqlc
queries run inside the use case's transaction with `queries.New(session)`.

## Install

```sh
go get github.com/go-jimu/contrib/transaction/pgx@latest
```

## Integration Tests

The integration tests run PostgreSQL 18 through testcontainers and require
Docker:

```sh
cd transaction/pgx
go test -tags=integration ./...
```
