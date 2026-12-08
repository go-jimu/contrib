# pgx Idempotency

PostgreSQL adapter for `github.com/go-jimu/components/idempotency`, built on
`github.com/go-jimu/contrib/transaction/pgx`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/idempotency/pgx` prints: runtime composition,
transactions, how `Acquire` takes and takes over leases, and the table.

## Install

```sh
go get github.com/go-jimu/contrib/idempotency/pgx@latest
```

## Integration Tests

The integration tests run `idempotencytest.TestStore`, under both the default
and the simple query protocol, and end-to-end `Guard` tests against
PostgreSQL 18 through testcontainers, and require Docker:

```sh
cd idempotency/pgx
go test -tags=integration ./...
```
