# pgx Outbox

PostgreSQL adapter for `github.com/go-jimu/components/event/outbox`, built on
`github.com/go-jimu/contrib/transaction/pgx`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/event/outbox/pgx` prints: runtime composition, the
table and its partial indexes, and which methods join the caller's
transaction.

## Install

```sh
go get github.com/go-jimu/contrib/event/outbox/pgx@latest
```

## Integration Tests

The integration tests run `outboxtest.TestStore`, under both the default and
the simple query protocol, and end-to-end relay tests against PostgreSQL 18
through testcontainers, and require Docker:

```sh
cd event/outbox/pgx
go test -tags=integration ./...
```
