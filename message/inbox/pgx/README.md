# pgx Inbox

PostgreSQL adapter for `github.com/go-jimu/components/message/inbox`, built on
`github.com/go-jimu/contrib/transaction/pgx`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/message/inbox/pgx` prints: runtime composition,
the table, and how `Record` deduplicates without aborting the transaction.

## Install

```sh
go get github.com/go-jimu/contrib/message/inbox/pgx@latest
```

## Integration Tests

The integration tests run `inboxtest.TestStore`, under both the default and
the simple query protocol, and end-to-end `Inbox` tests against PostgreSQL 18
through testcontainers, and require Docker:

```sh
cd message/inbox/pgx
go test -tags=integration ./...
```
