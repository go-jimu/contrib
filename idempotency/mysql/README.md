# MySQL Idempotency

MySQL adapter for `github.com/go-jimu/components/idempotency`, built on
`database/sql` through `github.com/go-jimu/contrib/transaction/mysql`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/idempotency/mysql` prints.

## Install

```sh
go get github.com/go-jimu/contrib/idempotency/mysql@latest
```

## Integration Tests

The integration tests run `idempotencytest.TestStore` and end-to-end `Guard`
tests against MySQL 8.4 through testcontainers and require Docker:

```sh
cd idempotency/mysql
go test -tags=integration ./...
```
