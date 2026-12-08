# xorm Idempotency

MySQL `xorm` adapter for `github.com/go-jimu/components/idempotency`, built on
`github.com/go-jimu/contrib/transaction/xorm`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/idempotency/xorm` prints.

## Install

```sh
go get github.com/go-jimu/contrib/idempotency/xorm@latest
```

## Integration Tests

The integration tests run `idempotencytest.TestStore` and end-to-end `Guard`
tests against MySQL 8.4 through testcontainers and require Docker:

```sh
cd idempotency/xorm
go test -tags=integration ./...
```
