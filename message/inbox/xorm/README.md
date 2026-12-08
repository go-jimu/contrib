# xorm Message Inbox

MySQL `xorm` adapter for `github.com/go-jimu/components/message/inbox`, built on
`github.com/go-jimu/contrib/transaction/xorm`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/message/inbox/xorm` prints.

## Install

```sh
go get github.com/go-jimu/contrib/message/inbox/xorm@latest
```

## Integration Tests

The integration tests run `inboxtest.TestStore` and end-to-end middleware tests
against MySQL 8.4 through testcontainers and require Docker:

```sh
cd message/inbox/xorm
go test -tags=integration ./...
```
