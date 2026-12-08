# MySQL Message Inbox

MySQL adapter for `github.com/go-jimu/components/message/inbox`, built on
`database/sql` and `github.com/go-jimu/contrib/transaction/mysql`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/message/inbox/mysql` prints.

## Install

```sh
go get github.com/go-jimu/contrib/message/inbox/mysql@latest
```

## Integration Tests

The integration tests run `inboxtest.TestStore` and end-to-end middleware tests
against MySQL 8.4 through testcontainers and require Docker:

```sh
cd message/inbox/mysql
go test -tags=integration ./...
```
