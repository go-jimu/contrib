# Go Jimu Contrib

Provider adapters for [`github.com/go-jimu/components`](https://github.com/go-jimu/components).

This repository keeps optional integrations outside the core component
contracts. Each provider is an independent Go module under its capability path,
mirroring `components` 1:1 so applications can depend only on the adapters they
actually use.

## Packages

| Package | Component contract | Provider |
| --- | --- | --- |
| `config/apollo` | `components/config` | Apollo |
| `config/etcd` | `components/config` | etcd |
| `config/kubernetes` | `components/config` | Kubernetes ConfigMap |
| `config/nacos` | `components/config` | Nacos |
| `transaction/xorm` | `components/transaction` | xorm (MySQL conflicts) |
| `transaction/mysql` | `components/transaction` | database/sql (MySQL conflicts; sqlc-compatible executor) |
| `transaction/pgx` | `components/transaction` | pgx (PostgreSQL conflicts) |
| `event/outbox/xorm` | `components/event/outbox` | xorm (MySQL 8.0+ outbox records) |
| `event/outbox/mysql` | `components/event/outbox` | database/sql (MySQL 8.0+ outbox records) |
| `event/outbox/pgx` | `components/event/outbox` | pgx (PostgreSQL 12+ outbox records) |
| `message/kafka` | `components/message` | Kafka through franz-go |
| `message/inbox/xorm` | `components/message/inbox` | xorm (MySQL consumer deduplication) |
| `message/inbox/mysql` | `components/message/inbox` | database/sql (MySQL consumer deduplication) |
| `message/inbox/pgx` | `components/message/inbox` | pgx (PostgreSQL consumer deduplication) |
| `idempotency/xorm` | `components/idempotency` | xorm (MySQL lease-fenced snapshots) |
| `idempotency/mysql` | `components/idempotency` | database/sql (MySQL lease-fenced snapshots) |
| `idempotency/pgx` | `components/idempotency` | pgx (PostgreSQL lease-fenced snapshots) |
| `observe/otel` | `components/observe`, `components/logging` | OpenTelemetry (tracing, metrics, propagation, slog) |
| `task/asynq` | `components/task` | asynq |

## Install

Install the provider module you need:

```sh
go get github.com/go-jimu/contrib/task/asynq@latest
```

Use the package-specific import path for other providers:

```sh
go get github.com/go-jimu/contrib/config/etcd@latest
go get github.com/go-jimu/contrib/message/kafka@latest
go get github.com/go-jimu/contrib/message/inbox/xorm@latest
go get github.com/go-jimu/contrib/idempotency/xorm@latest
go get github.com/go-jimu/contrib/transaction/mysql@latest
go get github.com/go-jimu/contrib/transaction/pgx@latest
go get github.com/go-jimu/contrib/observe/otel@latest
```

Package directories have their own `go.mod` files and README documents with
provider-specific usage examples.

## Usage Boundary

Provider packages adapt concrete SDKs to stable `components` contracts. Keep
provider imports in infrastructure or runtime wiring. Business and application
code should depend on the provider-neutral component interfaces such as
`config.Source`, `transaction.Transactor`, `event.Dispatcher`,
`message.Publisher`, `message.Subscriber`, `task.Enqueuer`, `task.Handler`,
`observe.Propagator`, `observe.Observer`, and `lifecycle.Service` / `lifecycle.Runner`.

## Development

The repository uses a Go workspace:

```sh
go work sync
```

Run all default tests from the repository root:

```sh
make test
```

Verify every module's `go.mod` / `go.sum` builds cleanly without `go.work`:

```sh
make tidy-check
```

Run one provider module directly:

```sh
cd task/asynq
GOWORK=off go test ./...
```

Run benchmarks:

```sh
make benchmark
```

Kafka, xorm, MySQL, and pgx integration tests are build-tagged and require Docker:

```sh
cd message/kafka          # or any transaction, event/outbox, message/inbox, or idempotency module
go test -tags=integration ./...
```

## Release

CI runs on pull requests, `master` pushes, and semantic version tags. Root tags
such as `v1.0.0` trigger package-scoped tags for changed provider modules, for
example `task/asynq/v1.0.0`.
