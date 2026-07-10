# ultralimit

A distributed rate limiting library for Go.

Pluggable backends (in-memory, Redis), pluggable distributed locks
(noop, etcd), and a testable clock interface so your rate limiting
logic can be tested without sleeping.

## Install

go get github.com/wreckitral/ultralimit

## Quick start

```go
// In-memory (single instance)
bucket := ultralimit.NewTokenBucket(
    10,                          // capacity
    100*time.Millisecond,        // refill rate (1 token per 100ms)
    ultralimit.NewLockNoop(),
    ultralimit.NewTokenBucketInMemory(),
    ultralimit.NewSystemClock(),
    ultralimit.NewStdLogger(),
)

wait, err := bucket.Limit(ctx)
if errors.Is(err, ultralimit.ErrLimitExhausted) {
    // retry after wait duration
}
```

```go
// Redis-backed (multi-instance, distributed)
client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

bucket := ultralimit.NewTokenBucket(
    10,
    100*time.Millisecond,
    ultralimit.NewLockNoop(),
    ultralimit.NewTokenBucketRedis(client, "myapp:user123", time.Hour, true),
    ultralimit.NewSystemClock(),
    ultralimit.NewStdLogger(),
)
```

## Backends

**In-memory** — zero dependencies, not safe across multiple instances.
**Redis** — shared state across instances, atomic via Lua script,
optional race condition detection via version checking.

## Distributed locking

**LockNoop** — use with Redis backend (atomicity handled by Lua script).
**LockEtcd** — use when you need external distributed locking (etcd v3).

## Testing

The `Clock` interface lets you inject a fake clock in tests — no
`time.Sleep` in your test suite.

```go
clock := &fakeClock{now: time.Now()}
bucket := ultralimit.NewTokenBucket(10, 100*time.Millisecond, ..., clock, ...)

clock.Sleep(500 * time.Millisecond) // instant in tests, correct in logic
```

## Run tests

```bash
# unit tests only
go test ./...

# with Redis (requires localhost:6379)
go test ./... -tags integration
```
