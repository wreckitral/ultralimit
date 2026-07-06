package ultralimit

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// DistLocker prevent the race condition problem
type DistLocker interface {
	Lock(ctx context.Context) error
	Unlock(ctx context.Context) error
}

// LockNoop is a no op implementation of DistLocker
// it used for in-memory backend where its already thread-safe
type LockNoop struct{}

func NewLockNoop() *LockNoop {
	return &LockNoop{}
}

func (n LockNoop) Lock(ctx context.Context) error {
	return ctx.Err()
}

func (n LockNoop) Unlock(_ context.Context) error {
	return nil
}

// refering to this https://etcd.io/docs/v3.6/dev-guide/api_concurrency_reference_v3/
type LockEtcd struct {
	client  *clientv3.Client
	prefix  string
	logger  Logger
	mu      *concurrency.Mutex
	session *concurrency.Session
}

func NewLockEtcd(client *clientv3.Client, prefix string, logger Logger) *LockEtcd {
	return &LockEtcd{client: client, prefix: prefix, logger: logger}
}
