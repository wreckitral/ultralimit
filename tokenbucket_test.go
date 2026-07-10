package ultralimit_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	l "github.com/wreckitral/ultralimit"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Now()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *fakeClock) Sleep(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

func newInMemoryBucket(capacity int64, refillRate time.Duration, clock l.Clock) *l.TokenBucket {
	return l.NewTokenBucket(
		capacity,
		refillRate,
		l.NewLockNoop(),
		l.NewTokenBucketInMemory(),
		clock,
		l.NewStdLogger(),
	)
}

func absInt(n int) int {
	if n < 0 {
		return -n
	}

	return n
}

func TestTokenBucket_UniformLoad(t *testing.T) {
	tests := []struct {
		name         string
		capacity     int64
		refillRate   time.Duration
		requestCount int64
		requestRate  time.Duration
		wantMisses   int
		delta        int
	}{
		{"capacity5_rate100ms_burst10_every25ms", 5, 100 * time.Millisecond, 10, 25 * time.Millisecond, 3, 1},
		{"capacity10_rate100ms_burst13_every25ms", 10, 100 * time.Millisecond, 13, 25 * time.Millisecond, 0, 1},
		{"capacity10_rate100ms_burst15_every33ms", 10, 100 * time.Millisecond, 15, 33 * time.Millisecond, 2, 1},
		{"capacity10_rate100ms_burst16_every33ms", 10, 100 * time.Millisecond, 16, 33 * time.Millisecond, 2, 1},
		{"capacity10_rate10ms_burst20_every10ms", 10, 10 * time.Millisecond, 20, 10 * time.Millisecond, 0, 1},
		{"capacity1_rate200ms_burst10_every100ms", 1, 200 * time.Millisecond, 10, 100 * time.Millisecond, 5, 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := newFakeClock()
			bucket := newInMemoryBucket(tt.capacity, tt.refillRate, clock)

			miss := 0

			for i := int64(0); i < tt.requestCount; i++ {
				if i > 0 {
					clock.Sleep(tt.requestRate)
				}

				_, err := bucket.Limit(context.Background())
				if err != nil {
					if !errors.Is(err, l.ErrLimitExhausted) {
						t.Fatalf("request %d: unexpected error: %v", i, err)
					}

					miss++
				}
			}

			if absInt(miss-tt.wantMisses) > tt.delta {
				t.Errorf("got %d misses, want %d (±%d)", miss, tt.wantMisses, tt.delta)
			}
		})
	}
}

type bucketStep struct {
	action     string
	sleep      time.Duration
	takeAmount int64
	wantTaken  int64
	wantWait   time.Duration
	wantErr    error
}

func TestTokenBucket_Sequential(t *testing.T) {
	tests := []struct {
		name       string
		capacity   int64
		refillRate time.Duration
		steps      []bucketStep
	}{
		{
			name:       "overflow_then_recovers_after_refill",
			capacity:   2,
			refillRate: 100 * time.Millisecond,
			steps: []bucketStep{
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 100 * time.Millisecond, wantErr: l.ErrLimitExhausted},
				{action: "limit", sleep: 100 * time.Millisecond, wantWait: 0, wantErr: nil},
			},
		},
		{
			name:       "reset_clears_exhausted_state",
			capacity:   2,
			refillRate: 100 * time.Millisecond,
			steps: []bucketStep{
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 100 * time.Millisecond, wantErr: l.ErrLimitExhausted},
				{action: "reset"},
				{action: "limit", wantWait: 0, wantErr: nil},
			},
		},
		{
			name:       "takeMax_drains_then_refills",
			capacity:   3,
			refillRate: 100 * time.Millisecond,
			steps: []bucketStep{
				{action: "takeMax", takeAmount: 2, wantTaken: 2},
				{action: "takeMax", takeAmount: 2, wantTaken: 1},
				{action: "takeMax", takeAmount: 2, wantTaken: 0},
				{action: "takeMax", sleep: 100 * time.Millisecond, takeAmount: 2, wantTaken: 1},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := newFakeClock()
			bucket := newInMemoryBucket(tt.capacity, tt.refillRate, clock)

			for i, step := range tt.steps {
				if step.sleep > 0 {
					clock.Sleep(step.sleep)
				}

				switch step.action {
				case "limit":
					wait, err := bucket.Limit(context.Background())
					if !errors.Is(err, step.wantErr) {
						t.Fatalf("step %d (limit): got err %v, want %v", i, err, step.wantErr)
					}

					if wait != step.wantWait {
						t.Fatalf("step %d (limit): got wait %v, want %v", i, wait, step.wantWait)
					}

				case "takeMax":
					taken, err := bucket.TakeMax(context.Background(), step.takeAmount)
					if err != nil {
						t.Fatalf("step %d (takeMax): unexpected error: %v", i, err)
					}

					if taken != step.wantTaken {
						t.Fatalf("step %d (takeMax): got taken %d, want %d", i, taken, step.wantTaken)
					}

				case "reset":
					if err := bucket.Reset(context.Background()); err != nil {
						t.Fatalf("step %d (reset): unexpected error: %v", i, err)
					}

				default:
					t.Fatalf("step %d: unknown action %q", i, step.action)
				}
			}
		})
	}
}

func TestTokenBucket_RefillPrecision(t *testing.T) {
	tests := []struct {
		name           string
		capacity       int64
		refillRate     time.Duration
		sleepDurations []time.Duration
		wantAvailable  []int64
	}{
		{
			name:           "capacity4_rate100ms",
			capacity:       4,
			refillRate:     100 * time.Millisecond,
			sleepDurations: []time.Duration{150 * time.Millisecond, 90 * time.Millisecond, 50 * time.Millisecond, 70 * time.Millisecond},
			wantAvailable:  []int64{3, 2, 2, 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := newFakeClock()
			backend := l.NewTokenBucketInMemory()
			bucket := l.NewTokenBucket(tt.capacity, tt.refillRate, l.NewLockNoop(), backend, clock, l.NewStdLogger())

			if _, err := bucket.Limit(context.Background()); err != nil {
				t.Fatalf("initial Limit failed: %v", err)
			}

			for i, sleep := range tt.sleepDurations {
				clock.Sleep(sleep)

				if _, err := bucket.Limit(context.Background()); err != nil {
					t.Fatalf("step %d: Limit failed: %v", i, err)
				}

				state, err := backend.State(context.Background())
				if err != nil {
					t.Fatalf("step %d: State failed: %v", i, err)
				}

				if state.Available != tt.wantAvailable[i] {
					t.Errorf("step %d: got available %d, want %d", i, state.Available, tt.wantAvailable[i])
				}
			}
		})
	}
}

// TokenBucketRedis backend tests below.
//
// These run against a real Redis instance on localhost:6379 and skip (rather
// than fail) if none is reachable, so `go test ./...` still passes in
// environments without Redis.

// newTestRedisClient connects to a local Redis instance, skipping the test
// if one isn't reachable.
func newTestRedisClient(t *testing.T) *redis.Client {
	t.Helper()

	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not reachable on localhost:6379: %v", err)
	}

	t.Cleanup(func() {
		_ = client.Close()
	})

	return client
}

// redisStateKey mirrors the key format TokenBucketRedis writes internally
// ({prefix}state), used here only so tests can clean up after themselves.
func redisStateKey(prefix string) string {
	return fmt.Sprintf("{%s}state", prefix)
}

// uniquePrefix keeps each (sub)test's keys isolated on a shared Redis
// instance.
func uniquePrefix(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("ultralimit-test:%s:%d", t.Name(), time.Now().UnixNano())
}

func newRedisBackend(t *testing.T, client *redis.Client, ttl time.Duration, raceCheck bool) (*l.TokenBucketRedis, string) {
	t.Helper()

	prefix := uniquePrefix(t)
	backend := l.NewTokenBucketRedis(client, prefix, ttl, raceCheck)

	t.Cleanup(func() {
		_ = client.Del(context.Background(), redisStateKey(prefix)).Err()
	})

	return backend, prefix
}

func newRedisBucket(t *testing.T, client *redis.Client, capacity int64, refillRate, ttl time.Duration, raceCheck bool, clock l.Clock) *l.TokenBucket {
	t.Helper()

	backend, _ := newRedisBackend(t, client, ttl, raceCheck)

	return l.NewTokenBucket(
		capacity,
		refillRate,
		l.NewLockNoop(),
		backend,
		clock,
		l.NewStdLogger(),
	)
}

func TestTokenBucketRedis_UniformLoad(t *testing.T) {
	client := newTestRedisClient(t)

	tests := []struct {
		name         string
		capacity     int64
		refillRate   time.Duration
		requestCount int64
		requestRate  time.Duration
		wantMisses   int
		delta        int
	}{
		{"capacity5_rate100ms_burst10_every25ms", 5, 100 * time.Millisecond, 10, 25 * time.Millisecond, 3, 1},
		{"capacity10_rate100ms_burst13_every25ms", 10, 100 * time.Millisecond, 13, 25 * time.Millisecond, 0, 1},
		{"capacity10_rate100ms_burst15_every33ms", 10, 100 * time.Millisecond, 15, 33 * time.Millisecond, 2, 1},
		{"capacity1_rate200ms_burst10_every100ms", 1, 200 * time.Millisecond, 10, 100 * time.Millisecond, 5, 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := newFakeClock()
			bucket := newRedisBucket(t, client, tt.capacity, tt.refillRate, time.Minute, false, clock)

			miss := 0

			for i := int64(0); i < tt.requestCount; i++ {
				if i > 0 {
					clock.Sleep(tt.requestRate)
				}

				_, err := bucket.Limit(context.Background())
				if err != nil {
					if !errors.Is(err, l.ErrLimitExhausted) {
						t.Fatalf("request %d: unexpected error: %v", i, err)
					}

					miss++
				}
			}

			if absInt(miss-tt.wantMisses) > tt.delta {
				t.Errorf("got %d misses, want %d (±%d)", miss, tt.wantMisses, tt.delta)
			}
		})
	}
}

func TestTokenBucketRedis_Sequential(t *testing.T) {
	client := newTestRedisClient(t)

	tests := []struct {
		name       string
		capacity   int64
		refillRate time.Duration
		steps      []bucketStep
	}{
		{
			name:       "overflow_then_recovers_after_refill",
			capacity:   2,
			refillRate: 100 * time.Millisecond,
			steps: []bucketStep{
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 100 * time.Millisecond, wantErr: l.ErrLimitExhausted},
				{action: "limit", sleep: 100 * time.Millisecond, wantWait: 0, wantErr: nil},
			},
		},
		{
			name:       "reset_clears_exhausted_state",
			capacity:   2,
			refillRate: 100 * time.Millisecond,
			steps: []bucketStep{
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 0, wantErr: nil},
				{action: "limit", wantWait: 100 * time.Millisecond, wantErr: l.ErrLimitExhausted},
				{action: "reset"},
				{action: "limit", wantWait: 0, wantErr: nil},
			},
		},
		{
			name:       "takeMax_drains_then_refills",
			capacity:   3,
			refillRate: 100 * time.Millisecond,
			steps: []bucketStep{
				{action: "takeMax", takeAmount: 2, wantTaken: 2},
				{action: "takeMax", takeAmount: 2, wantTaken: 1},
				{action: "takeMax", takeAmount: 2, wantTaken: 0},
				{action: "takeMax", sleep: 100 * time.Millisecond, takeAmount: 2, wantTaken: 1},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := newFakeClock()
			bucket := newRedisBucket(t, client, tt.capacity, tt.refillRate, time.Minute, false, clock)

			for i, step := range tt.steps {
				if step.sleep > 0 {
					clock.Sleep(step.sleep)
				}

				switch step.action {
				case "limit":
					wait, err := bucket.Limit(context.Background())
					if !errors.Is(err, step.wantErr) {
						t.Fatalf("step %d (limit): got err %v, want %v", i, err, step.wantErr)
					}

					if wait != step.wantWait {
						t.Fatalf("step %d (limit): got wait %v, want %v", i, wait, step.wantWait)
					}

				case "takeMax":
					taken, err := bucket.TakeMax(context.Background(), step.takeAmount)
					if err != nil {
						t.Fatalf("step %d (takeMax): unexpected error: %v", i, err)
					}

					if taken != step.wantTaken {
						t.Fatalf("step %d (takeMax): got taken %d, want %d", i, taken, step.wantTaken)
					}

				case "reset":
					if err := bucket.Reset(context.Background()); err != nil {
						t.Fatalf("step %d (reset): unexpected error: %v", i, err)
					}

				default:
					t.Fatalf("step %d: unknown action %q", i, step.action)
				}
			}
		})
	}
}

func TestTokenBucketRedis_StateRoundTrip(t *testing.T) {
	client := newTestRedisClient(t)

	tests := []struct {
		name  string
		ttl   time.Duration
		state l.TokenBucketState
	}{
		{"with_ttl", time.Minute, l.TokenBucketState{Last: 12345, Available: 7}},
		{"no_ttl", 0, l.TokenBucketState{Last: 999, Available: 3}},
		{"zero_state", time.Minute, l.TokenBucketState{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend, _ := newRedisBackend(t, client, tt.ttl, false)

			if err := backend.SetState(context.Background(), tt.state); err != nil {
				t.Fatalf("SetState failed: %v", err)
			}

			got, err := backend.State(context.Background())
			if err != nil {
				t.Fatalf("State failed: %v", err)
			}

			if got != tt.state {
				t.Errorf("got state %+v, want %+v", got, tt.state)
			}
		})
	}
}

// TestTokenBucketRedis_StateAndReset covers State/SetState/Reset behavior:
// a missing key, a seeded key read back unchanged, and Reset clearing a
// seeded key.
func TestTokenBucketRedis_StateAndReset(t *testing.T) {
	client := newTestRedisClient(t)

	tests := []struct {
		name      string
		seedState *l.TokenBucketState // nil means don't seed; key stays missing
		doReset   bool
		wantState l.TokenBucketState
	}{
		{
			name:      "missing_key_returns_zero_value",
			seedState: nil,
			doReset:   false,
			wantState: l.TokenBucketState{},
		},
		{
			name:      "seeded_state_is_read_back_unchanged",
			seedState: &l.TokenBucketState{Last: 100, Available: 4},
			doReset:   false,
			wantState: l.TokenBucketState{Last: 100, Available: 4},
		},
		{
			name:      "reset_clears_existing_state",
			seedState: &l.TokenBucketState{Last: 100, Available: 4},
			doReset:   true,
			wantState: l.TokenBucketState{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend, _ := newRedisBackend(t, client, time.Minute, false)

			if tt.seedState != nil {
				if err := backend.SetState(context.Background(), *tt.seedState); err != nil {
					t.Fatalf("SetState failed: %v", err)
				}
			}

			if tt.doReset {
				if err := backend.Reset(context.Background()); err != nil {
					t.Fatalf("Reset failed: %v", err)
				}
			}

			got, err := backend.State(context.Background())
			if err != nil {
				t.Fatalf("State failed: %v", err)
			}

			if got != tt.wantState {
				t.Errorf("got state %+v, want %+v", got, tt.wantState)
			}
		})
	}
}

// TestTokenBucketRedis_TTLExpiry covers a short TTL that expires before the
// next read, and a longer TTL that's still alive at read time.
func TestTokenBucketRedis_TTLExpiry(t *testing.T) {
	client := newTestRedisClient(t)

	tests := []struct {
		name        string
		ttl         time.Duration
		sleepBefore time.Duration
		wantExpired bool
	}{
		{"short_ttl_expires_before_next_read", 200 * time.Millisecond, 300 * time.Millisecond, true},
		{"longer_ttl_still_alive_at_next_read", 2 * time.Second, 100 * time.Millisecond, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend, prefix := newRedisBackend(t, client, tt.ttl, false)

			seeded := l.TokenBucketState{Last: 1, Available: 2}
			if err := backend.SetState(context.Background(), seeded); err != nil {
				t.Fatalf("SetState failed: %v", err)
			}

			// Use PTTL (millisecond precision) rather than TTL (whole-second
			// precision), since ttl can be sub-second and TTL would
			// truncate that down to 0.
			pttl, err := client.PTTL(context.Background(), redisStateKey(prefix)).Result()
			if err != nil {
				t.Fatalf("PTTL failed: %v", err)
			}

			if pttl <= 0 {
				t.Fatalf("expected a positive TTL on the key, got %v", pttl)
			}

			time.Sleep(tt.sleepBefore)

			got, err := backend.State(context.Background())
			if err != nil {
				t.Fatalf("State failed: %v", err)
			}

			if tt.wantExpired {
				if got != (l.TokenBucketState{}) {
					t.Errorf("expected state to have expired to the zero value, got %+v", got)
				}
				return
			}

			if got != seeded {
				t.Errorf("expected state to still be present, got %+v, want %+v", got, seeded)
			}
		})
	}
}

// TestTokenBucketRedis_RaceCheck simulates two processes reading the same
// bucket's state and then both trying to write. With raceCheck enabled, the
// loser must get ErrRaceCondition; with it disabled, last write wins.
func TestTokenBucketRedis_RaceCheck(t *testing.T) {
	client := newTestRedisClient(t)

	tests := []struct {
		name          string
		raceCheck     bool
		secondWantErr error
	}{
		{"disabled_last_write_wins", false, nil},
		{"enabled_detects_conflict", true, l.ErrRaceCondition},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefix := uniquePrefix(t)
			t.Cleanup(func() {
				_ = client.Del(context.Background(), redisStateKey(prefix)).Err()
			})

			// Seed an initial state.
			seed := l.NewTokenBucketRedis(client, prefix, time.Minute, tt.raceCheck)
			if err := seed.SetState(context.Background(), l.TokenBucketState{Last: 1, Available: 5}); err != nil {
				t.Fatalf("seed SetState failed: %v", err)
			}

			// Two independent backend instances simulate two racing
			// processes: both read the state first...
			backendA := l.NewTokenBucketRedis(client, prefix, time.Minute, tt.raceCheck)
			backendB := l.NewTokenBucketRedis(client, prefix, time.Minute, tt.raceCheck)

			if _, err := backendA.State(context.Background()); err != nil {
				t.Fatalf("backendA.State failed: %v", err)
			}
			if _, err := backendB.State(context.Background()); err != nil {
				t.Fatalf("backendB.State failed: %v", err)
			}

			// ...then A writes first.
			if err := backendA.SetState(context.Background(), l.TokenBucketState{Last: 2, Available: 4}); err != nil {
				t.Fatalf("backendA.SetState failed: %v", err)
			}

			// B, still holding the stale version it read earlier, writes
			// second.
			err := backendB.SetState(context.Background(), l.TokenBucketState{Last: 2, Available: 3})

			if tt.secondWantErr == nil {
				if err != nil {
					t.Fatalf("backendB.SetState: unexpected error: %v", err)
				}
				return
			}

			if !errors.Is(err, tt.secondWantErr) {
				t.Fatalf("backendB.SetState: got err %v, want %v", err, tt.secondWantErr)
			}
		})
	}
}
