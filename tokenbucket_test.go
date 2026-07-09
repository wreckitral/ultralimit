package ultralimit_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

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
