package ultralimit

import (
	"context"
	"sync"
	"time"
)

type TokenBucketState struct {
	Last      int64 // the last time the state was updated
	Available int64 // the number of available tokens
}

func (s TokenBucketState) isZero() bool {
	return s.Last == 0 && s.Available == 0
}

type TokenBucketStateBackend interface {
	State(ctx context.Context) (TokenBucketState, error)
	SetState(ctx context.Context, state TokenBucketState) error
	Reset(ctx context.Context) error
}

type TokenBucket struct {
	locker     DistLocker
	backend    TokenBucketStateBackend
	clock      Clock
	logger     Logger
	refillRate time.Duration
	capacity   int64
	mu         sync.Mutex
}

func NewTokenBucket(
	capacity int64,
	refillRate time.Duration,
	locker DistLocker,
	tokenBucketStateBackend TokenBucketStateBackend,
	clock Clock,
	logger Logger,
) *TokenBucket {
	return &TokenBucket{
		locker:     locker,
		backend:    tokenBucketStateBackend,
		clock:      clock,
		logger:     logger,
		refillRate: refillRate,
		capacity:   capacity,
	}
}

// calculate the amount of token that we can take based on
// minToken : the minimal amount of token the request need to proceed,
// maxToken : the maximal amount of token the request able to consume,
// also this function refill the bucket
func (tb *TokenBucket) takeMinMax(ctx context.Context, minTokens, maxTokens int64) (int64, time.Duration, error) {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	err := tb.locker.Lock(ctx)
	if err != nil {
		return 0, 0, err
	}

	defer func() {
		err := tb.locker.Unlock(ctx)
		if err != nil {
			tb.logger.Log("failed to unlock", "err", err)
		}
	}()

	state, err := tb.backend.State(ctx)
	if err != nil {
		return 0, 0, err
	}

	if state.isZero() {
		state.Available = tb.capacity
	}

	now := tb.clock.Now().UnixNano()

	// Refill Token
	tokensToRefill := (now - state.Last) / int64(tb.refillRate)
	partialTime := (now - state.Last) % int64(tb.refillRate)

	if tokensToRefill > 0 {
		if state.Available+tokensToRefill < tb.capacity {
			state.Available += tokensToRefill
			state.Last = now - partialTime
		} else {
			state.Available = tb.capacity
			state.Last = now
		}
	}

	// if the min token we need is bigger than on token bucket
	if minTokens > state.Available {
		return 0, tb.refillRate * time.Duration(minTokens-state.Available), ErrLimitExhausted
	}

	// takes as many as maxTokens
	tokens := min(maxTokens, state.Available)

	state.Available -= tokens

	err = tb.backend.SetState(ctx, state)
	if err != nil {
		return 0, 0, err
	}

	return tokens, 0, nil
}

// takes the maxToken amount of token or state.Available
// returns the amount taken
func (tb *TokenBucket) TakeMax(ctx context.Context, tokens int64) (int64, error) {
	taken, _, err := tb.takeMinMax(ctx, 0, tokens)

	return taken, err
}

// takes tokens from the bucket,
// returns duration as the amount of time to wait to retry the request,
// also returns ErrLimitExhausted if the amount of token is less than requested,
func (tb *TokenBucket) Take(ctx context.Context, tokens int64) (time.Duration, error) {
	_, duration, err := tb.takeMinMax(ctx, tokens, tokens)

	return duration, err
}

// takes 1 token from the bucket
func (tb *TokenBucket) Limit(ctx context.Context) (time.Duration, error) {
	return tb.Take(ctx, 1)
}

func (tb *TokenBucket) Reset(ctx context.Context) error {
	return tb.backend.Reset(ctx)
}

// TokenBucketInMemory is the in-memory implementation of TokenBucketStateBackend
// in-memory implementation wont survive restarts or failures
type TokenBucketInMemory struct {
	state TokenBucketState
}

func NewTokenBucketInMemory() *TokenBucketInMemory {
	return &TokenBucketInMemory{}
}

func (tb *TokenBucketInMemory) State(ctx context.Context) (TokenBucketState, error) {
	return tb.state, ctx.Err()
}

func (tb *TokenBucketInMemory) SetState(ctx context.Context, state TokenBucketState) error {
	tb.state = state

	return ctx.Err()
}

func (tb *TokenBucketInMemory) Reset(ctx context.Context) error {
	state := TokenBucketState{
		Last:      0,
		Available: 0,
	}

	return tb.SetState(ctx, state)
}
