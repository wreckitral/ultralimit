package ultralimit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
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

func redisKey(prefix, key string) string {
	return fmt.Sprintf("{%s}%s", prefix, key)
}

type tokenBucketRedisItem struct {
	State   TokenBucketState `json:"state"`
	Version int64            `json:"version"`
}

type TokenBucketRedis struct {
	client      redis.UniversalClient
	prefix      string
	ttl         time.Duration
	raceCheck   bool
	lastVersion int64
}

func NewTokenBucketRedis(client redis.UniversalClient, prefix string, ttl time.Duration, raceCheck bool) *TokenBucketRedis {
	return &TokenBucketRedis{
		client:    client,
		prefix:    prefix,
		ttl:       ttl,
		raceCheck: raceCheck,
	}
}

func (tb *TokenBucketRedis) State(ctx context.Context) (TokenBucketState, error) {
	if tb.raceCheck {
		tb.lastVersion = 0
	}

	key := redisKey(tb.prefix, "state")
	value, err := tb.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return TokenBucketState{}, nil
	}
	if err != nil {
		return TokenBucketState{}, fmt.Errorf("failed to get state from redis: %w", err)
	}

	var item tokenBucketRedisItem
	if err := json.Unmarshal([]byte(value), &item); err != nil {
		return TokenBucketState{}, fmt.Errorf("failed to unmarshal state from redis: %w", err)
	}

	if tb.raceCheck {
		tb.lastVersion = item.Version
	}

	return item.State, nil
}

func (tb *TokenBucketRedis) SetState(ctx context.Context, state TokenBucketState) error {
	key := redisKey(tb.prefix, "state")
	item := tokenBucketRedisItem{State: state, Version: tb.lastVersion + 1}

	value, err := json.Marshal(item)
	if err != nil {
		return fmt.Errorf("failed to marshal state: %w", err)
	}

	if !tb.raceCheck {
		if err := tb.client.Set(ctx, key, value, tb.ttl).Err(); err != nil {
			return fmt.Errorf("failed to save state to redis: %w", err)
		}
		return nil
	}

	setCall := `redis.call('set', KEYS[1], ARGV[1], 'PX', ARGV[3])`
	if tb.ttl == 0 {
		setCall = `redis.call('set', KEYS[1], ARGV[1])`
	}
	script := fmt.Sprintf(`
	local current = redis.call('get', KEYS[1])
	if current then
	local data = cjson.decode(current)
	if data.version > tonumber(ARGV[2]) then
	return 'RACE_CONDITION'
	end
	end
	%s
	return 'OK'
	`, setCall)

	result, err := tb.client.Eval(ctx, script, []string{key}, value, tb.lastVersion, int64(tb.ttl/time.Millisecond)).Result()
	if err != nil {
		return fmt.Errorf("failed to save state to redis: %w", err)
	}
	if result == "RACE_CONDITION" {
		return ErrRaceCondition
	}
	return nil
}

func (tb *TokenBucketRedis) Reset(ctx context.Context) error {
	return tb.SetState(ctx, TokenBucketState{Last: 0, Available: 0})
}
