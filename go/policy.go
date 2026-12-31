package jobloom

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"regexp"
	"time"
)

// BackoffMode selects the policy used when the handler supplied no override.
type BackoffMode string

const (
	BackoffFixed       BackoffMode = "fixed"
	BackoffExponential BackoffMode = "exponential"
)

// RetryPolicy sets the default total attempt budget and bounded retry delay.
// Zero fields select the v1 defaults; set DisableJitter to opt out explicitly.
type RetryPolicy struct {
	MaxAttempts   int
	BackoffMode   BackoffMode
	BaseDelay     time.Duration
	MaxDelay      time.Duration
	Jitter        time.Duration
	DisableJitter bool
}

// DefaultRetryPolicy returns the v1 retry defaults.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 3, BackoffMode: BackoffExponential, BaseDelay: time.Second, MaxDelay: time.Minute, Jitter: 250 * time.Millisecond}
}

func (p RetryPolicy) normalized() (RetryPolicy, error) {
	defaults := DefaultRetryPolicy()
	if p.MaxAttempts == 0 {
		p.MaxAttempts = defaults.MaxAttempts
	}
	if p.BackoffMode == "" {
		p.BackoffMode = defaults.BackoffMode
	}
	if p.BaseDelay == 0 {
		p.BaseDelay = defaults.BaseDelay
	}
	if p.MaxDelay == 0 {
		p.MaxDelay = defaults.MaxDelay
	}
	if p.Jitter == 0 {
		p.Jitter = defaults.Jitter
	}
	if p.MaxAttempts < 1 || p.MaxAttempts > math.MaxInt32 || (p.BackoffMode != BackoffFixed && p.BackoffMode != BackoffExponential) ||
		p.BaseDelay < time.Millisecond || p.MaxDelay < time.Millisecond || p.Jitter < time.Millisecond {
		return RetryPolicy{}, ErrInvalidArgument
	}
	if p.DisableJitter {
		p.Jitter = 0
	}
	return p, nil
}

func (p RetryPolicy) delay(attempt int) time.Duration {
	// Work in whole milliseconds and bound the left shift before multiplying.
	base, capMS := p.BaseDelay.Milliseconds(), p.MaxDelay.Milliseconds()
	if p.BackoffMode == BackoffExponential && attempt > 1 {
		shift := attempt - 1
		if shift >= 63 || base > capMS>>shift {
			base = capMS
		} else {
			base <<= shift
		}
	}
	jitter := rand.Int64N(p.Jitter.Milliseconds() + 1)
	return time.Duration(min(base+jitter, capMS)) * time.Millisecond
}

var errorCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

type failure struct {
	cause error
	delay *time.Duration
	code  string
}

func (f *failure) Error() string {
	if f.cause == nil || f.cause.Error() == "" {
		return "handler failed"
	}
	return f.cause.Error()
}
func (f *failure) Unwrap() error { return f.cause }

// RetryAfter returns a handler failure with an explicit delay. It overrides
// both policy backoff and jitter without changing the remaining attempt budget.
func RetryAfter(delay time.Duration, cause error) error {
	return &failure{cause: cause, delay: &delay}
}

// Permanent returns a handler failure that must go directly to the DLQ.
func Permanent(cause error) error { return &failure{cause: cause} }

// PermanentWithCode returns a permanent handler failure carrying a validated
// low-cardinality ASCII machine code matching ^[a-z][a-z0-9_.-]{0,63}$.
// If code is invalid, it safely falls back to "handler_error" while preserving
// permanent-failure semantics so retries are not consumed.
func PermanentWithCode(code string, cause error) error {
	if !errorCodePattern.MatchString(code) {
		code = ""
	}
	return &failure{cause: cause, code: code}
}

func failureCode(err error) string {
	var directive *failure
	if errors.As(err, &directive) && directive != nil && errorCodePattern.MatchString(directive.code) {
		return directive.code
	}
	return "handler_error"
}

func (p RetryPolicy) decision(attempt int, err error) (delay time.Duration, retry bool, decisionErr error) {
	var directive *failure
	if errors.As(err, &directive) {
		if directive.delay == nil {
			return 0, false, nil
		}
		if *directive.delay < 0 {
			return 0, false, ErrInvalidArgument
		}
		return directive.delay.Truncate(time.Millisecond), true, nil
	}
	return p.delay(attempt), true, nil
}

// RateLimitPolicy shares a named in-process gate across task types registered
// on the same Loom. A zero concurrency or interval omits that restriction.
type RateLimitPolicy struct {
	Resource         string
	MaxConcurrency   int
	MinStartInterval time.Duration
}

// CachePolicy enables explicit-key caching. Only successful, fenced results
// are stored. Empty keys always bypass the cache.
type CachePolicy struct{ TTL time.Duration }

type jobOptions struct {
	retry    RetryPolicy
	rate     *RateLimitPolicy
	cache    *CachePolicy
	coalesce bool
}

// JobOption configures a registered handler rather than a single submission.
type JobOption func(*jobOptions)

// WithRetryPolicy supplies the handler's retry defaults.
func WithRetryPolicy(p RetryPolicy) JobOption { return func(o *jobOptions) { o.retry = p } }

// WithRateLimit shares one concurrency and pacing budget with the same resource.
func WithRateLimit(p RateLimitPolicy) JobOption { return func(o *jobOptions) { o.rate = &p } }

// WithCache enables result caching for jobs enqueued with WithCacheKey.
func WithCache(p CachePolicy) JobOption { return func(o *jobOptions) { o.cache = &p } }

// WithCacheCoalescing serializes fills for the same explicit cache key and
// store on this Loom. Use with WithCache; without a cache it is a no-op.
// Every waiting job keeps its own lease and settles independently.
func WithCacheCoalescing() JobOption { return func(o *jobOptions) { o.coalesce = true } }

type registeredJob struct {
	handler  JobHandler
	retry    RetryPolicy
	gate     *resourceGate
	cacheTTL time.Duration
	coalesce bool
}

type resourceGate struct {
	policy   RateLimitPolicy
	capacity chan struct{}
	lane     chan struct{}
	next     time.Time // guarded by lane
}

// Called under the registry write lock. Conflicting policies are never
// resolved by registration order.
func (l *Loom) sharedGate(p RateLimitPolicy) (*resourceGate, error) {
	if !validName(p.Resource) || p.MaxConcurrency < 0 || p.MaxConcurrency > math.MaxInt32 || p.MinStartInterval < 0 {
		return nil, ErrInvalidArgument
	}
	for _, r := range l.jobHandlers {
		if r.gate != nil && r.gate.policy.Resource == p.Resource {
			if r.gate.policy != p {
				return nil, ErrInvalidArgument
			}
			return r.gate, nil
		}
	}
	gate := &resourceGate{policy: p, lane: make(chan struct{}, 1)}
	if p.MaxConcurrency > 0 {
		gate.capacity = make(chan struct{}, p.MaxConcurrency)
	}
	return gate, nil
}

// Calls waiting on a resource still own a lease. Both waits are cancellable;
// capacity is acquired before the cache lookup, pacing only after a miss.
func (g *resourceGate) enter(ctx context.Context) error {
	if g == nil || g.capacity == nil {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case g.capacity <- struct{}{}:
		return nil
	}
}
func (g *resourceGate) leave() {
	if g != nil && g.capacity != nil {
		<-g.capacity
	}
}

func (g *resourceGate) pace(ctx context.Context) error {
	if g == nil || g.policy.MinStartInterval == 0 {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case g.lane <- struct{}{}:
	}
	defer func() { <-g.lane }()
	if delay := time.Until(g.next); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-timer.C:
		}
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	g.next = time.Now().Add(g.policy.MinStartInterval)
	return nil
}
