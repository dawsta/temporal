package await

import (
	"fmt"
	"time"
)

// Defaults for the option-based API. Tuned for integration tests; override
// per-call with [WithTimeout], [WithInterval], [WithAttemptTimeout].
const (
	defaultTotalTimeout = 15 * time.Second
	defaultPollInterval = 100 * time.Millisecond
	// 0 means "no explicit per-attempt cap" - an attempt runs until the
	// total deadline (matching the legacy single-timeout behavior). The
	// soft/hard deadlock backstops still apply.
	defaultAttemptTimeout = 0
)

// Option configures a Require2 / RequireTrue2 call.
type Option func(*config)

type config struct {
	totalTimeout   time.Duration
	pollInterval   time.Duration
	attemptTimeout time.Duration
	timeoutMsg     string
}

func newConfig(opts []Option) config {
	c := config{
		totalTimeout:   defaultTotalTimeout,
		pollInterval:   defaultPollInterval,
		attemptTimeout: defaultAttemptTimeout,
	}
	for _, o := range opts {
		o(&c)
	}
	return c
}

// WithTimeout sets the total time the polling loop will run before failing.
// Default: 15s. Capped at the parent context and test deadlines.
func WithTimeout(d time.Duration) Option {
	return func(c *config) { c.totalTimeout = d }
}

// WithInterval sets the wait between attempts after a failure. Default: 100ms.
func WithInterval(d time.Duration) Option {
	return func(c *config) { c.pollInterval = d }
}

// WithAttemptTimeout caps a single attempt. If the attempt exceeds this,
// its context is canceled and the loop proceeds to the next poll (it is
// NOT a test failure on its own). 0 (default) means no explicit cap; the
// attempt only ends when the total deadline fires or it returns.
func WithAttemptTimeout(d time.Duration) Option {
	return func(c *config) { c.attemptTimeout = d }
}

// WithMessagef attaches a formatted message to the timeout failure.
// Replaces the legacy Requiref / RequireTruef variants.
func WithMessagef(format string, args ...any) Option {
	return func(c *config) { c.timeoutMsg = fmt.Sprintf(format, args...) }
}
