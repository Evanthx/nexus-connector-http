package nexussend

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
)

// recorder is a Sender that records when each attempt arrived. fail, if set, decides an
// attempt's error.
type recorder struct {
	mu       sync.Mutex
	attempts []time.Time
	fail     func(attempt int) error
}

func (r *recorder) Send(context.Context, Operation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts = append(r.attempts, time.Now())
	if r.fail != nil {
		return r.fail(len(r.attempts))
	}
	return nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.attempts)
}

func op() Operation { return Operation{ID: "op"} }

// Only a refusal for size counts as too large; other refusals concern the setup, so they are
// retried rather than sending every message to the dead-letter destination.
func TestRefusedAsTooLarge(t *testing.T) {
	require.True(t, refusedAsTooLarge(serviceerror.NewInvalidArgument("input exceeds size limit")))
	require.False(t, refusedAsTooLarge(serviceerror.NewInvalidArgument("schedule-to-close timeout exceeds the namespace maximum")))
	require.False(t, refusedAsTooLarge(serviceerror.NewNotFound("endpoint not found")))

	// gRPC's own limit on a request's size, before the server's: ResourceExhausted with no cause.
	require.True(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED,
		"grpc: received message larger than max (5000123 vs. 4194304)")))
	require.True(t, refusedAsTooLarge(fmt.Errorf("start: %w", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED,
		"grpc: trying to send message larger than max (5000123 vs. 4194304)"))))
	// Throttling and quotas are retried.
	require.False(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "namespace rate limit exceeded")))
	require.False(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED, "busy")))
}

func TestBackoff(t *testing.T) {
	require.Equal(t, time.Second, Backoff(1))
	require.Equal(t, 2*time.Second, Backoff(2))
	require.Equal(t, 16*time.Second, Backoff(5))
	require.Equal(t, 30*time.Second, Backoff(6))
	require.Equal(t, 30*time.Second, Backoff(100))
}

func fastRetry(int) time.Duration { return time.Millisecond }

func TestRetrying_RetriesUntilSent(t *testing.T) {
	next := &recorder{fail: func(attempt int) error {
		if attempt < 3 {
			return errors.New("unavailable")
		}
		return nil
	}}
	require.NoError(t, NewRetrying(next, fastRetry, slog.Default()).Send(context.Background(), op()))
	require.Equal(t, 3, next.count())
}

// Too large is final: retrying the same input can't help.
func TestRetrying_TooLargeIsNotRetried(t *testing.T) {
	next := &recorder{fail: func(int) error { return fmt.Errorf("%w: input exceeds size limit", ErrTooLarge) }}
	err := NewRetrying(next, fastRetry, slog.Default()).Send(context.Background(), op())
	require.ErrorIs(t, err, ErrTooLarge)
	require.Equal(t, 1, next.count())
}

func TestRetrying_StopsWhenContextEnds(t *testing.T) {
	next := &recorder{fail: func(int) error { return errors.New("unavailable") }}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := NewRetrying(next, fastRetry, slog.Default()).Send(ctx, op())
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
