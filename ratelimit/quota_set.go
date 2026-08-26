package ratelimit

import (
	"context"
	"fmt"

	"github.com/LYH2263/go-ratelimit/internal/bucket"
)

func (l *Limiter) SetQuota(ctx context.Context, key string, q Quota) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key == "" {
		return fmt.Errorf("%w: empty key", ErrInvalid)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Persist first: only the store is the source of truth for bucket
	// state, so a failed write must not leave the in-memory quota table
	// pointing at a Burst the bucket was never rebuilt for. Committing the
	// quota map before the store (the old order) produced a half-committed
	// state where GetQuota saw the new Burst while the bucket kept the old
	// one, and a config-center retry could not tell a partial failure from
	// a clean one. We therefore write the store first and roll back the
	// bucket on failure.
	prev, had := l.quotas[key]
	nq := q.withDefaults()
	st := bucket.NewState(nq.Burst, l.clk.Now())
	if err := l.store.Save(key, st); err != nil {
		// Restore the bucket to what it was for the previous quota so the
		// store and the (still-unchanged) quota table stay consistent.
		if had {
			_ = l.store.Save(key, bucket.NewState(prev.Burst, l.clk.Now()))
		} else {
			_ = l.store.Delete(key)
		}
		return fmt.Errorf("%w: persist quota: %v", ErrInvalid, err)
	}
	// Store committed; now it is safe to publish the new quota.
	l.quotas[key] = nq
	return nil
}

func (l *Limiter) SetDefaultQuota(q Quota) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.defaultQ = q.withDefaults()
}

func (l *Limiter) GetQuota(key string) Quota {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.quotaFor(key)
}
