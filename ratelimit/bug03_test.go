package ratelimit

import (
	"context"
	"errors"
	"testing"

	"github.com/LYH2263/go-ratelimit/internal/syncstate"
)

type failSaveStore struct {
	inner   Store
	failKey string
}

func (f *failSaveStore) Load(key string) (syncstate.State, bool, error) {
	return f.inner.Load(key)
}
func (f *failSaveStore) Save(key string, st syncstate.State) error {
	if key == f.failKey {
		return errors.New("persist denied")
	}
	return f.inner.Save(key, st)
}
func (f *failSaveStore) CAS(key string, expect, next syncstate.State) (bool, error) {
	return f.inner.CAS(key, expect, next)
}
func (f *failSaveStore) Delete(key string) error { return f.inner.Delete(key) }
func (f *failSaveStore) Keys() []string          { return f.inner.Keys() }

func TestBug03_SetQuotaRollbackOnPersistFail(t *testing.T) {
	fs := &failSaveStore{inner: NewMemoryStore(), failKey: "k"}
	l, _ := New(Options{Store: fs})
	defer l.Close()
	_ = l.SetQuota(context.Background(), "ok", Quota{Rate: 3, Burst: 3})
	err := l.SetQuota(context.Background(), "k", Quota{Rate: 99, Burst: 99})
	if err == nil {
		t.Fatal("expected persist error")
	}
	if l.GetQuota("k").Rate == 99 {
		t.Fatal("quota table polluted after persist failure")
	}
}
