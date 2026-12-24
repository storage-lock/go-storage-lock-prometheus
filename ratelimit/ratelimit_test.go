package ratelimit

import (
	"testing"
	"time"
)

func fixedClock(t *time.Time) func() time.Time {
	return func() time.Time { return *t }
}

func TestTokenBucketRefills(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	l := New(3, 1, time.Minute) // cap 3, 1 token/s
	l.SetNow(fixedClock(&now))

	// 头 3 次放行，第 4 次拒绝。
	for i := 0; i < 3; i++ {
		if ok, _ := l.Allow("k"); !ok {
			t.Fatalf("request %d should be allowed", i+1)
		}
	}
	ok, retry := l.Allow("k")
	if ok {
		t.Fatal("4th request must be rate limited")
	}
	if retry <= 0 || retry > time.Second {
		t.Fatalf("retry-after = %v, want within one refill period", retry)
	}

	// 1 秒后补 1 个令牌。
	now = now.Add(time.Second)
	if ok, _ := l.Allow("k"); !ok {
		t.Fatal("a refilled token must be usable")
	}
}

func TestCapacityIsCeiling(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	l := New(2, 1, time.Minute)
	l.SetNow(fixedClock(&now))
	l.Allow("k")
	l.Allow("k")
	// 闲置很久也只是补满到 cap，不能攒出更多突发。
	now = now.Add(10 * time.Minute)
	for i := 0; i < 2; i++ {
		if ok, _ := l.Allow("k"); !ok {
			t.Fatalf("burst token %d should be allowed", i+1)
		}
	}
	if ok, _ := l.Allow("k"); ok {
		t.Fatal("capacity must cap the burst")
	}
}

func TestKeysAreIndependent(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	l := New(1, 0.001, time.Minute)
	l.SetNow(fixedClock(&now))
	l.Allow("a")
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("another key must have its own bucket")
	}
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("key a is exhausted")
	}
}

func TestSweepReclaimsIdle(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	l := New(5, 0.1, 10*time.Minute)
	l.SetNow(fixedClock(&now))
	l.Allow("old")
	if l.Size() != 1 {
		t.Fatalf("size = %d", l.Size())
	}
	now = now.Add(11 * time.Minute)
	if got := l.Sweep(); got != 1 {
		t.Fatalf("swept = %d, want 1", got)
	}
	if l.Size() != 0 {
		t.Fatalf("size after sweep = %d", l.Size())
	}
}

func TestNewPerMinute(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	l := NewPerMinute(120, time.Minute)
	l.SetNow(fixedClock(&now))
	// 一分钟 120 次的额度，容量就是 120：连发 120 次都过。
	for i := 0; i < 120; i++ {
		if ok, _ := l.Allow("ip"); !ok {
			t.Fatalf("burst request %d within minute quota must pass", i+1)
		}
	}
	if ok, _ := l.Allow("ip"); ok {
		t.Fatal("request 121 must be limited")
	}
}

func TestNilLimiterIsPermissive(t *testing.T) {
	var l *Limiter
	if ok, _ := l.Allow("x"); !ok {
		t.Fatal("nil limiter must allow everything (feature disabled)")
	}
	l.Sweep()
	l.RunSweeper(make(chan struct{}), time.Second)
}
