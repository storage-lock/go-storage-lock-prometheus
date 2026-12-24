// Package ratelimit 提供各服务端共用的令牌桶限流。
//
// 为什么放在 go-storage-lock-prometheus 而不是各服务端各写一份：
// http-api / gRPC / cloud-api 都需要"每 IP / 每租户每分钟 N 次"这同一套语义。
// 各写一份的结果是边界行为不一致（有的按固定窗口、有的按桶），
// 而且清理/淘汰逻辑容易漏掉一个就变成内存泄漏。
//
// 一次实现解决三个曾经真实出现过的问题：
//  1. 客户端 map 只增不减 —— 被人扫一遍 IP 段就 OOM。这里惰性淘汰 + 后台扫描。
//  2. 固定一分钟窗口在边界处能翻倍放行。这里按速率恢复的令牌桶。
//  3. 桶容量太小把 NAT 后面的用户互相挤掉。容量默认取"一分钟的额度"。
package ratelimit

import (
	"sync"
	"time"
)

type bucket struct {
	tokens   float64
	last     time.Time
	lastSeen time.Time
}

// Limiter 是单维度的令牌桶集合（每个 key 一个桶），可安全并发使用。
type Limiter struct {
	mu       sync.Mutex
	buckets  map[string]*bucket
	capacity float64
	rate     float64 // 每秒补充的令牌数
	idle     time.Duration
	now      func() time.Time
}

// New 创建限流器。
//
// capacity 是桶容量（允许的突发量），refillPerSecond 是长期平均速率，
// idle 是桶多久不用可以被回收（防止内存无界增长）。
func New(capacity, refillPerSecond float64, idle time.Duration) *Limiter {
	if capacity < 1 {
		capacity = 1
	}
	if refillPerSecond <= 0 {
		refillPerSecond = capacity / 60
	}
	if idle <= 0 {
		idle = 10 * time.Minute
	}
	return &Limiter{
		buckets:  make(map[string]*bucket),
		capacity: capacity,
		rate:     refillPerSecond,
		idle:     idle,
		now:      time.Now,
	}
}

// NewPerMinute 是常见用法的便捷构造：每分钟 n 次，容量取一分钟的额度。
//
// 容量刻意取"一分钟的量"而不是几十个：NAT / 公司出口后面会有很多客户端
// 共享同一个 key，容量太小他们会在几秒内被互相挤掉。突发到一分钟的量可接受，
// 平均速率仍然受每分钟基线约束。
func NewPerMinute(perMinute float64, idle time.Duration) *Limiter {
	return New(perMinute, perMinute/60, idle)
}

// Allow 消耗一个令牌。返回是否放行，以及被拒时建议的等待时长
// （直接写进 Retry-After 或 gRPC 资源耗尽错误）。
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.capacity, last: now}
		l.buckets[key] = b
	}
	b.lastSeen = now

	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * l.rate
		if b.tokens > l.capacity {
			b.tokens = l.capacity
		}
		b.last = now
	}

	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	need := (1 - b.tokens) / l.rate
	return false, time.Duration(need * float64(time.Second))
}

// Sweep 回收长期不用的桶，返回回收数量。
func (l *Limiter) Sweep() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	removed := 0
	for k, b := range l.buckets {
		if now.Sub(b.lastSeen) > l.idle {
			delete(l.buckets, k)
			removed++
		}
	}
	return removed
}

// Size 返回当前跟踪的 key 数量（用于测试与指标）。
func (l *Limiter) Size() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}

// RunSweeper 后台定期回收，直到 stop 关闭。interval <= 0 时用 idle 的一半。
func (l *Limiter) RunSweeper(stop <-chan struct{}, interval time.Duration) {
	if l == nil {
		return
	}
	if interval <= 0 {
		interval = l.idle / 2
		if interval <= 0 {
			interval = time.Minute
		}
	}
	tk := time.NewTicker(interval)
	defer tk.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tk.C:
			l.Sweep()
		}
	}
}

// SetNow 注入时间源（测试用）。
func (l *Limiter) SetNow(now func() time.Time) {
	if l == nil || now == nil {
		return
	}
	l.mu.Lock()
	l.now = now
	l.mu.Unlock()
}
