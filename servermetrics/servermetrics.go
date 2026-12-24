// Package servermetrics 给「把锁暴露成服务」的三个服务端（http-api / gRPC / cloud-api）
// 提供同一套 Prometheus 指标与 HTTP 中间件。
//
// 与 go-remote-storage/metrics 的关系：那个包服务于远程存储线协议，
// 它把线协议、租户、发现文档的指标全绑在一起，直接给 http-api 用会带来
// /v1/locks 之类的无关时序。这里只留"任何锁服务都该有"的一套：
// 请求计数、延迟直方图、在途请求、限流命中、鉴权失败、panic、存储错误。
//
// 低基数铁律：label 只能是固定枚举（方法、route 类、状态码类、结果、限流范围）。
// 绝不能用 lock_id / owner_id / IP —— 那些会让 Prometheus 内存暴涨。
package servermetrics

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry 持有全部指标，一个进程一个实例。
type Registry struct {
	reg *prometheus.Registry

	requests  *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	inFlight  prometheus.Gauge
	rateLimit *prometheus.CounterVec
	authFail  prometheus.Counter
	panics    prometheus.Counter
	buildInfo *prometheus.GaugeVec
	sweepRun  *prometheus.CounterVec
	sweepDone prometheus.Counter
	sweepFail prometheus.Counter

	// gRPC 用同一套命名：method 是固定枚举（Acquire/Renew/Release/...），
	// code 是 gRPC status 码类（ok/error），不把状态码值或描述文字放进 label。
	methodCalls *prometheus.CounterVec
	rpcDuration *prometheus.HistogramVec

	mu     sync.Mutex
	routes []routeRule
}

type routeRule struct {
	prefix string
	label  string
}

// New 创建并注册基础指标。namespace 是共享 Prometheus 里的前缀，默认 "storage_lock"。
func New(namespace string) *Registry {
	if namespace == "" {
		namespace = "storage_lock"
	}
	r := &Registry{reg: prometheus.NewRegistry()}

	r.requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "http_requests_total",
		Help:      "HTTP 请求总数，按方法、route 类、状态码类分组。",
	}, []string{"method", "route", "status_class"})

	r.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "http_request_duration_seconds",
		Help:      "HTTP 请求耗时分布，从 1ms 到 10s。",
		Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"method", "route", "status_class"})

	r.inFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "http_in_flight_requests",
		Help:      "当前正在处理的请求数。",
	})

	r.rateLimit = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "rate_limited_total",
		Help:      "被限流拒绝的请求数，按范围（ip / tenant / owner）分组。",
	}, []string{"scope"})

	r.authFail = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "auth_failures_total",
		Help:      "鉴权失败次数。持续非零要排查是配置错误还是被扫。",
	})

	r.panics = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "panics_total",
		Help:      "请求处理中 recover 掉的 panic 次数。任何非零都是 bug。",
	})

	r.buildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "build_info",
		Help:      "构建信息，恒为 1，label 携带版本。",
	}, []string{"version"})

	r.sweepRun = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "sweep_total",
		Help:      "清理任务执行的轮数，按触发方式（auto / manual）分组。",
	}, []string{"trigger"})

	r.sweepDone = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "sweep_deleted_total",
		Help:      "清理任务累计删除的记录数。",
	})

	r.sweepFail = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "sweep_failed_total",
		Help:      "清理任务执行失败的次数。持续非零说明存储不可用或配置有问题。",
	})

	r.methodCalls = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "rpc_calls_total",
		Help:      "gRPC 方法调用数，按方法名与结果（ok/busy/not_found/rate_limited/error）分组。",
	}, []string{"method", "result"})

	r.rpcDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "rpc_duration_seconds",
		Help:      "gRPC 方法耗时分布，从 1ms 到 10s。",
		Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"method", "code"})

	r.reg.MustRegister(r.requests, r.duration, r.inFlight, r.rateLimit,
		r.authFail, r.panics, r.buildInfo, r.sweepRun, r.sweepDone, r.sweepFail,
		r.methodCalls, r.rpcDuration)
	return r
}

// Route 注册一条路由归一化规则。按注册顺序从最具体到最宽泛匹配。
func (r *Registry) Route(prefix, label string) *Registry {
	if r == nil || prefix == "" || label == "" {
		return r
	}
	r.mu.Lock()
	r.routes = append(r.routes, routeRule{prefix: prefix, label: label})
	r.mu.Unlock()
	return r
}

// Handler 返回 /metrics 的 handler。
func (r *Registry) Handler() http.Handler {
	if r == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(r.reg, promhttp.HandlerOpts{
		// 指标采集本身出错也要能返回部分数据，不要让监控变成单点故障。
		ErrorHandling: promhttp.ContinueOnError,
	})
}

// SetVersion 设置 build_info 的版本 label。
func (r *Registry) SetVersion(v string) {
	if r == nil {
		return
	}
	r.buildInfo.WithLabelValues(v).Set(1)
}

// ObserveHTTP 记录一次 HTTP 请求。
func (r *Registry) ObserveHTTP(method, route string, status int, dur time.Duration) {
	if r == nil {
		return
	}
	class := statusClass(status)
	r.requests.WithLabelValues(method, route, class).Inc()
	r.duration.WithLabelValues(method, route, class).Observe(dur.Seconds())
}

// IncRateLimited 记录限流命中。
func (r *Registry) IncRateLimited(scope string) {
	if r == nil {
		return
	}
	r.rateLimit.WithLabelValues(rateLimitScope(scope)).Inc()
}

// IncAuthFailure 记录鉴权失败。
func (r *Registry) IncAuthFailure() {
	if r == nil {
		return
	}
	r.authFail.Inc()
}

// IncPanic 记录 recover 的 panic。
func (r *Registry) IncPanic() {
	if r == nil {
		return
	}
	r.panics.Inc()
}

// ObserveSweep 记录一轮清理。
func (r *Registry) ObserveSweep(trigger string, deleted int) {
	if r == nil {
		return
	}
	if trigger != "manual" {
		trigger = "auto"
	}
	r.sweepRun.WithLabelValues(trigger).Inc()
	if deleted > 0 {
		r.sweepDone.Add(float64(deleted))
	}
}

// ObserveSweepError 记录一轮清理失败。
func (r *Registry) ObserveSweepError(trigger string) {
	if r == nil {
		return
	}
	if trigger != "manual" {
		trigger = "auto"
	}
	r.sweepRun.WithLabelValues(trigger).Inc()
	r.sweepFail.Inc()
}

// IncMethodResult 记录一次非 HTTP 方法调用（gRPC）的结果。
func (r *Registry) IncMethodResult(method, result string) {
	if r == nil {
		return
	}
	r.methodCalls.WithLabelValues(methodName(method), callResult(result)).Inc()
}

// ObserveGRPC 记录一次 gRPC 调用的耗时。code 是 gRPC 状态码，
// 归一化成 ok / error 两类——具体码值基数虽小但没有分析价值，
// 真正的信号在 rpc_calls_total 的 result label 里。
func (r *Registry) ObserveGRPC(method string, code int, dur time.Duration) {
	if r == nil {
		return
	}
	class := "error"
	if code == 0 {
		class = "ok"
	}
	r.rpcDuration.WithLabelValues(methodName(method), class).Observe(dur.Seconds())
}

// methodName 把方法名归一化成固定枚举。
func methodName(m string) string {
	switch m {
	case "Acquire", "Renew", "Release", "Inspect", "List", "Sweep":
		return m
	default:
		// 自由文本的方法名不能进 label：扫描或拼错会直接增长基数。
		return "other"
	}
}

// callResult 把调用结果归一化成固定枚举。
func callResult(res string) string {
	switch res {
	case "ok", "busy", "not_found", "rate_limited", "error":
		return res
	default:
		return "error"
	}
}

// RouteLabel 把具体路径归一化成固定的 route 名。
func (r *Registry) RouteLabel(path string) string {
	if r != nil {
		r.mu.Lock()
		rules := r.routes
		r.mu.Unlock()
		for _, rule := range rules {
			if strings.HasPrefix(path, rule.prefix) {
				return rule.label
			}
		}
	}
	// 未注册的路径全部归一类：扫描器用随机路径能把基数打爆。
	return "other"
}

// Middleware 记录 HTTP 层指标，包在业务 handler 外层。
//
// 顺序：本中间件在外，鉴权/限流在里。这样 401/429 也会被计入指标，
// 而不是"被拒绝的请求从指标里消失"——那正是最需要看到的那部分。
func (r *Registry) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		start := time.Now()
		if r != nil {
			r.inFlight.Inc()
			defer r.inFlight.Dec()
		}
		rec := &statusWriter{ResponseWriter: w}
		// 记录量小、影响面大的 panic：服务端不能因为一个坏请求整进程退出。
		defer func() {
			if p := recover(); p != nil {
				r.IncPanic()
				if rec.status == 0 {
					http.Error(rec, "internal server error", http.StatusInternalServerError)
				}
				return
			}
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			r.ObserveHTTP(req.Method, r.RouteLabel(req.URL.Path), status, time.Since(start))
		}()
		next.ServeHTTP(rec, req)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(p []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(p)
}

// Flush 透传，保证 SSE 等流式响应不被缓冲。
func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func statusClass(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case status >= 300:
		return "3xx"
	case status >= 200:
		return "2xx"
	case status >= 100:
		return "1xx"
	default:
		return strconv.Itoa(status)
	}
}

func rateLimitScope(scope string) string {
	switch scope {
	case "ip", "tenant", "owner":
		return scope
	default:
		return "ip"
	}
}
