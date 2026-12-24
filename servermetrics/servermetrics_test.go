package servermetrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMiddlewareRecordsRequests(t *testing.T) {
	reg := New("test_lock")
	reg.Route("/locks/", "/locks/{id}").Route("/locks", "/locks")
	handler := reg.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/locks/job-1/acquire", nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d", rec.Code)
	}

	got := testutil.ToFloat64(reg.requests.WithLabelValues("POST", "/locks/{id}", "4xx"))
	if got != 1 {
		t.Fatalf("http_requests_total = %v, want 1", got)
	}
	// 延迟直方图必须真的观测到一次。
	if n := testutil.CollectAndCount(reg.duration); n == 0 {
		t.Fatal("duration histogram has no series")
	}
}

func TestMiddlewareRecoversPanic(t *testing.T) {
	reg := New("test_lock")
	handler := reg.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/x", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic must yield 500, got %d", rec.Code)
	}
	if got := testutil.ToFloat64(reg.panics); got != 1 {
		t.Fatalf("panics_total = %v, want 1", got)
	}
}

func TestRouteLabelFallback(t *testing.T) {
	reg := New("test_lock")
	if got := reg.RouteLabel("/some/unregistered/path"); got != "other" {
		t.Fatalf("unregistered route = %q, want other", got)
	}
	reg.Route("/locks/", "/locks/{id}")
	if got := reg.RouteLabel("/locks/job-1"); got != "/locks/{id}" {
		t.Fatalf("specific route = %q", got)
	}
}

func TestRateLimitAndAuthCounters(t *testing.T) {
	reg := New("test_lock")
	reg.IncRateLimited("ip")
	reg.IncRateLimited("tenant")
	reg.IncRateLimited("bogus")
	if got := testutil.ToFloat64(reg.rateLimit.WithLabelValues("ip")); got != 2 {
		t.Fatalf("bogus scope must map to ip, got %v", got)
	}
	if got := testutil.ToFloat64(reg.rateLimit.WithLabelValues("tenant")); got != 1 {
		t.Fatalf("tenant rate limit = %v", got)
	}
	reg.IncAuthFailure()
	if got := testutil.ToFloat64(reg.authFail); got != 1 {
		t.Fatalf("auth failures = %v", got)
	}
}

func TestHandlerServesMetrics(t *testing.T) {
	reg := New("test_lock")
	reg.SetVersion("v1.2.3")
	// CounterVec 在没有任何 label 值出现前不会导出时序，先制造一次真实请求。
	reg.ObserveHTTP("GET", "/locks", http.StatusOK, time.Millisecond)
	reg.IncRateLimited("ip")
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"http_requests_total", "http_request_duration_seconds", "rate_limited_total"} {
		if !contains(body, want) {
			t.Fatalf("metrics body missing %q", want)
		}
	}
}

func TestObserveSweep(t *testing.T) {
	reg := New("test_lock")
	reg.ObserveSweep("manual", 5)
	reg.ObserveSweep("auto", 0)
	if got := testutil.ToFloat64(reg.sweepRun.WithLabelValues("manual")); got != 1 {
		t.Fatalf("manual sweeps = %v", got)
	}
	if got := testutil.ToFloat64(reg.sweepDone); got != 5 {
		t.Fatalf("sweep deleted = %v, want 5", got)
	}
}

func TestNilRegistryIsSafe(t *testing.T) {
	var reg *Registry
	reg.IncRateLimited("ip")
	reg.ObserveHTTP("GET", "/x", 200, time.Millisecond)
	reg.SetVersion("v")
	reg.ObserveSweep("auto", 1)
	if reg.RouteLabel("/x") != "other" {
		t.Fatal("nil registry route label")
	}
	handler := reg.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (len(sub) == 0 || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestGRPCMethodResultsAndDuration(t *testing.T) {
	reg := New("test_grpc")
	reg.IncMethodResult("Acquire", "ok")
	reg.IncMethodResult("Acquire", "busy")
	reg.IncMethodResult("Acquire", "rate_limited")
	// 未知方法与未知结果必须被归一化，不能变成新的 label 值。
	reg.IncMethodResult("WeirdMethod-12345", "some-random-text")
	reg.ObserveGRPC("Acquire", 0, 5*time.Millisecond)
	reg.ObserveGRPC("Acquire", 8, 50*time.Millisecond)

	if got := testutil.ToFloat64(reg.methodCalls.WithLabelValues("Acquire", "ok")); got != 1 {
		t.Fatalf("rpc_calls_total{Acquire,ok} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(reg.methodCalls.WithLabelValues("Acquire", "busy")); got != 1 {
		t.Fatalf("busy = %v", got)
	}
	if got := testutil.ToFloat64(reg.methodCalls.WithLabelValues("Acquire", "rate_limited")); got != 1 {
		t.Fatalf("rate_limited = %v", got)
	}
	if got := testutil.ToFloat64(reg.methodCalls.WithLabelValues("other", "error")); got != 1 {
		t.Fatalf("unknown method must collapse into other/error, got %v", got)
	}
	if n := testutil.CollectAndCount(reg.rpcDuration); n == 0 {
		t.Fatal("rpc duration histogram has no series")
	}

	// 指标能被 /metrics 导出，且方法名是固定枚举。
	body := renderMetrics(t, reg)
	for _, want := range []string{
		`rpc_calls_total{method="Acquire",result="rate_limited"} 1`,
		`rpc_duration_seconds_count{code="error",method="Acquire"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics body missing %q", want)
		}
	}
}

// renderMetrics 抓一次 /metrics 文本。
func renderMetrics(t *testing.T, reg *Registry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	return rec.Body.String()
}
