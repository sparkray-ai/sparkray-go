package sparkray

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// -- Construction -------------------------------------------------------------

func TestNewRequiresAKeyAndHTTPS(t *testing.T) {
	t.Setenv("SPARKRAY_API_KEY", "")
	if _, err := New(Options{}); err == nil {
		t.Error("a client without a key was built")
	}
	t.Setenv("SPARKRAY_API_KEY", testKey)
	if _, err := New(Options{}); err != nil {
		t.Errorf("the key from the environment was not used: %v", err)
	}
	for _, base := range []string{"http://api.example.com", "not a url", "/relative"} {
		if _, err := New(Options{APIKey: testKey, BaseURL: base}); err == nil {
			t.Errorf("BaseURL %q was accepted", base)
		}
	}
	if _, err := New(Options{APIKey: testKey, BaseURL: "http://127.0.0.1:9"}); err != nil {
		t.Errorf("loopback HTTP was refused: %v", err)
	}
}

// 0.1 took the job-surface prefix as part of BaseURL; that form keeps working.
func TestBaseURLWithTheOldJobPrefixStillReachesBothSurfaces(t *testing.T) {
	api := newScriptedAPI(t, bare(200, taskJSON), okData(`{"balance":"1","available":"1","held":"0","currency":"USD"}`))
	client, err := New(Options{APIKey: testKey, BaseURL: api.server.URL + "/api/v1/"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := client.GetTask(context.Background(), "sr_1"); err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if _, err := client.GetBalance(context.Background()); err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	seen := api.requests()
	if seen[0].path() != "/v1/tasks/sr_1" || seen[1].path() != "/api/v1/chat/credit" {
		t.Errorf("paths = %s, %s", seen[0].path(), seen[1].path())
	}
}

func TestEveryRequestCarriesTheKeyAndAVersionedUserAgent(t *testing.T) {
	api := newScriptedAPI(t, bare(200, taskJSON))
	if _, err := api.client(t).GetTask(context.Background(), "sr_1"); err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	seen := api.only(t)
	if got := seen.header.Get("User-Agent"); got != "SparkRay-Go/"+Version || !strings.Contains(Version, ".") {
		t.Errorf("User-Agent = %q", got)
	}
	if got := seen.header.Get("Authorization"); got != "Bearer "+testKey {
		t.Errorf("Authorization = %q", got)
	}
}

// -- Creating tasks -------------------------------------------------------------

const acceptedJSON = `{"taskId":"sr_new","id":"sr_new","model":"m","state":"queued","estimatedCost":"0.050000000","createdAt":"2026-12-01T10:00:00Z"}`

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestCreateTaskUsesTheUnifiedEndpointWithAGeneratedKey(t *testing.T) {
	api := newScriptedAPI(t, bare(202, acceptedJSON))
	result, err := api.client(t).CreateTask(context.Background(), CreateTaskInput{
		Model: "m", CallBackURL: "https://hooks.example/sparkray",
	}, "")
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	seen := api.only(t)
	if seen.method != http.MethodPost || seen.path() != "/v1/tasks" {
		t.Errorf("request = %s %s", seen.method, seen.uri)
	}
	key := seen.header.Get("Idempotency-Key")
	if !uuidV4.MatchString(key) {
		t.Errorf("Idempotency-Key = %q, want a UUID v4", key)
	}
	if result.IdempotencyKey != key {
		t.Errorf("result key %q differs from the key sent, %q", result.IdempotencyKey, key)
	}
	body := seen.json(t)
	if fmt.Sprint(body) != "map[input:map[] model:m webhookUrl:https://hooks.example/sparkray]" {
		t.Errorf("body = %v", body)
	}
	if result.TaskID != "sr_new" || result.EstimatedCost != "0.050000000" || !result.InFlight() {
		t.Errorf("result = %+v", result)
	}
}

func TestCreateTaskSendsTheCallersKeyAndExpectedCost(t *testing.T) {
	api := newScriptedAPI(t, bare(202, acceptedJSON))
	_, err := api.client(t).CreateTask(context.Background(), CreateTaskInput{
		Model: "m", Input: map[string]any{"prompt": "a lighthouse"}, ExpectedCost: "0.05",
	}, "my-key-1")
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	seen := api.only(t)
	if seen.header.Get("Idempotency-Key") != "my-key-1" {
		t.Errorf("Idempotency-Key = %q", seen.header.Get("Idempotency-Key"))
	}
	if seen.json(t)["expectedCost"] != "0.05" {
		t.Errorf("body = %s", seen.body)
	}
}

func TestCreateTaskRefusesBadArgumentsBeforeSending(t *testing.T) {
	api := newScriptedAPI(t)
	client := api.client(t)
	cases := []struct {
		name  string
		input CreateTaskInput
		key   string
	}{
		{"no model", CreateTaskInput{}, ""},
		{"zero expected cost", CreateTaskInput{Model: "m", ExpectedCost: "0"}, ""},
		{"malformed expected cost", CreateTaskInput{Model: "m", ExpectedCost: "1e-3"}, ""},
		{"key too long", CreateTaskInput{Model: "m"}, strings.Repeat("k", 256)},
		{"key with a line break", CreateTaskInput{Model: "m"}, "a\nb"},
	}
	for _, tc := range cases {
		if _, err := client.CreateTask(context.Background(), tc.input, tc.key); err == nil {
			t.Errorf("%s: no error", tc.name)
		}
	}
	if len(api.requests()) != 0 {
		t.Errorf("requests were sent: %v", api.requests())
	}
}

// The duplicate-submit guarantee: an ambiguous failure is retried under the SAME key, so the server
// can answer with the original task instead of creating a second one.
func TestAnAmbiguousCreateIsRetriedWithTheSameKeyAndCreatesOnce(t *testing.T) {
	var mu sync.Mutex
	created := map[string]int{}
	var keys []string
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		key := r.Header.Get("Idempotency-Key")
		keys = append(keys, key)
		if _, ok := created[key]; !ok {
			created[key] = len(created) + 1
		}
		w.Header().Set("Content-Type", "application/json")
		if attempts == 1 {
			// The task was created, but the answer is lost behind a 503.
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"temporarily unavailable","type":"api_error","code":"unavailable","param":null}}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"taskId":"sr_%d","id":"sr_%d","model":"m","state":"queued","estimatedCost":"0.05","createdAt":"2026-12-01T10:00:00Z"}`,
			created[key], created[key])
	}))
	defer server.Close()
	client, _ := New(Options{APIKey: testKey, BaseURL: server.URL, Sleep: func(ctx context.Context, _ time.Duration) error { return ctx.Err() }})

	result, err := client.CreateTask(context.Background(), CreateTaskInput{Model: "m"}, "")
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if len(keys) != 2 || keys[0] != keys[1] || keys[0] == "" {
		t.Errorf("keys across attempts = %v, want the same key twice", keys)
	}
	if len(created) != 1 || result.TaskID != "sr_1" {
		t.Errorf("created %d tasks (%v), result %s; want exactly one", len(created), created, result.TaskID)
	}
}

func TestANetworkFailureOnCreateIsRetriedWithTheSameKey(t *testing.T) {
	var keys []string
	calls := 0
	client, _ := New(Options{
		APIKey: testKey, BaseURL: "https://api.example.invalid",
		Sleep: func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
		HTTPClient: doerFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			keys = append(keys, req.Header.Get("Idempotency-Key"))
			if calls == 1 {
				return nil, errors.New("connection reset by peer")
			}
			return &http.Response{StatusCode: 202, Header: http.Header{}, Body: bodyOf(acceptedJSON), Request: req}, nil
		}),
	})
	if _, err := client.CreateTask(context.Background(), CreateTaskInput{Model: "m"}, ""); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if len(keys) != 2 || keys[0] != keys[1] {
		t.Errorf("keys = %v", keys)
	}
}

// 402, 403, 404, 409 and the concurrency limit are answers, not blips: one request, no sleep.
func TestRejectionsAreNeverRetried(t *testing.T) {
	cases := []struct {
		name   string
		answer scripted
		want   error
	}{
		{"insufficient balance", v1Failed(402, "api_error", "task_creation_failed", "insufficient balance"), ErrInsufficientBalance},
		{"spend cap", v1Failed(402, "insufficient_quota", "spend_cap_exceeded", "key spend cap exceeded"), ErrSpendCapExceeded},
		{"model not allowed", v1Failed(403, "api_error", "task_creation_failed", "model not allowed for this API key"), ErrModelNotAllowed},
		{"balance too low", v1Failed(402, "insufficient_quota", "insufficient_balance", "Your balance is too low for this request."), ErrInsufficientBalance},
		{"model unavailable", v1Failed(403, "permission_error", "forbidden", "This model isn't available on this account."), ErrModelUnavailable},
		{"IP not allowed", v1Failed(403, "permission_error", "forbidden", "client IP not allowed for this API key"), ErrIPNotAllowed},
		{"missing capability", v1Failed(403, "permission_error", "forbidden", "operation not available to this API key"), ErrMissingCapability},
		{"price changed", v1Failed(409, "api_error", "task_creation_failed", "review the updated price"), ErrPriceChanged},
		{"idempotency conflict", v1Failed(409, "api_error", "task_creation_failed", "use a new idempotency key for a different request"), ErrIdempotencyConflict},
		{"too many active tasks", v1Failed(429, "api_error", "task_creation_failed", "too many active tasks, wait for a running task to finish"), ErrConcurrencyLimit},
		{"bad request", v1Failed(400, "invalid_request_error", "invalid_request", "model is required"), nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := newScriptedAPI(t, tc.answer)
			_, err := api.client(t).CreateTask(context.Background(), CreateTaskInput{Model: "m"}, "")
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("err = %T %v", err, err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("errors.Is(%v, %v) = false", err, tc.want)
			}
			if apiErr.RequestID != "req_v1" || apiErr.Type == "" || apiErr.ErrorCode == "" {
				t.Errorf("details lost: %+v", apiErr)
			}
			if len(api.requests()) != 1 || api.sleepCount() != 0 {
				t.Errorf("%d requests, %d sleeps; want 1 and 0", len(api.requests()), api.sleepCount())
			}
		})
	}
}

func TestRateLimitsAndServerErrorsAreRetriedAtMostTwice(t *testing.T) {
	api := newScriptedAPI(t,
		v1Failed(429, "rate_limit_error", "rate_limit_exceeded", "slow down"),
		v1Failed(500, "api_error", "invalid_response", "boom"),
		v1Failed(502, "api_error", "upstream_error", "bad gateway"),
	)
	_, err := api.client(t).GetTask(context.Background(), "sr_1")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 502 {
		t.Fatalf("err = %v", err)
	}
	if len(api.requests()) != 3 || api.sleepCount() != 2 {
		t.Errorf("%d requests, %d sleeps; want 3 and 2", len(api.requests()), api.sleepCount())
	}
}

func TestRetryAfterIsHonouredButNeverSleptPastAMinute(t *testing.T) {
	short := newScriptedAPI(t,
		scripted{status: 429, header: map[string]string{"Retry-After": "3"}, body: `{"error":{"message":"slow","type":"rate_limit_error","code":"rate_limit_exceeded"}}`},
		bare(200, taskJSON),
	)
	if _, err := short.client(t).GetTask(context.Background(), "sr_1"); err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if len(short.sleeps) != 1 || short.sleeps[0] < 3*time.Second || short.sleeps[0] > 3750*time.Millisecond {
		t.Errorf("sleeps = %v, want within [3s, 3.75s]", short.sleeps)
	}

	long := newScriptedAPI(t,
		scripted{status: 429, header: map[string]string{"Retry-After": "120"}, body: `{"error":{"message":"slow","type":"rate_limit_error","code":"rate_limit_exceeded"}}`},
	)
	_, err := long.client(t).GetTask(context.Background(), "sr_1")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.RetryAfter != 2*time.Minute || !errors.Is(err, ErrRateLimited) {
		t.Fatalf("err = %v", err)
	}
	if long.sleepCount() != 0 {
		t.Error("a two-minute Retry-After was slept through")
	}
}

func TestBackoffDoublesFromHalfASecondAndStopsAtEight(t *testing.T) {
	client, _ := New(Options{APIKey: testKey, Rand: func() float64 { return 0.5 }})
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second}
	for attempt, expected := range want {
		if got := client.backoff(attempt, 0); got != expected {
			t.Errorf("backoff(%d) = %v, want %v", attempt, got, expected)
		}
	}
	jittery, _ := New(Options{APIKey: testKey, Rand: func() float64 { return 1 }})
	if got := jittery.backoff(10, 0); got > maxRetryDelay {
		t.Errorf("jitter pushed the delay past the cap: %v", got)
	}
}

func TestMaxRetriesMinusOneDisablesRetries(t *testing.T) {
	api := newScriptedAPI(t, v1Failed(503, "api_error", "unavailable", "later"))
	client, _ := New(Options{APIKey: testKey, BaseURL: api.server.URL, MaxRetries: -1})
	if _, err := client.GetTask(context.Background(), "sr_1"); err == nil {
		t.Fatal("expected the 503")
	}
	if len(api.requests()) != 1 {
		t.Errorf("%d requests", len(api.requests()))
	}
}

func TestANonJSONGatewayPageBecomesATypedError(t *testing.T) {
	page := scripted{status: 502, header: map[string]string{"Content-Type": "text/html"}, body: "<html><body>Bad gateway</body></html>"}
	api := newScriptedAPI(t, page, page, page)
	_, err := api.client(t).GetBalance(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 502 || !strings.Contains(apiErr.Message, "Bad gateway") {
		t.Fatalf("err = %v", err)
	}
	if len(api.requests()) != 3 {
		t.Errorf("a 502 page was tried %d times, want 3", len(api.requests()))
	}
}

// Transport success is not call success: an envelope with a failure code on HTTP 200 is an error.
func TestAnEnvelopeFailureOnHTTP200IsAnError(t *testing.T) {
	api := newScriptedAPI(t, scripted{status: 200, body: `{"code":40201,"msg":"insufficient balance","request_id":"req_x"}`})
	_, err := api.client(t).GetBalance(context.Background())
	if !errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("err = %v", err)
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.RequestID != "req_x" {
		t.Errorf("request id = %q", apiErr.RequestID)
	}
}

func TestASuccessWithoutDataIsAnError(t *testing.T) {
	api := newScriptedAPI(t, scripted{status: 200, header: map[string]string{"X-Request-Id": "req_h"}, body: `{"code":200,"msg":"success"}`})
	_, err := api.client(t).GetBalance(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.RequestID != "req_h" {
		t.Fatalf("err = %v", err)
	}
}

// -- Reading and waiting -------------------------------------------------------

func TestGetTaskDecodesTheRecord(t *testing.T) {
	api := newScriptedAPI(t, bare(200, taskJSON))
	task, err := api.client(t).GetTask(context.Background(), "sr_1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if task.InFlight() || task.Err() != nil || !task.Settled || task.Cost != "0.040000000" {
		t.Errorf("task = %+v", task)
	}
	if task.Retention == nil || task.Retention.Source != "platform" || task.ContentState != ContentPresent {
		t.Errorf("retention = %+v, content %q", task.Retention, task.ContentState)
	}
	if ready := task.ReadyAssets(); len(ready) != 1 || ready[0].Key != "out_0" {
		t.Errorf("ready = %+v", ready)
	}
	if urls := task.Output.URLs(); len(urls) != 1 || urls[0] != "https://media.example/out_0.png" {
		t.Errorf("urls = %v", urls)
	}
	if path := api.only(t).path(); path != "/v1/tasks/sr_1" {
		t.Errorf("path = %s", path)
	}
}

func TestOutputURLsReadTheCommonResultShapes(t *testing.T) {
	cases := map[string][]string{
		`{"images":["https://a.example/1.png","https://a.example/2.png"]}`: {"https://a.example/1.png", "https://a.example/2.png"},
		`{"videos":[{"url":"https://a.example/v.mp4"}]}`:                   {"https://a.example/v.mp4"},
		`{"resultUrls":["https://a.example/r"],"text":"ignored"}`:          {"https://a.example/r"},
		`{"url":"https://not.a.list.example"}`:                             nil,
		`["https://top.level.array.example"]`:                              nil,
	}
	for raw, want := range cases {
		var output TaskOutput
		if err := json.Unmarshal([]byte(raw), &output); err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		if got := output.URLs(); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: URLs() = %v, want %v", raw, got, want)
		}
		again, _ := json.Marshal(output)
		if string(again) != raw {
			t.Errorf("the raw output did not round-trip: %s", again)
		}
	}
	var none *TaskOutput
	if none.URLs() != nil {
		t.Error("a nil output has URLs")
	}
}

func TestAFailedTaskExposesItsFailure(t *testing.T) {
	record := `{"taskId":"sr_9","model":"m","state":"failed","cost":"0","settled":true,"errorCode":"submission_rejected",
		"errorMessage":"rejected before running","createdAt":"2026-12-01T10:00:00Z","deadlineAt":"2026-12-01T10:20:00Z",
		"contentState":"present","retention":{"outputsExpireAt":"2026-12-08T10:00:00Z","promptsExpireAt":"2026-12-08T10:00:00Z","source":"platform"}}`
	var task Task
	if err := json.Unmarshal([]byte(record), &task); err != nil {
		t.Fatal(err)
	}
	err := task.Err()
	var failure *TaskFailedError
	if !errors.As(err, &failure) || !errors.Is(err, ErrTaskFailed) {
		t.Fatalf("err = %v", err)
	}
	if failure.TaskID() != "sr_9" || failure.ErrorCode() != ErrorCodeSubmissionRejected || !failure.Settled() ||
		failure.Cost() != "0" || failure.ErrorMessage() == "" || !strings.Contains(err.Error(), "submission_rejected") {
		t.Errorf("failure = %+v", failure)
	}
}

// pollingDoer answers every GET with the next record of a script and then repeats the last one.
func pollingDoer(records ...string) (HTTPDoer, *atomic.Int64) {
	var calls atomic.Int64
	return doerFunc(func(req *http.Request) (*http.Response, error) {
		n := int(calls.Add(1)) - 1
		if n >= len(records) {
			n = len(records) - 1
		}
		status := 200
		body := records[n]
		if strings.HasPrefix(body, "HTTP ") {
			status, _ = strconv.Atoi(body[5:8])
			body = body[9:]
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: bodyOf(body), Request: req}, nil
	}), &calls
}

func fastWait() WaitOptions {
	return WaitOptions{Timeout: 2 * time.Second, Interval: time.Millisecond, MaxInterval: time.Millisecond}
}

func TestWaitKeepsPollingThroughReviewAndTransientErrors(t *testing.T) {
	underReview := strings.Replace(runningTaskJSON("sr_r"), `"state":"running"`, `"state":"queued","errorCode":"review_pending"`, 1)
	doer, calls := pollingDoer(
		underReview,
		`HTTP 503 {"error":{"message":"task history temporarily unavailable","type":"api_error","code":"unavailable"}}`,
		runningTaskJSON("sr_r"),
		taskJSON,
	)
	client, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer, MaxRetries: -1})

	var review Task
	_ = json.Unmarshal([]byte(underReview), &review)
	if !review.UnderReview() || review.Err() != nil {
		t.Errorf("a task under review must read as in flight and not failed: %+v", review)
	}

	task, err := client.WaitForTerminal(context.Background(), "sr_r", fastWait())
	if err != nil {
		t.Fatalf("WaitForTerminal: %v", err)
	}
	if task.State != StateSucceeded || calls.Load() != 4 {
		t.Errorf("state %s after %d polls", task.State, calls.Load())
	}
}

func TestWaitReturnsAFailedTaskWithoutAnError(t *testing.T) {
	failedTask := strings.Replace(taskJSON, `"state":"succeeded"`, `"state":"expired"`, 1)
	doer, _ := pollingDoer(failedTask)
	client, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer})
	task, err := client.WaitForTerminal(context.Background(), "sr_1", fastWait())
	if err != nil || task.State != StateExpired || task.Err() == nil {
		t.Fatalf("task %+v, err %v", task, err)
	}
}

func TestWaitHoldsForPendingOutputsUnlessAskedNotTo(t *testing.T) {
	pending := strings.Replace(taskJSON, `"height":1024}`, `"height":1024,"pending":true}`, 1)
	doer, calls := pollingDoer(pending, taskJSON)
	client, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer})
	if _, err := client.WaitForTerminal(context.Background(), "sr_1", fastWait()); err != nil || calls.Load() != 2 {
		t.Fatalf("err %v after %d polls", err, calls.Load())
	}

	doer, calls = pollingDoer(pending)
	client, _ = New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer})
	opts := fastWait()
	opts.AcceptPendingAssets = true
	task, err := client.WaitForTerminal(context.Background(), "sr_1", opts)
	if err != nil || !task.HasPendingAssets() || calls.Load() != 1 {
		t.Fatalf("err %v, pending %v, polls %d", err, task.HasPendingAssets(), calls.Load())
	}
}

// With no timeout of its own, the wait ends at the task's deadlineAt plus the grace. A task whose
// deadline is long past therefore ends the wait quickly, and the error carries the task ID.
func TestTheDefaultWaitFollowsTheTasksDeadline(t *testing.T) {
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	record := strings.Replace(runningTaskJSON("sr_late"), `"deadlineAt":"2026-12-01T10:20:00Z"`, `"deadlineAt":"`+past+`"`, 1)
	doer, _ := pollingDoer(record)
	client, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer})

	started := time.Now()
	_, err := client.WaitForTerminal(context.Background(), "sr_late", WaitOptions{Interval: time.Millisecond, MaxInterval: 10 * time.Millisecond})
	var timeout *WaitTimeoutError
	if !errors.As(err, &timeout) || timeout.TaskID != "sr_late" || timeout.LastState != StateRunning {
		t.Fatalf("err = %v", err)
	}
	if !errors.Is(err, ErrWaitTimeout) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "do not resubmit") {
		t.Errorf("the timeout error lost its identity: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("the wait ignored the task deadline and ran %v", elapsed)
	}
}

// hangingDoer simulates a server that accepts a request and never answers.
type hangingDoer struct{ calls atomic.Int64 }

func (d *hangingDoer) Do(req *http.Request) (*http.Response, error) {
	d.calls.Add(1)
	<-req.Context().Done()
	return nil, req.Context().Err()
}

// One stalled poll is not a verdict; the error when the budget really runs out carries the task ID.
func TestWaitForTerminalKeepsPollingWhenOnePollTimesOut(t *testing.T) {
	doer := &hangingDoer{}
	client, _ := New(Options{
		APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer,
		RequestTimeout: 20 * time.Millisecond, MaxRetries: -1,
	})
	_, err := client.WaitForTerminal(context.Background(), "sr_abc", WaitOptions{
		Timeout: 400 * time.Millisecond, Interval: 5 * time.Millisecond, MaxInterval: 5 * time.Millisecond,
	})
	if polls := doer.calls.Load(); polls < 4 {
		t.Errorf("only %d polls: one timed-out poll ended the whole wait", polls)
	}
	var timeout *WaitTimeoutError
	if !errors.As(err, &timeout) || timeout.TaskID != "sr_abc" {
		t.Fatalf("err = %T %v", err, err)
	}
}

func TestWaitForTerminalStopsOnAnAnswerFromTheServer(t *testing.T) {
	doer, calls := pollingDoer(`HTTP 404 {"error":{"message":"task not found","type":"invalid_request_error","code":"not_found"}}`)
	client, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doer})
	_, err := client.WaitForTerminal(context.Background(), "sr_gone", fastWait())
	if !errors.Is(err, ErrNotFound) || calls.Load() != 1 {
		t.Fatalf("err %v after %d polls", err, calls.Load())
	}
}

func TestWaitForTerminalReturnsTheCallersOwnCancellation(t *testing.T) {
	client, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: &hangingDoer{}, MaxRetries: -1})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	_, err := client.WaitForTerminal(ctx, "sr_abc", WaitOptions{Timeout: 10 * time.Second})
	var timeout *WaitTimeoutError
	if !errors.Is(err, context.Canceled) || errors.As(err, &timeout) {
		t.Errorf("err = %v", err)
	}
}

func TestBlankIDsAreRefusedBeforeSending(t *testing.T) {
	api := newScriptedAPI(t)
	client := api.client(t)
	ctx := context.Background()
	checks := []error{}
	_, err := client.GetTask(ctx, " ")
	checks = append(checks, err)
	_, err = client.WaitForTerminal(ctx, "", WaitOptions{})
	checks = append(checks, err)
	_, err = client.PurgeTask(ctx, "")
	checks = append(checks, err)
	_, err = client.RetryTask(ctx, "", "")
	checks = append(checks, err)
	_, err = client.CreateDownloadURL(ctx, "", "")
	checks = append(checks, err)
	_, err = client.CommitUpload(ctx, "a\nb")
	checks = append(checks, err)
	_, err = client.GetModel(ctx, "a//b")
	checks = append(checks, err)
	_, err = client.Quote(ctx, CreateTaskInput{})
	checks = append(checks, err)
	_, err = client.ImportFile(ctx, "", "")
	checks = append(checks, err)
	for i, err := range checks {
		if err == nil {
			t.Errorf("check %d: no error", i)
		}
	}
	if len(api.requests()) != 0 {
		t.Errorf("requests were sent: %v", api.requests())
	}
}

// -- Listing -------------------------------------------------------------------

func listPage(ids []string, more bool, next string) scripted {
	records := make([]string, len(ids))
	for i, id := range ids {
		records[i] = runningTaskJSON(id)
	}
	return bare(200, fmt.Sprintf(`{"object":"list","data":[%s],"has_more":%v,"next_cursor":%q}`,
		strings.Join(records, ","), more, next))
}

func TestListTasksSendsEveryFilter(t *testing.T) {
	api := newScriptedAPI(t, listPage([]string{"sr_1"}, false, ""))
	list, err := api.client(t).ListTasks(context.Background(), ListTasksOptions{
		Limit: 10, Cursor: "c1", State: "succeeded,failed", Model: "m1,m2",
		From: "2026-12-01", To: "2026-12-02T00:00:00Z", ID: "sr_1", Query: "req_1",
	})
	if err != nil {
		t.Fatalf("ListTasks: %v", err)
	}
	seen := api.only(t)
	if seen.path() != "/v1/tasks" {
		t.Errorf("path = %s", seen.path())
	}
	want := "cursor=c1&from=2026-12-01&id=sr_1&limit=10&model=m1%2Cm2&q=req_1&state=succeeded%2Cfailed&to=2026-12-02T00%3A00%3A00Z"
	if got := seen.query().Encode(); got != want {
		t.Errorf("query = %s\n want   %s", got, want)
	}
	if list.Object != "list" || len(list.Data) != 1 || list.HasMore || list.NextCursor != "" {
		t.Errorf("list = %+v", list)
	}
	if _, err := api.client(t).ListTasks(context.Background(), ListTasksOptions{Limit: -1}); err == nil {
		t.Error("a negative limit was sent")
	}
}

func TestAnInvalidFilterIsReturnedWithItsReasonAndNotRetried(t *testing.T) {
	api := newScriptedAPI(t, failed(400, 400, `{"reason":"INVALID_FILTER"}`, nil))
	_, err := api.client(t).ListTasks(context.Background(), ListTasksOptions{From: "yesterday"})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Reason != ReasonInvalidFilter || apiErr.Code != 400 {
		t.Fatalf("err = %v", err)
	}
	if len(api.requests()) != 1 {
		t.Errorf("%d requests", len(api.requests()))
	}
}

func TestEachTaskFollowsTheCursorAndRepeatsTheFilters(t *testing.T) {
	api := newScriptedAPI(t,
		listPage([]string{"sr_1", "sr_2"}, true, "c2"),
		listPage([]string{"sr_3"}, false, ""),
	)
	var ids []string
	err := api.client(t).EachTask(context.Background(), ListTasksOptions{State: "succeeded"}, func(task Task) bool {
		ids = append(ids, task.TaskID)
		return true
	})
	if err != nil || strings.Join(ids, ",") != "sr_1,sr_2,sr_3" {
		t.Fatalf("ids %v, err %v", ids, err)
	}
	seen := api.requests()
	if seen[1].query().Get("cursor") != "c2" || seen[1].query().Get("state") != "succeeded" {
		t.Errorf("second page query = %s", seen[1].query().Encode())
	}
}

func TestTasksIteratorStopsEarlyAndReportsAFailedPage(t *testing.T) {
	api := newScriptedAPI(t, listPage([]string{"sr_1", "sr_2"}, true, "c2"))
	count := 0
	for task, err := range api.client(t).Tasks(context.Background(), ListTasksOptions{}) {
		if err != nil {
			t.Fatal(err)
		}
		count++
		if task.TaskID == "sr_1" {
			break
		}
	}
	if count != 1 || len(api.requests()) != 1 {
		t.Errorf("iterated %d, requests %d", count, len(api.requests()))
	}

	failing := newScriptedAPI(t, listPage([]string{"sr_1"}, true, "c2"), v1Failed(403, "permission_error", "forbidden", "this key lacks read_tasks"))
	var errs []error
	for _, err := range failing.client(t).Tasks(context.Background(), ListTasksOptions{}) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) != 1 || !errors.Is(errs[0], ErrMissingCapability) {
		t.Errorf("errs = %v", errs)
	}
}

func TestEachTaskRefusesACursorThatRepeats(t *testing.T) {
	api := newScriptedAPI(t, listPage([]string{"sr_1"}, true, "c2"), listPage([]string{"sr_2"}, true, "c2"))
	err := api.client(t).EachTask(context.Background(), ListTasksOptions{}, func(Task) bool { return true })
	if err == nil || !strings.Contains(err.Error(), "cursor") {
		t.Fatalf("err = %v", err)
	}
	if api.client(t).EachTask(context.Background(), ListTasksOptions{}, nil) == nil {
		t.Error("a nil callback was accepted")
	}
}

// -- Purge and retry ----------------------------------------------------------------

func TestPurgeTaskDeletesTheContentOnTheUnifiedSurface(t *testing.T) {
	api := newScriptedAPI(t,
		v1Failed(503, "invalid_request_error", "purge_failed", "temporarily unavailable"),
		bare(200, `{"taskId":"sr_1","contentState":"purged","contentRemovedBy":"user","purgedAt":"2026-12-01T11:00:00Z","billingRetained":true,"mediaDeletionPending":true}`),
	)
	result, err := api.client(t).PurgeTask(context.Background(), "sr_1")
	if err != nil {
		t.Fatalf("PurgeTask: %v", err)
	}
	seen := api.requests()
	if len(seen) != 2 || seen[1].method != http.MethodDelete || seen[1].path() != "/v1/tasks/sr_1/content" {
		t.Errorf("requests = %v", seen)
	}
	if result.ContentState != ContentPurged || !result.BillingRetained || !result.MediaDeletionPending || result.PurgedAt == nil {
		t.Errorf("result = %+v", result)
	}

	busy := newScriptedAPI(t, v1Failed(409, "invalid_request_error", "purge_failed", "task is still running"))
	if _, err := busy.client(t).PurgeTask(context.Background(), "sr_1"); err == nil || len(busy.requests()) != 1 {
		t.Errorf("a 409 purge was retried or accepted: %v", err)
	}
}

func TestRetryTaskSendsAKeyAndTheOptionalExpectedCost(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"taskId":"sr_2","sourceTaskId":"sr_1","state":"queued","estimatedCost":"0.05"}`))
	result, err := api.client(t).RetryTaskWith(context.Background(), "sr_1", RetryOptions{ExpectedCost: "0.05"})
	if err != nil {
		t.Fatalf("RetryTaskWith: %v", err)
	}
	seen := api.only(t)
	if seen.path() != "/api/v1/jobs/retry" || fmt.Sprint(seen.json(t)) != "map[expectedCost:0.05 taskId:sr_1]" {
		t.Errorf("request = %s %s", seen.uri, seen.body)
	}
	if !uuidV4.MatchString(seen.header.Get("Idempotency-Key")) || result.IdempotencyKey != seen.header.Get("Idempotency-Key") {
		t.Errorf("key = %q", seen.header.Get("Idempotency-Key"))
	}
	if result.TaskID != "sr_2" || result.SourceTaskID != "sr_1" {
		t.Errorf("result = %+v", result)
	}

	client := newScriptedAPI(t).client(t)
	if _, err := client.RetryTask(context.Background(), "sr_1", strings.Repeat("k", 201)); err == nil {
		t.Error("a 201-character retry key was accepted")
	}
	if _, err := client.RetryTaskWith(context.Background(), "sr_1", RetryOptions{ExpectedCost: "-1"}); err == nil {
		t.Error("a negative expectedCost was accepted")
	}
}

func TestARetryThatCannotRunCarriesItsReason(t *testing.T) {
	api := newScriptedAPI(t, failed(409, 409, `{"reason":"RETRY_UNAVAILABLE"}`, nil))
	_, err := api.client(t).RetryTask(context.Background(), "sr_1", "k")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Reason != ReasonRetryUnavailable || errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("err = %v", err)
	}
	if len(api.requests()) != 1 {
		t.Error("a 409 retry was resent")
	}
}

// -- Account ------------------------------------------------------------------------

func TestGetBalance(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"balance":"12.500000000","available":"12.500000000","held":"0.250000000","currency":"USD"}`))
	balance, err := api.client(t).GetBalance(context.Background())
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	if balance.Available != "12.500000000" || balance.Balance != balance.Available || balance.Held != "0.250000000" || balance.Currency != "USD" {
		t.Errorf("balance = %+v", balance)
	}
	if path := api.only(t).path(); path != "/api/v1/chat/credit" {
		t.Errorf("path = %s", path)
	}
}

func TestAMissingCapabilityIsNotABalanceProblem(t *testing.T) {
	api := newScriptedAPI(t, failed(403, 403, "", nil))
	_, err := api.client(t).GetBalance(context.Background())
	if !errors.Is(err, ErrMissingCapability) || !errors.Is(err, ErrPermission) || errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("err = %v", err)
	}
}

func TestGetUsage(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"from":"2026-11-01","to":"2026-11-30","timeZone":"UTC","totalCalls":3,"totalSpend":"0.12",
		"pendingCalls":1,"heldUsd":"0.04",
		"days":[{"day":"2026-11-02","calls":3,"succeeded":2,"failed":1,"spend":"0.12"}],
		"models":[{"model":"m","lastUsedAt":"2026-11-02T10:00:00Z","calls":3,"succeeded":2,"failed":1,"spend":"0.12"}],
		"origins":[{"origin":"api","calls":3,"succeeded":2,"failed":1,"spend":"0.12"}],
		"keys":[{"apiKeyId":"key_1","calls":3,"succeeded":2,"failed":1,"spend":"0.12"}]}`))
	report, err := api.client(t).GetUsage(context.Background(), UsageOptions{From: "2026-11-01", To: "2026-11-30", Model: "m", State: "succeeded", Origin: "api"})
	if err != nil {
		t.Fatalf("GetUsage: %v", err)
	}
	seen := api.only(t)
	if seen.path() != "/api/v1/usage" || seen.query().Encode() != "from=2026-11-01&model=m&origin=api&state=succeeded&to=2026-11-30" {
		t.Errorf("request = %s", seen.uri)
	}
	if report.TotalSpend != "0.12" || report.PendingCalls != 1 || report.HeldUSD != "0.04" || report.TimeZone != "UTC" ||
		report.Days[0].Spend != "0.12" || report.Models[0].LastUsedAt == nil || report.Origins[0].Origin != "api" ||
		report.Keys[0].APIKeyID != "key_1" || report.Keys[0].Calls != 3 {
		t.Errorf("report = %+v", report)
	}
}

// -- Models -------------------------------------------------------------------------

func TestModelReadsUseTheRightSurfaces(t *testing.T) {
	api := newScriptedAPI(t,
		okData(`{"total":1,"items":[{"model":"pub/model v1/text-to-image","pricing":[{"unit":"per_image","price":"0.04","currency":"USD"}]}]}`),
		okData(`{"model":"pub/model v1/text-to-image","inputSchema":{"type":"object"}}`),
		bare(200, `{"object":"list","data":[{"id":"pub/model-v1/text-to-image","object":"model","created":1765000000,"owned_by":"pub"}]}`),
	)
	client := api.client(t)
	ctx := context.Background()
	list, err := client.ListModels(ctx, ListModelsOptions{Modality: "image", IncludeSchema: true})
	if err != nil || list.Items[0].Pricing[0].Price != "0.04" {
		t.Fatalf("ListModels: %+v, %v", list, err)
	}
	model, err := client.GetModel(ctx, "pub/model v1/text-to-image")
	if err != nil || string(model.InputSchema) != `{"type":"object"}` {
		t.Fatalf("GetModel: %+v, %v", model, err)
	}
	ids, err := client.ListModelIDs(ctx)
	if err != nil || ids.Data[0].ID != "pub/model-v1/text-to-image" || ids.Data[0].OwnedBy != "pub" {
		t.Fatalf("ListModelIDs: %+v, %v", ids, err)
	}
	seen := api.requests()
	if seen[0].uri != "/api/v1/models?includeSchema=1&modality=image" {
		t.Errorf("list uri = %s", seen[0].uri)
	}
	// The slashes of the model ID stay path separators; each segment is escaped on its own.
	if seen[1].uri != "/api/v1/models/pub/model%20v1/text-to-image" {
		t.Errorf("model uri = %s", seen[1].uri)
	}
	if seen[2].uri != "/v1/models" {
		t.Errorf("ids uri = %s", seen[2].uri)
	}
}

// -- Uploads ------------------------------------------------------------------------

const (
	testUploadSignature  = "DEADBEEFcafef00d0123456789abcdef0123456789abcdef0123456789abcdef"
	testUploadCredential = "AKIAIOSFODNN7EXAMPLE%2F20260920%2Fauto%2Fs3%2Faws4_request"
)

// A failed upload must not print the object-storage write authorisation into its error, and it is
// restarted with a fresh ticket exactly once.
func TestUploadFailureKeepsThePresignedURLOutOfItsMessage(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()

	presigned := deadURL + "/sparkray-uploads/fil_abc123.png" +
		"?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=" + testUploadCredential +
		"&X-Amz-Date=20260920T000000Z&X-Amz-Expires=1200&X-Amz-SignedHeaders=host&X-Amz-Signature=" + testUploadSignature

	var tickets atomic.Int64
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tickets.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"code":200,"msg":"success","request_id":"req_1","data":{
			"fileId":"fil_abc123","key":"sparkray://f/fil_abc123","uploadUrl":%q,"method":"PUT",
			"headers":{"Content-Type":"image/png"},"expiresAt":"2030-01-01T00:00:00Z","maxBytes":10485760}}`, presigned)
	}))
	defer api.Close()
	client, _ := New(Options{APIKey: testKey, BaseURL: api.URL})

	_, err := client.Upload(context.Background(), []byte("not really a png"), "image/png")
	if err == nil {
		t.Fatal("uploading to a dead address should fail")
	}
	message := err.Error()
	for _, secret := range []string{testUploadSignature, testUploadCredential, "X-Amz-Signature", "X-Amz-Credential", presigned} {
		if strings.Contains(message, secret) {
			t.Errorf("the upload error leaks %q.\n  message: %s", secret, message)
		}
	}
	if !strings.Contains(message, "uploading to object storage") || !strings.Contains(message, "connection refused") {
		t.Errorf("the upload error stopped saying what failed and why: %s", message)
	}
	if errors.Unwrap(err) == nil {
		t.Error("the upload error has no cause left in its chain")
	}
	if got := tickets.Load(); got != 2 {
		t.Errorf("tickets requested = %d, want 2 (one restart after a network failure)", got)
	}
}

func TestRedactedUploadErrorStillReportsATimeout(t *testing.T) {
	signed := "https://storage.example/put?X-Amz-Signature=" + testUploadSignature
	wrapped := withoutSignedURL(&urlErrorStub{op: "Put", url: signed, err: context.DeadlineExceeded}, signed)
	if !errors.Is(wrapped, context.DeadlineExceeded) || strings.Contains(wrapped.Error(), testUploadSignature) {
		t.Errorf("wrapped = %v", wrapped)
	}
	if withoutSignedURL(nil, signed) != nil || stripLiteral("x", "") != "x" {
		t.Error("the nil cases changed")
	}
}

type urlErrorStub struct {
	op  string
	url string
	err error
}

func (e *urlErrorStub) Error() string {
	return e.op + " " + strconv.Quote(e.url) + ": " + e.err.Error()
}
func (e *urlErrorStub) Unwrap() error { return e.err }

// uploadAPI serves the whole upload flow: a ticket pointing back at itself, the storage PUT, the
// commit, and optionally the save to the library.
type uploadAPI struct {
	server      *httptest.Server
	mu          sync.Mutex
	routes      []string
	contentType string
	putLength   int64
	putChunked  bool
	putBytes    int
	putHeader   http.Header
	saved       map[string]any
	failPut     bool
}

func newUploadAPI(t *testing.T, failPut bool) *uploadAPI {
	t.Helper()
	api := &uploadAPI{failPut: failPut}
	api.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		api.mu.Lock()
		defer api.mu.Unlock()
		api.routes = append(api.routes, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "POST /api/v1/common/upload-url":
			var ticket struct {
				ContentType string `json:"contentType"`
				Bytes       int64  `json:"bytes"`
			}
			_ = json.Unmarshal(raw, &ticket)
			api.contentType = ticket.ContentType
			fmt.Fprintf(w, `{"code":200,"msg":"success","request_id":"r","data":{"fileId":"fil_9",
				"key":"sparkray://f/fil_9","uploadUrl":"%s/storage/fil_9?X-Amz-Signature=abc","method":"PUT",
				"headers":{"Content-Type":%q,"Content-Length":"%d"},"expiresAt":"2030-01-01T00:00:00Z",
				"maxBytes":104857600}}`, api.server.URL, ticket.ContentType, ticket.Bytes)
		case "PUT /storage/fil_9":
			api.putLength = r.ContentLength
			api.putChunked = len(r.TransferEncoding) > 0
			api.putBytes = len(raw)
			api.putHeader = r.Header.Clone()
			if api.failPut {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "POST /api/v1/files/fil_9/commit":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success","request_id":"r","data":{"fileId":"fil_9",
				"status":"ready","bytes":5,"contentType":"image/png","sha256":"` + strings.Repeat("a", 64) + `",
				"uri":"sparkray://f/fil_9","expiresAt":"2030-01-01T00:00:00Z"}}`))
		case "POST /api/v1/assets":
			_ = json.Unmarshal(raw, &api.saved)
			_, _ = w.Write([]byte(`{"code":200,"msg":"success","request_id":"r","data":` + assetJSON + `}`))
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusTeapot)
		}
	}))
	t.Cleanup(api.server.Close)
	return api
}

func (a *uploadAPI) client(t *testing.T) *Client {
	t.Helper()
	client, err := New(Options{APIKey: testKey, BaseURL: a.server.URL, MaxRetries: -1})
	if err != nil {
		t.Fatalf("build a client: %v", err)
	}
	return client
}

func TestUploadPutsTheBytesWithoutTheAPIKeyAndCommits(t *testing.T) {
	api := newUploadAPI(t, false)
	file, err := api.client(t).Upload(context.Background(), []byte("bytes"), "image/png")
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if file.URI != "sparkray://f/fil_9" || file.Status != "ready" {
		t.Errorf("file = %+v", file)
	}
	want := "POST /api/v1/common/upload-url,PUT /storage/fil_9,POST /api/v1/files/fil_9/commit"
	if got := strings.Join(api.routes, ","); got != want {
		t.Errorf("routes = %s", got)
	}
	if api.putHeader.Get("Authorization") != "" || api.putHeader.Get("Content-Type") != "image/png" {
		t.Errorf("PUT headers = %v", api.putHeader)
	}
}

func TestARefusedPutIsNotRestarted(t *testing.T) {
	api := newUploadAPI(t, true)
	_, err := api.client(t).Upload(context.Background(), []byte("bytes"), "image/png")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("err = %v", err)
	}
	if len(api.routes) != 2 {
		t.Errorf("routes = %v", api.routes)
	}
}

// Large files are streamed with a declared length rather than sent chunked, which presigned PUTs
// refuse.
func TestUploadFileStreamsWithADeclaredLength(t *testing.T) {
	api := newUploadAPI(t, false)
	contents := strings.Repeat("w", 4096)
	path := writeTemp(t, "style.SAFETENSORS", contents)
	if _, err := api.client(t).UploadFile(context.Background(), path, ""); err != nil {
		t.Fatalf("upload: %v", err)
	}
	if api.contentType != "application/octet-stream" {
		t.Errorf("content type = %q", api.contentType)
	}
	if api.putLength != int64(len(contents)) || api.putChunked || api.putBytes != len(contents) {
		t.Errorf("PUT length %d, chunked %v, received %d bytes", api.putLength, api.putChunked, api.putBytes)
	}
}

func TestUploadFileInfersCommonTypesAndRefusesGuessesItShouldNotMake(t *testing.T) {
	for name, want := range map[string]string{
		"photo.JPG": "image/jpeg", "clip.mp4": "video/mp4", "brief.pdf": "application/pdf", "notes.md": "text/markdown",
	} {
		api := newUploadAPI(t, false)
		if _, err := api.client(t).UploadFile(context.Background(), writeTemp(t, name, "data"), ""); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if api.contentType != want {
			t.Errorf("%s: content type %q, want %q", name, api.contentType, want)
		}
	}

	// ".key" is how PEM private keys are usually named; it is never guessed.
	api := newUploadAPI(t, false)
	client := api.client(t)
	key := writeTemp(t, "server.key", "-----BEGIN PRIVATE KEY-----\nnot real\n")
	if _, err := client.UploadFile(context.Background(), key, ""); err == nil || !strings.Contains(err.Error(), "cannot infer") {
		t.Errorf("a .key file was uploaded on a guess: %v", err)
	}
	if _, err := client.UploadFile(context.Background(), writeTemp(t, "empty.png", ""), ""); err == nil {
		t.Error("an empty file was uploaded")
	}
	if _, err := client.UploadFile(context.Background(), t.TempDir(), "image/png"); err == nil {
		t.Error("a directory was uploaded")
	}
	if _, err := client.UploadFile(context.Background(), "/does/not/exist.png", ""); err == nil {
		t.Error("a missing file was uploaded")
	}
	if _, err := client.Upload(context.Background(), nil, "image/png"); err == nil {
		t.Error("empty bytes were uploaded")
	}
	if _, err := client.CreateUploadURL(context.Background(), "", 5); err == nil {
		t.Error("an empty content type was sent")
	}
	if _, err := client.CreateUploadURL(context.Background(), "image/png", 0); err == nil {
		t.Error("a zero size was sent")
	}
	if len(api.routes) != 0 {
		t.Errorf("requests reached the API: %v", api.routes)
	}

	// The server takes any content type; an explicit one is sent as given.
	explicit := newUploadAPI(t, false)
	if _, err := explicit.client(t).UploadFile(context.Background(), key, "application/x-pem-file"); err != nil || explicit.contentType != "application/x-pem-file" {
		t.Errorf("explicit type: %q, %v", explicit.contentType, err)
	}
}

func TestImportFileSendsTheURLAndOptionalTokenAndIsNotRetried(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"fileId":"fil_7","status":"ready","bytes":10,"contentType":"application/octet-stream",
		"sha256":"aa","uri":"sparkray://f/fil_7","expiresAt":"2030-01-01T00:00:00Z"}`), failed(502, 503, "", nil))
	client := api.client(t)
	file, err := client.ImportFile(context.Background(), "https://huggingface.co/org/repo/resolve/main/w.safetensors", "hf_test_0000")
	if err != nil || file.URI != "sparkray://f/fil_7" {
		t.Fatalf("ImportFile: %+v, %v", file, err)
	}
	if body := api.requests()[0].json(t); body["token"] != "hf_test_0000" || api.requests()[0].path() != "/api/v1/files/import" {
		t.Errorf("request = %v", body)
	}
	if _, err := client.ImportFile(context.Background(), "https://example.com/w.safetensors", ""); err == nil {
		t.Fatal("the 502 was not returned")
	}
	if len(api.requests()) != 2 || strings.Contains(api.requests()[1].body, "token") {
		t.Errorf("requests = %v", api.requests())
	}
}

func TestCreateDownloadURL(t *testing.T) {
	api := newScriptedAPI(t,
		okData(`{"key":"out_0","url":"https://media.example/out_0.png?sig=x","expiresAt":"2030-01-01T00:00:00Z"}`),
		failed(410, 410, `{"reason":"ASSET_UNAVAILABLE"}`, nil),
	)
	client := api.client(t)
	ticket, err := client.CreateDownloadURL(context.Background(), "sr_1", "out_0")
	if err != nil || ticket.Key != "out_0" {
		t.Fatalf("CreateDownloadURL: %+v, %v", ticket, err)
	}
	if fmt.Sprint(api.requests()[0].json(t)) != "map[key:out_0 taskId:sr_1]" {
		t.Errorf("body = %s", api.requests()[0].body)
	}
	_, err = client.CreateDownloadURL(context.Background(), "sr_1", "")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 410 || apiErr.Reason != ReasonAssetUnavailable {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(api.requests()[1].body, "key") {
		t.Errorf("an empty key was sent: %s", api.requests()[1].body)
	}
}

func TestNewIdempotencyKeyIsAUUIDv4(t *testing.T) {
	a, err := NewIdempotencyKey()
	b, _ := NewIdempotencyKey()
	if err != nil || !uuidV4.MatchString(a) || a == b {
		t.Errorf("keys %q %q, err %v", a, b, err)
	}
}

// -- Small helpers ------------------------------------------------------------------

func TestNumberAcceptsNumbersStringsAndNull(t *testing.T) {
	var quote Quote
	if err := json.Unmarshal([]byte(`{"quantity":5,"unitPrice":"0.01","unitAmount":null}`), &quote); err != nil {
		t.Fatal(err)
	}
	if quote.Quantity != "5" || quote.UnitPrice != "0.01" || quote.UnitAmount != "" {
		t.Errorf("quote = %+v", quote)
	}
	if err := json.Unmarshal([]byte(`{"quantity":true}`), &quote); err == nil {
		t.Error("a boolean quantity was accepted")
	}
	if err := json.Unmarshal([]byte(`{"quantity":"x\q"}`), &quote); err == nil {
		t.Error("a broken string was accepted")
	}
}

func TestParseRetryAfterReadsSecondsAndDates(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	cases := map[string]time.Duration{
		"":                              0,
		"0":                             0,
		"-5":                            0,
		"7":                             7 * time.Second,
		"Sat, 12 Dec 2026 10:00:30 GMT": 30 * time.Second,
		"Sat, 12 Dec 2026 09:00:00 GMT": 0,
		"soon":                          0,
	}
	for value, want := range cases {
		if got := parseRetryAfter(value, now); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", value, got, want)
		}
	}
}

func TestSnippetAndReasonEdgeCases(t *testing.T) {
	if got := snippet(nil); got != "(empty body)" {
		t.Errorf("snippet(nil) = %q", got)
	}
	if got := snippet([]byte(strings.Repeat("é", 1000))); len([]rune(got)) != 201 || !strings.HasSuffix(got, "…") {
		t.Errorf("a long body was not cut by character: %d runes", len([]rune(got)))
	}
	for raw, want := range map[string]string{
		``: "", `null`: "", `{"reason":5}`: "", `{"reason":"FUTURE_REASON"}`: "FUTURE_REASON", `[1]`: "",
	} {
		if got := failureReason(json.RawMessage(raw)); got != want {
			t.Errorf("failureReason(%s) = %q", raw, got)
		}
	}
	var empty TaskOutput
	if raw, err := json.Marshal(empty); err != nil || string(raw) != "{}" {
		t.Errorf("an empty output marshals to %s, %v", raw, err)
	}
}

func TestATransportFailureOnAReadIsRetriedThenReported(t *testing.T) {
	calls := 0
	client, _ := New(Options{
		APIKey: testKey, BaseURL: "https://api.example.invalid",
		Sleep: func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
		HTTPClient: doerFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return nil, errors.New("connection refused")
		}),
	})
	_, err := client.ListModelIDs(context.Background())
	var transport *transportError
	if !errors.As(err, &transport) || calls != 3 {
		t.Fatalf("err %v after %d calls", err, calls)
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestDefaultHTTPClientConfiguresPooledTransport(t *testing.T) {
	first, err := New(Options{APIKey: testKey})
	if err != nil {
		t.Fatalf("New(first): %v", err)
	}
	second, err := New(Options{APIKey: testKey})
	if err != nil {
		t.Fatalf("New(second): %v", err)
	}
	hc1, ok := first.httpClient.(*http.Client)
	if !ok {
		t.Fatalf("httpClient = %T, want *http.Client", first.httpClient)
	}
	hc2, ok := second.httpClient.(*http.Client)
	if !ok {
		t.Fatalf("httpClient = %T, want *http.Client", second.httpClient)
	}
	tr1, ok := hc1.Transport.(*http.Transport)
	if !ok || tr1 == nil {
		t.Fatalf("Transport = %T, want non-nil *http.Transport", hc1.Transport)
	}
	tr2, ok := hc2.Transport.(*http.Transport)
	if !ok || tr2 == nil {
		t.Fatalf("Transport = %T, want non-nil *http.Transport", hc2.Transport)
	}
	if tr1 != tr2 {
		t.Error("default clients did not share a single package-level *http.Transport")
	}
	if tr1.MaxIdleConnsPerHost != 64 || tr1.MaxIdleConns != 128 || tr1.IdleConnTimeout != 90*time.Second {
		t.Errorf("transport pool = (perHost=%d, total=%d, idle=%v), want (64, 128, 90s)",
			tr1.MaxIdleConnsPerHost, tr1.MaxIdleConns, tr1.IdleConnTimeout)
	}

	// If http.DefaultTransport is replaced by a custom RoundTripper, New must not bypass it.
	orig := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = orig })
	var invoked atomic.Bool
	http.DefaultTransport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		invoked.Store(true)
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       bodyOf(taskJSON),
			Request:    req,
		}, nil
	})
	customDefault, err := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid"})
	if err != nil {
		t.Fatalf("New(customDefault): %v", err)
	}
	if hc, ok := customDefault.httpClient.(*http.Client); !ok || hc.Transport != nil {
		t.Fatalf("expected &http.Client{Transport: nil} when DefaultTransport is custom, got %#v", customDefault.httpClient)
	}
	if _, err := customDefault.GetTask(context.Background(), "sr_1"); err != nil {
		t.Fatalf("GetTask via custom DefaultTransport: %v", err)
	}
	if !invoked.Load() {
		t.Error("custom http.DefaultTransport was bypassed")
	}
}

func TestWaitForTerminalHasZeroInnerRetryAmplification(t *testing.T) {
	api := newScriptedAPI(t,
		scripted{status: 429, body: `{"error":{"message":"slow down","type":"rate_limit_error","code":"rate_limit_exceeded"}}`},
		v1Failed(503, "api_error", "unavailable", "unavailable"),
		bare(200, taskJSON),
	)
	client, err := New(Options{
		APIKey:     testKey,
		BaseURL:    api.server.URL,
		MaxRetries: 2,
		Rand:       func() float64 { return 0.5 },
		Sleep: func(ctx context.Context, d time.Duration) error {
			api.mu.Lock()
			api.sleeps = append(api.sleeps, d)
			api.mu.Unlock()
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	task, err := client.WaitForTerminal(context.Background(), "sr_1", WaitOptions{Timeout: 5 * time.Minute})
	if err != nil || task.State != StateSucceeded {
		t.Fatalf("task=%+v err=%v", task, err)
	}
	if got := len(api.requests()); got != 3 {
		t.Errorf("requests = %d, want 3 (no inner 3x retry amplification)", got)
	}
	if got := len(api.sleeps); got != 2 {
		t.Errorf("sleeps = %d, want 2", got)
	}
}

func TestWaitForTerminalHonorsRetryAfterWithPositiveJitter(t *testing.T) {
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	httpDate := now.Add(40 * time.Second).UTC().Format(http.TimeFormat)
	api := newScriptedAPI(t,
		scripted{
			status: 429,
			header: map[string]string{"Retry-After": "120"},
			body:   `{"error":{"message":"slow down","type":"rate_limit_error","code":"rate_limit_exceeded"}}`,
		},
		scripted{
			status: 503,
			header: map[string]string{"Retry-After": httpDate},
			body:   `{"error":{"message":"unavailable","type":"api_error","code":"unavailable"}}`,
		},
		bare(200, taskJSON),
	)
	client, err := New(Options{
		APIKey:     testKey,
		BaseURL:    api.server.URL,
		MaxRetries: 2,
		Now:        func() time.Time { return now },
		Rand:       func() float64 { return 1.0 }, // +25% positive jitter
		Sleep: func(ctx context.Context, d time.Duration) error {
			api.mu.Lock()
			api.sleeps = append(api.sleeps, d)
			api.mu.Unlock()
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	task, err := client.WaitForTerminal(context.Background(), "sr_1", WaitOptions{Timeout: 10 * time.Minute})
	if err != nil || task.State != StateSucceeded {
		t.Fatalf("task=%+v err=%v", task, err)
	}
	if len(api.requests()) != 3 {
		t.Fatalf("requests = %d, want 3", len(api.requests()))
	}
	// 120s * 1.25 = 150s (never discarded to 5s!), 40s * 1.25 = 50s.
	if len(api.sleeps) != 2 || api.sleeps[0] != 150*time.Second || api.sleeps[1] != 50*time.Second {
		t.Errorf("sleeps = %v, want [150s 50s]", api.sleeps)
	}
}

func TestWaitForTerminalProgressiveBackoffJitterAndCustomIntervals(t *testing.T) {
	running := runningTaskJSON("sr_prog")
	answers := make([]scripted, 9)
	for i := 0; i < 8; i++ {
		answers[i] = bare(200, running)
	}
	answers[8] = bare(200, taskJSON)
	api := newScriptedAPI(t, answers...)
	client, _ := New(Options{
		APIKey:  testKey,
		BaseURL: api.server.URL,
		Rand:    func() float64 { return 0.5 },
		Sleep: func(ctx context.Context, d time.Duration) error {
			api.mu.Lock()
			api.sleeps = append(api.sleeps, d)
			api.mu.Unlock()
			return ctx.Err()
		},
	})
	if _, err := client.WaitForTerminal(context.Background(), "sr_prog", WaitOptions{Timeout: 10 * time.Minute}); err != nil {
		t.Fatalf("WaitForTerminal: %v", err)
	}
	want := []time.Duration{
		2 * time.Second,
		3 * time.Second,
		4500 * time.Millisecond,
		6750 * time.Millisecond,
		10125 * time.Millisecond,
		15187500 * time.Microsecond,
		20 * time.Second,
		20 * time.Second,
	}
	if len(api.sleeps) != len(want) {
		t.Fatalf("sleeps = %v, want %v", api.sleeps, want)
	}
	for i := range want {
		if api.sleeps[i] != want[i] {
			t.Errorf("sleep[%d] = %v, want %v", i, api.sleeps[i], want[i])
		}
	}

	// Non-clamped jitter at high attempt counts: Rand=0 -> 15s, Rand=1 -> 25s (never flat 20s).
	var lowLast, highLast time.Duration
	for _, tc := range []struct {
		r   float64
		out *time.Duration
	}{{0, &lowLast}, {1, &highLast}} {
		a := newScriptedAPI(t, answers...)
		c, _ := New(Options{
			APIKey:  testKey,
			BaseURL: a.server.URL,
			Rand:    func() float64 { return tc.r },
			Sleep: func(ctx context.Context, d time.Duration) error {
				*tc.out = d
				return ctx.Err()
			},
		})
		if _, err := c.WaitForTerminal(context.Background(), "sr_prog", WaitOptions{Timeout: 10 * time.Minute}); err != nil {
			t.Fatalf("WaitForTerminal(r=%v): %v", tc.r, err)
		}
	}
	if lowLast != 15*time.Second || highLast != 25*time.Second {
		t.Errorf("high-attempt jitter = [%v, %v], want [15s, 25s]", lowLast, highLast)
	}

	// Caller custom Interval and MaxInterval are strictly honored.
	customAPI := newScriptedAPI(t, bare(200, running), bare(200, running), bare(200, running), bare(200, taskJSON))
	customClient, _ := New(Options{
		APIKey:  testKey,
		BaseURL: customAPI.server.URL,
		Rand:    func() float64 { return 0.5 },
		Sleep: func(ctx context.Context, d time.Duration) error {
			customAPI.mu.Lock()
			customAPI.sleeps = append(customAPI.sleeps, d)
			customAPI.mu.Unlock()
			return ctx.Err()
		},
	})
	if _, err := customClient.WaitForTerminal(context.Background(), "sr_prog", WaitOptions{
		Timeout:     time.Minute,
		Interval:    500 * time.Millisecond,
		MaxInterval: 1000 * time.Millisecond,
	}); err != nil {
		t.Fatalf("custom WaitForTerminal: %v", err)
	}
	wantCustom := []time.Duration{500 * time.Millisecond, 750 * time.Millisecond, 1000 * time.Millisecond}
	if fmt.Sprint(customAPI.sleeps) != fmt.Sprint(wantCustom) {
		t.Errorf("custom sleeps = %v, want %v", customAPI.sleeps, wantCustom)
	}
}

func TestWaitForTerminalHonorsPollAfterHintHeader(t *testing.T) {
	running := runningTaskJSON("sr_hint")
	api := newScriptedAPI(t,
		scripted{status: 200, header: map[string]string{"X-SparkRay-Poll-After-Ms": "100"}, body: running},
		scripted{status: 200, header: map[string]string{"X-SparkRay-Poll-After-Ms": "8000"}, body: running},
		scripted{status: 200, header: map[string]string{"X-SparkRay-Poll-After-Ms": "99999"}, body: running},
		scripted{status: 200, header: map[string]string{"X-SparkRay-Poll-After-Ms": "bogus"}, body: running},
		bare(200, taskJSON),
	)
	client, _ := New(Options{
		APIKey:  testKey,
		BaseURL: api.server.URL,
		Rand:    func() float64 { return 1.0 }, // +15% on hint, +25% on fallback
		Sleep: func(ctx context.Context, d time.Duration) error {
			api.mu.Lock()
			api.sleeps = append(api.sleeps, d)
			api.mu.Unlock()
			return ctx.Err()
		},
	})
	if _, err := client.WaitForTerminal(context.Background(), "sr_hint", WaitOptions{Timeout: 10 * time.Minute}); err != nil {
		t.Fatalf("WaitForTerminal: %v", err)
	}
	want := []time.Duration{
		575 * time.Millisecond,     // 100ms clamped to 500ms * 1.15
		9200 * time.Millisecond,    // 8000ms * 1.15
		34500 * time.Millisecond,   // 99999ms clamped to 30000ms * 1.15
		8437500 * time.Microsecond, // fallback attempt 3: 6750ms * 1.25
	}
	if fmt.Sprint(api.sleeps) != fmt.Sprint(want) {
		t.Errorf("sleeps = %v, want %v", api.sleeps, want)
	}
}

func TestWaitForTerminalExplicitIntervalIgnoresPollHintButHonorsRetryAfter(t *testing.T) {
	running := runningTaskJSON("sr_exp")
	api := newScriptedAPI(t,
		scripted{status: 200, header: map[string]string{"X-SparkRay-Poll-After-Ms": "12000"}, body: running},
		scripted{
			status: 429,
			header: map[string]string{"Retry-After": "5"},
			body:   `{"error":{"message":"slow down","type":"rate_limit_error","code":"rate_limit_exceeded"}}`,
		},
		bare(200, taskJSON),
	)
	client, _ := New(Options{
		APIKey:  testKey,
		BaseURL: api.server.URL,
		Rand:    func() float64 { return 1.0 },
		Sleep: func(ctx context.Context, d time.Duration) error {
			api.mu.Lock()
			api.sleeps = append(api.sleeps, d)
			api.mu.Unlock()
			return ctx.Err()
		},
	})
	if _, err := client.WaitForTerminal(context.Background(), "sr_exp", WaitOptions{
		Timeout:     time.Minute,
		Interval:    500 * time.Millisecond,
		MaxInterval: 1000 * time.Millisecond,
	}); err != nil {
		t.Fatalf("WaitForTerminal: %v", err)
	}
	// Poll 1 ignores 12s hint: 500ms * 1.25 = 625ms. Poll 2 obeys 429 Retry-After: 5s * 1.25 = 6250ms.
	want := []time.Duration{625 * time.Millisecond, 6250 * time.Millisecond}
	if fmt.Sprint(api.sleeps) != fmt.Sprint(want) {
		t.Errorf("sleeps = %v, want %v", api.sleeps, want)
	}
}

func TestHugePollAfterAndRetryAfterValuesClampWithoutOverflow(t *testing.T) {
	if got := parsePollAfterMs("99999999999999999999"); got != maxPollAfterHint {
		t.Errorf("parsePollAfterMs(huge) = %v, want %v", got, maxPollAfterHint)
	}
	if got := parsePollAfterMs("1e30"); got != maxPollAfterHint {
		t.Errorf("parsePollAfterMs(1e30) = %v, want %v", got, maxPollAfterHint)
	}
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	maxRA := maxParsedRetryAfterSeconds * time.Second
	for _, huge := range []string{"99999999999999999999", "999999999999", "1e25"} {
		if got := parseRetryAfter(huge, now); got != maxRA {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", huge, got, maxRA)
		}
	}
}

func TestBaseURLRejectsCredentialsAndQueryWithoutEchoingThem(t *testing.T) {
	for _, base := range []string{
		"https://user:" + testKey + "@example.invalid",
		"https://example.invalid/?key=" + testKey,
		"https://example.invalid/#" + testKey,
		"invalid " + testKey,
	} {
		_, err := New(Options{APIKey: testKey, BaseURL: base})
		if err == nil || strings.Contains(err.Error(), testKey) {
			t.Fatal("expected a configuration error that omits the supplied URL")
		}
	}
}

func TestTaskIDStaysInOneSegmentUnderAProxyPrefix(t *testing.T) {
	api := newScriptedAPI(t, bare(200, taskJSON))
	client, err := New(Options{APIKey: testKey, BaseURL: api.server.URL + "/proxy/api/v1///"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetTask(context.Background(), "a/b ?%#"); err != nil {
		t.Fatal(err)
	}
	if got := api.only(t).uri; got != "/proxy/v1/tasks/a%2Fb%20%3F%25%23" {
		t.Errorf("unexpected task URI %q", got)
	}
}

func TestRetryTaskPreservesThePriceAndKeyAcrossThrottleAndGatewayErrors(t *testing.T) {
	api := newScriptedAPI(t,
		failed(429, 429, "", map[string]string{"Retry-After": "2"}),
		bare(502, "bad gateway"),
		okData(`{"taskId":"new","sourceTaskId":"old","state":"queued"}`),
	)
	client := api.client(t)
	client.rand = func() float64 { return 0.5 }
	task, err := client.RetryTaskWith(context.Background(), "old", RetryOptions{ExpectedCost: "0.030"})
	if err != nil {
		t.Fatal(err)
	}
	requests := api.requests()
	if len(requests) != 3 || !uuidV4.MatchString(task.IdempotencyKey) {
		t.Fatal("expected three attempts with a generated key")
	}
	for _, req := range requests {
		if req.header.Get("Idempotency-Key") != task.IdempotencyKey || req.body != requests[0].body ||
			req.json(t)["expectedCost"] != "0.030" || req.path() != "/api/v1/jobs/retry" {
			t.Fatal("a replay changed the idempotency key, cost or request")
		}
	}
	if len(api.sleeps) != 2 || api.sleeps[0] != 2250*time.Millisecond || api.sleeps[1] != time.Second {
		t.Errorf("backoff = %v", api.sleeps)
	}
}

func TestRetryAfterJitterMustFitTheRemainingDeadline(t *testing.T) {
	api := newScriptedAPI(t, failed(429, 429, "", map[string]string{"Retry-After": "10"}))
	client := api.client(t)
	client.rand = func() float64 { return 1 }
	ctx, cancel := context.WithTimeout(context.Background(), 11*time.Second)
	defer cancel()
	_, err := client.GetBalance(ctx)
	var refusal *APIError
	if !errors.As(err, &refusal) || refusal.Status != 429 || refusal.RetryAfter != 10*time.Second {
		t.Fatalf("lost the rate limit: %v", err)
	}
	if api.sleepCount() != 0 || len(api.requests()) != 1 {
		t.Fatal("a 12.5s jittered delay cannot fit an 11s deadline")
	}
}

func TestCancellationDuringCreateBackoffPreventsReplay(t *testing.T) {
	api := newScriptedAPI(t, v1Failed(503, "api_error", "unavailable", "later"))
	client := api.client(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	_, err := client.CreateTask(ctx, CreateTaskInput{Model: "m"}, "keep")
	if !errors.Is(err, context.Canceled) || api.only(t).header.Get("Idempotency-Key") != "keep" {
		t.Fatalf("expected the original cancellation, got %v", err)
	}
}

func TestAPIErrorsRedactEchoedAuthorizationInBothDialects(t *testing.T) {
	api := newScriptedAPI(t,
		v1Failed(401, "auth", "invalid_key", "denied Bearer "+testKey),
		bare(403, `{"code":403,"msg":"denied `+testKey+`","request_id":"`+testKey+`"}`),
		bare(400, "gateway denied "+testKey),
	)
	client := api.client(t)
	_, first := client.GetTask(context.Background(), "t")
	_, second := client.GetBalance(context.Background())
	_, third := client.GetTask(context.Background(), "t")
	for _, err := range []error{first, second, third} {
		var refusal *APIError
		if !errors.As(err, &refusal) || !strings.Contains(err.Error(), "denied") || strings.Contains(err.Error(), testKey) {
			t.Fatal("expected a typed, redacted API error retaining the rejection reason")
		}
	}
}

func TestTransportErrorsRedactHeadersAndPreserveTheirCause(t *testing.T) {
	cause := errors.New("transport rejected Bearer " + testKey)
	client, err := New(Options{
		APIKey:     testKey,
		MaxRetries: -1,
		HTTPClient: doerFunc(func(*http.Request) (*http.Response, error) { return nil, cause }),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, readErr := client.GetTask(context.Background(), "t")
	_, streamErr := client.Stream(context.Background(), streamInput)
	for _, failure := range []error{readErr, streamErr} {
		if !errors.Is(failure, cause) || strings.Contains(failure.Error(), testKey) {
			t.Fatal("transport failure lost its cause or included the key")
		}
	}
}
