package sparkray

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// A paid call that fails must leave the caller enough to recover without paying again: the task ID
// once there is a task, and the idempotency key from the moment the create is sent.

// taskService is a small stateful double of the create and read endpoints: one task per idempotency
// key, and a 409 when a key comes back with a different body, as the server does.
type taskService struct {
	mu      sync.Mutex
	keys    []string
	tasks   map[string]string
	bodies  map[string]string
	create  func(w http.ResponseWriter, r *http.Request, attempt int) bool // true: already answered
	poll    func(w http.ResponseWriter)
	created int
}

func (s *taskService) start(t *testing.T, opts Options) *Client {
	t.Helper()
	s.tasks, s.bodies = map[string]string{}, map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v1/jobs/quote":
			_, _ = io.WriteString(w, `{"code":200,"msg":"success","data":{"model":"m","amountUsd":"0.050000000","currency":"USD"}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tasks":
			key := r.Header.Get("Idempotency-Key")
			s.mu.Lock()
			s.keys = append(s.keys, key)
			attempt := len(s.keys)
			id, known := s.tasks[key]
			if known && s.bodies[key] != string(raw) {
				s.mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":{"message":"use a new idempotency key for a different request","type":"invalid_request_error","code":"invalid_request"}}`)
				return
			}
			if !known {
				s.created++
				id = fmt.Sprintf("sr_%d", s.created)
				s.tasks[key], s.bodies[key] = id, string(raw)
			}
			create := s.create
			s.mu.Unlock()
			if create != nil && create(w, r, attempt) {
				return
			}
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprintf(w, `{"taskId":%q,"id":%q,"model":"m","state":"queued","estimatedCost":"0.050000000","createdAt":"2026-12-01T10:00:00Z"}`, id, id)
		default:
			if s.poll != nil {
				s.poll(w)
				return
			}
			_, _ = io.WriteString(w, runningTaskJSON(strings.TrimPrefix(r.URL.Path, "/v1/tasks/")))
		}
	}))
	t.Cleanup(server.Close)
	opts.APIKey, opts.BaseURL = testKey, server.URL
	client, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func (s *taskService) onlyKey(t *testing.T) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.keys) == 0 {
		t.Fatal("no create was sent")
	}
	for _, key := range s.keys {
		if key == "" || key != s.keys[0] {
			t.Fatalf("keys = %q, want one key", s.keys)
		}
	}
	return s.keys[0]
}

func answerError(status int, typ, code, message string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": message, "type": typ, "code": code}})
	}
}

// Whatever ends the wait of an accepted task, Run hands back its ID and key, and the cause is still
// recognisable.
func TestRunNamesTheTaskWhenTheWaitFails(t *testing.T) {
	fast := RunOptions{Wait: WaitOptions{Interval: time.Millisecond}}
	slow := RunOptions{Wait: WaitOptions{Interval: time.Minute}}
	cases := []struct {
		name string
		opts RunOptions
		poll func(http.ResponseWriter)
		ctx  func() (context.Context, context.CancelFunc)
		want func(error) bool
	}{
		{"deadline while polling", fast, nil, func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 150*time.Millisecond)
		}, func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }},
		{"deadline between polls", slow, nil, func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 150*time.Millisecond)
		}, func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }},
		{"cancel", slow, nil, func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(150*time.Millisecond, cancel)
			return ctx, cancel
		}, func(err error) bool {
			return errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
		}},
		{"403 on a key without read_tasks", fast,
			answerError(403, "permission_error", "forbidden", "operation not available to this API key"), nil,
			func(err error) bool {
				var apiErr *APIError
				return errors.As(err, &apiErr) && apiErr.Status == 403 && errors.Is(err, ErrMissingCapability)
			}},
		{"401 after the key was revoked", fast, answerError(401, "authentication_error", "invalid_api_key", "invalid API key"), nil,
			func(err error) bool { return errors.Is(err, ErrAuthentication) }},
		{"unreadable record", fast, func(w http.ResponseWriter) { _, _ = io.WriteString(w, `{"taskId":7}`) }, nil,
			func(err error) bool {
				var typeErr *json.UnmarshalTypeError
				return errors.As(err, &typeErr)
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			service := &taskService{poll: tc.poll}
			client := service.start(t, Options{})
			ctx, cancel := context.Background(), context.CancelFunc(func() {})
			if tc.ctx != nil {
				ctx, cancel = tc.ctx()
			}
			defer cancel()
			task, err := client.Run(ctx, guardInput, tc.opts)
			// A context deadline and the local wait bound can end the wait in the same instant, and
			// then either one may be reported. Both name the task.
			var waitErr *WaitError
			var timeout *WaitTimeoutError
			if tc.ctx != nil && errors.As(err, &timeout) {
				waitErr = &WaitError{TaskID: timeout.TaskID, IdempotencyKey: timeout.IdempotencyKey}
			} else if !errors.As(err, &waitErr) {
				t.Fatalf("err = %T %v", err, err)
			} else if !strings.Contains(err.Error(), "sr_1 was created and is billed normally") {
				t.Errorf("text = %q", err)
			}
			if waitErr.TaskID != "sr_1" || waitErr.IdempotencyKey != service.onlyKey(t) {
				t.Errorf("err = %+v", waitErr)
			}
			if !tc.want(err) {
				t.Errorf("the cause is not recognisable: %v", err)
			}
			if !strings.Contains(err.Error(), "do not resubmit") {
				t.Errorf("text = %q", err)
			}
			if task == nil || task.TaskID != "sr_1" || !task.InFlight() {
				t.Errorf("task = %+v", task)
			}
			if service.created != 1 {
				t.Errorf("%d tasks were created", service.created)
			}
		})
	}
}

func TestRunKeepsItsOwnErrorTypesAndAddsTheKey(t *testing.T) {
	service := &taskService{}
	task, err := service.start(t, Options{}).Run(context.Background(), guardInput,
		RunOptions{Wait: WaitOptions{Interval: time.Millisecond, Timeout: 100 * time.Millisecond}})
	timeout, ok := err.(*WaitTimeoutError)
	if !ok || !errors.Is(err, ErrWaitTimeout) || timeout.TaskID != "sr_1" || timeout.IdempotencyKey != service.onlyKey(t) {
		t.Fatalf("err = %T %v", err, err)
	}
	if task == nil || task.TaskID != "sr_1" || task.State != StateRunning {
		t.Errorf("task = %+v", task)
	}

	service = &taskService{poll: func(w http.ResponseWriter) {
		_, _ = io.WriteString(w, strings.Replace(taskJSON, `"state":"succeeded"`, `"state":"failed"`, 1))
	}}
	task, err = service.start(t, Options{}).Run(context.Background(), guardInput, RunOptions{IdempotencyKey: "order-7"})
	failed, ok := err.(*TaskFailedError)
	if !ok || failed.TaskID() != "sr_1" || failed.IdempotencyKey != "order-7" || task != failed.Task {
		t.Fatalf("task %+v, err %T %v", task, err, err)
	}
}

// Every failure after a create was sent carries the key; only an unclear one says the task may exist.
func TestAFailedCreateReportsItsKeyAndWhetherTheTaskMayExist(t *testing.T) {
	unavailable := v1Failed(503, "api_error", "task_creation_failed", "this model is temporarily unavailable; please retry shortly")
	// The server names the task before it knows whether it will be accepted, so a refusal can carry one.
	unavailable.header["X-SparkRay-Task-Id"] = "sr_rejected"
	slowDown := v1Failed(429, "rate_limit_error", "rate_limit_exceeded", "rate limit exceeded")
	slowDown.header["Retry-After"] = "120"
	poor := v1Failed(402, "insufficient_quota", "insufficient_balance", "Your balance is too low for this request.")
	page := func(status int) scripted {
		return scripted{status: status, body: "<html>gateway</html>", header: map[string]string{"Content-Type": "text/html"}}
	}
	lost := page(202)
	lost.header["X-SparkRay-Task-Id"] = "sr_lost"
	cases := []struct {
		name    string
		answers []scripted
		unknown bool
		taskID  string
		is      error
	}{
		{"402", []scripted{poor}, false, "", ErrInsufficientBalance},
		{"400", []scripted{v1Failed(400, "invalid_request_error", "invalid_request", "bad input")}, false, "", nil},
		{"429", []scripted{slowDown}, false, "", ErrRateLimited},
		{"403 page", []scripted{page(403)}, false, "", ErrPermission},
		{"408", []scripted{v1Failed(408, "api_error", "timeout", "request timeout")}, true, "", nil},
		{"503 to the limit", []scripted{unavailable, unavailable, unavailable}, true, "", nil},
		{"503 then 429", []scripted{unavailable, slowDown}, true, "", ErrRateLimited},
		{"503 then 402", []scripted{unavailable, poor}, true, "", ErrInsufficientBalance},
		{"2xx page", []scripted{page(200)}, true, "", nil},
		{"2xx page with a task ID", []scripted{lost}, true, "sr_lost", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := newScriptedAPI(t, tc.answers...)
			_, err := api.client(t).CreateTask(context.Background(), CreateTaskInput{Model: "m", ExpectedCost: "0.05"}, "")
			var failure *CreateError
			if !errors.As(err, &failure) {
				t.Fatalf("err = %T %v", err, err)
			}
			for _, seen := range api.requests() {
				if key := seen.header.Get("Idempotency-Key"); key == "" || key != failure.IdempotencyKey {
					t.Errorf("sent key %q, reported %q", key, failure.IdempotencyKey)
				}
			}
			if failure.OutcomeUnknown != tc.unknown || failure.TaskID != tc.taskID || failure.ExpectedCost != "0.05" {
				t.Errorf("failure = %+v", failure)
			}
			if tc.is != nil && !errors.Is(err, tc.is) {
				t.Errorf("errors.Is(%v, %v) = false", err, tc.is)
			}
			text := err.Error()
			switch {
			case tc.taskID != "":
				if !strings.Contains(text, tc.taskID) || !strings.Contains(text, "do not resubmit") {
					t.Errorf("text = %q", text)
				}
			case tc.unknown:
				if !strings.Contains(text, failure.IdempotencyKey) || !strings.Contains(text, `ExpectedCost "0.05"`) {
					t.Errorf("text = %q", text)
				}
			case text != failure.Err.Error():
				t.Errorf("a clear refusal gained advice: %q", text)
			}
		})
	}
}

func TestACreateThatWasNeverSentIsNotReportedAsUnknown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	api := newScriptedAPI(t)
	_, err := api.client(t).CreateTask(ctx, CreateTaskInput{Model: "m"}, "k")
	var failure *CreateError
	if !errors.As(err, &failure) || failure.OutcomeUnknown || !errors.Is(err, context.Canceled) {
		t.Errorf("err = %+v", err)
	}
	// A body that cannot be encoded never leaves the process either.
	_, err = api.client(t).CreateTask(context.Background(), CreateTaskInput{Model: "m", Input: map[string]any{"c": make(chan int)}}, "k")
	if !errors.As(err, &failure) || failure.OutcomeUnknown {
		t.Errorf("err = %+v", err)
	}
}

// The recovery the error asks for: same input, same ExpectedCost, same key, and the original task
// comes back.
func TestAnInterruptedRunIsRecoveredWithoutASecondTask(t *testing.T) {
	cases := map[string]func(http.ResponseWriter, *http.Request, int) bool{
		"the context ends mid-create": func(_ http.ResponseWriter, r *http.Request, attempt int) bool {
			if attempt == 1 {
				<-r.Context().Done()
			}
			return attempt == 1
		},
		"every connection drops": func(_ http.ResponseWriter, _ *http.Request, attempt int) bool {
			// The HTTP transport also resends a keyed request by itself on a stale connection.
			if attempt <= 6 {
				panic(http.ErrAbortHandler)
			}
			return false
		},
		"the response has no task ID": func(w http.ResponseWriter, _ *http.Request, attempt int) bool {
			if attempt == 1 {
				_, _ = io.WriteString(w, `{}`)
			}
			return attempt == 1
		},
	}
	for name, create := range cases {
		t.Run(name, func(t *testing.T) {
			service := &taskService{create: create}
			client := service.start(t, Options{Sleep: func(ctx context.Context, _ time.Duration) error { return ctx.Err() }})
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			_, err := client.Run(ctx, guardInput, RunOptions{})
			var failure *CreateError
			if !errors.As(err, &failure) || !failure.OutcomeUnknown || failure.ExpectedCost != "0.050000000" {
				t.Fatalf("err = %T %v", err, err)
			}
			if ctx.Err() != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("the deadline is not recognisable: %v", err)
			}
			again := guardInput
			again.ExpectedCost = failure.ExpectedCost
			service.mu.Lock()
			service.create = nil
			service.mu.Unlock()
			result, err := client.CreateTask(context.Background(), again, failure.IdempotencyKey)
			if err != nil || result.TaskID != "sr_1" || service.created != 1 {
				t.Fatalf("result %+v, err %v, %d tasks created", result, err, service.created)
			}
		})
	}
}

func TestAnAcceptedTaskIDIsReadFromTheHeaderWhenTheBodyLacksIt(t *testing.T) {
	answer := bare(202, `{"state":"queued"}`)
	answer.header = map[string]string{"X-SparkRay-Task-Id": "sr_header"}
	result, err := newScriptedAPI(t, answer).client(t).CreateTask(context.Background(), CreateTaskInput{Model: "m"}, "k")
	if err != nil || result.TaskID != "sr_header" || result.IdempotencyKey != "k" {
		t.Errorf("result %+v, err %v", result, err)
	}
}

func TestAFailedRetryReportsItsKey(t *testing.T) {
	down := failed(503, 503, "", nil)
	api := newScriptedAPI(t, down, down, down)
	_, err := api.client(t).RetryTaskWith(context.Background(), "sr_1", RetryOptions{ExpectedCost: "0.05"})
	var failure *CreateError
	if !errors.As(err, &failure) || !failure.OutcomeUnknown || failure.ExpectedCost != "0.05" ||
		failure.IdempotencyKey != api.requests()[0].header.Get("Idempotency-Key") {
		t.Fatalf("err = %+v", err)
	}

	// An envelope can report a refusal under HTTP 200; its code says the task was not created.
	refused := newScriptedAPI(t, failed(200, CodeInsufficientBalance, "", nil))
	_, err = refused.client(t).RetryTask(context.Background(), "sr_1", "k")
	if !errors.As(err, &failure) || failure.OutcomeUnknown || !errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("err = %+v", err)
	}
}
