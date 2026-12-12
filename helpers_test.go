package sparkray

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Every request in these tests goes to a local httptest server or an injected transport; nothing
// reaches the network. Keys are obviously fake.
const testKey = "sk-sr-test_0000"

// scripted is one canned answer of scriptedAPI.
type scripted struct {
	status int
	header map[string]string
	body   string
}

// okData answers with a job-surface success envelope around data.
func okData(data string) scripted {
	return scripted{status: 200, body: `{"code":200,"msg":"success","request_id":"req_ok","data":` + data + `}`}
}

// bare answers with a unified-surface success body.
func bare(status int, body string) scripted {
	return scripted{status: status, body: body}
}

// failed answers with a job-surface failure envelope.
func failed(status, code int, data string, header map[string]string) scripted {
	body := fmt.Sprintf(`{"code":%d,"msg":"refused","request_id":"req_fail"`, code)
	if data != "" {
		body += `,"data":` + data
	}
	return scripted{status: status, header: header, body: body + "}"}
}

// v1Failed answers with a unified-surface error object.
func v1Failed(status int, typ, code, message string) scripted {
	return scripted{
		status: status,
		header: map[string]string{"X-SparkRay-Request-Id": "req_v1"},
		body:   fmt.Sprintf(`{"error":{"message":%q,"type":%q,"code":%q,"param":null}}`, message, typ, code),
	}
}

// seenRequest is what scriptedAPI recorded about one request.
type seenRequest struct {
	method string
	uri    string
	header http.Header
	body   string
}

func (r seenRequest) path() string {
	parsed, _ := url.ParseRequestURI(r.uri)
	return parsed.Path
}

func (r seenRequest) query() url.Values {
	parsed, _ := url.ParseRequestURI(r.uri)
	return parsed.Query()
}

func (r seenRequest) json(t *testing.T) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(r.body), &out); err != nil {
		t.Fatalf("request body is not JSON: %q", r.body)
	}
	return out
}

// scriptedAPI replays its answers in order and records every request. Running out of answers is a
// test failure, which is how "nothing more was sent" is asserted.
type scriptedAPI struct {
	t       *testing.T
	server  *httptest.Server
	mu      sync.Mutex
	answers []scripted
	seen    []seenRequest
	sleeps  []time.Duration
}

func newScriptedAPI(t *testing.T, answers ...scripted) *scriptedAPI {
	t.Helper()
	api := &scriptedAPI{t: t, answers: answers}
	api.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		api.mu.Lock()
		defer api.mu.Unlock()
		api.seen = append(api.seen, seenRequest{method: r.Method, uri: r.URL.RequestURI(), header: r.Header.Clone(), body: string(raw)})
		if len(api.answers) == 0 {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.RequestURI())
			w.WriteHeader(http.StatusTeapot)
			return
		}
		answer := api.answers[0]
		api.answers = api.answers[1:]
		for name, value := range answer.header {
			w.Header().Set(name, value)
		}
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(answer.status)
		_, _ = w.Write([]byte(answer.body))
	}))
	t.Cleanup(api.server.Close)
	return api
}

// client builds a client whose back-off sleeps are recorded instead of slept.
func (a *scriptedAPI) client(t *testing.T) *Client {
	t.Helper()
	client, err := New(Options{
		APIKey:  testKey,
		BaseURL: a.server.URL,
		Sleep: func(ctx context.Context, d time.Duration) error {
			a.mu.Lock()
			a.sleeps = append(a.sleeps, d)
			a.mu.Unlock()
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("build a client: %v", err)
	}
	return client
}

func (a *scriptedAPI) requests() []seenRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]seenRequest(nil), a.seen...)
}

func (a *scriptedAPI) only(t *testing.T) seenRequest {
	t.Helper()
	seen := a.requests()
	if len(seen) != 1 {
		t.Fatalf("expected exactly one request, got %d: %v", len(seen), seen)
	}
	return seen[0]
}

func (a *scriptedAPI) sleepCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.sleeps)
}

type doerFunc func(*http.Request) (*http.Response, error)

func (f doerFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

// bodyOf wraps a string as a readable response body.
func bodyOf(payload string) io.ReadCloser {
	return io.NopCloser(strings.NewReader(payload))
}

func writeTemp(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func boolPtr(v bool) *bool { return &v }

const taskJSON = `{"taskId":"sr_1","model":"example/image-model/text-to-image","state":"succeeded",
	"cost":"0.040000000","settled":true,"createdAt":"2026-12-01T10:00:00Z","deadlineAt":"2026-12-01T10:20:00Z",
	"completedAt":"2026-12-01T10:00:30Z","contentState":"present",
	"retention":{"outputsExpireAt":"2026-12-08T10:00:00Z","promptsExpireAt":"2026-12-08T10:00:00Z","source":"platform"},
	"output":{"assets":[{"key":"out_0","url":"https://media.example/out_0.png","mime":"image/png","width":1024,"height":1024}]}}`

func runningTaskJSON(id string) string {
	return `{"taskId":"` + id + `","model":"m","state":"running","cost":"0.04","settled":false,
		"createdAt":"2026-12-01T10:00:00Z","deadlineAt":"2026-12-01T10:20:00Z","contentState":"present",
		"retention":{"outputsExpireAt":"2026-12-08T10:00:00Z","promptsExpireAt":"2026-12-08T10:00:00Z","source":"platform"}}`
}
