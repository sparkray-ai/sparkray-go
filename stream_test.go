package sparkray

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func sse(body string) scripted {
	return scripted{
		status: 200,
		header: map[string]string{"Content-Type": "text/event-stream; charset=utf-8", "X-SparkRay-Task-Id": "sr_s", "X-SparkRay-Model": "pub/text-model/chat"},
		body:   body,
	}
}

func chunk(content string) string {
	return `data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"pub/text-model/chat","choices":[{"index":0,"delta":{"content":"` + content + `"},"finish_reason":null}]}` + "\n\n"
}

var streamInput = StreamInput{Model: "pub/text-model/chat", Input: map[string]any{"messages": []any{map[string]any{"role": "user", "content": "Hi"}}}}

func drain(stream *Stream) []string {
	var parts []string
	for stream.Next() {
		for _, choice := range stream.Chunk().Choices {
			parts = append(parts, choice.Delta.Content)
		}
	}
	return parts
}

func TestAStreamDeliversChunksUntilDone(t *testing.T) {
	api := newScriptedAPI(t, sse(": keep-alive\n\nevent: message\r\n"+chunk("Hel")+chunk("lo")+"data: [DONE]\n\n"+chunk("ignored")))
	stream, err := api.client(t).Stream(context.Background(), streamInput)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()
	if parts := drain(stream); strings.Join(parts, "|") != "Hel|lo" {
		t.Errorf("parts = %v", parts)
	}
	if stream.Err() != nil || stream.Text() != "Hello" || stream.TaskID != "sr_s" || stream.Model != "pub/text-model/chat" {
		t.Errorf("err %v, text %q, task %q", stream.Err(), stream.Text(), stream.TaskID)
	}
	if stream.Next() {
		t.Error("Next after [DONE] returned true")
	}
	seen := api.only(t)
	if seen.method != http.MethodPost || seen.path() != "/api/v1/jobs/stream" || seen.header.Get("Accept") != "text/event-stream" ||
		seen.header.Get("Idempotency-Key") != "" || !strings.Contains(seen.body, `"model":"pub/text-model/chat"`) {
		t.Errorf("request = %s %s %v %s", seen.method, seen.uri, seen.header, seen.body)
	}
	if stream.Close() != nil || stream.Close() != nil {
		t.Error("Close is not idempotent")
	}
}

func TestAStreamThatEndsWithoutDoneIsInterrupted(t *testing.T) {
	api := newScriptedAPI(t, sse(chunk("partial ")+chunk("answer")))
	stream, err := api.client(t).Stream(context.Background(), streamInput)
	if err != nil {
		t.Fatal(err)
	}
	drain(stream)
	var streamErr *StreamError
	if !errors.As(stream.Err(), &streamErr) || !errors.Is(stream.Err(), ErrStreamInterrupted) || errors.Is(stream.Err(), ErrStreamFailed) {
		t.Fatalf("err = %v", stream.Err())
	}
	if streamErr.Partial != "partial answer" || streamErr.TaskID != "sr_s" || !streamErr.Interrupted ||
		!strings.Contains(streamErr.Error(), "sr_s") {
		t.Errorf("stream error = %+v", streamErr)
	}
}

func TestAnErrorEventInsideTheStreamIsAStreamError(t *testing.T) {
	for name, event := range map[string]string{
		"object": `data: {"error":{"message":"upstream failed","type":"api_error","code":"upstream_error"}}` + "\n\n",
		"string": `data: {"error":"upstream failed"}` + "\n\n",
	} {
		t.Run(name, func(t *testing.T) {
			api := newScriptedAPI(t, sse(chunk("so far")+event))
			stream, err := api.client(t).Stream(context.Background(), streamInput)
			if err != nil {
				t.Fatal(err)
			}
			drain(stream)
			var streamErr *StreamError
			if !errors.As(stream.Err(), &streamErr) || !errors.Is(stream.Err(), ErrStreamFailed) {
				t.Fatalf("err = %v", stream.Err())
			}
			if streamErr.Message != "upstream failed" || streamErr.Partial != "so far" || streamErr.Interrupted ||
				!strings.Contains(streamErr.Error(), "upstream failed") {
				t.Errorf("stream error = %+v", streamErr)
			}
			if name == "object" && (streamErr.Code != "upstream_error" || streamErr.Type != "api_error") {
				t.Errorf("code/type lost: %+v", streamErr)
			}
		})
	}
}

func TestAMalformedEventIsAStreamErrorNotACrash(t *testing.T) {
	for _, event := range []string{"data: {not json\n\n", `data: {"choices":"wrong shape"}` + "\n\n"} {
		api := newScriptedAPI(t, sse(event))
		stream, err := api.client(t).Stream(context.Background(), streamInput)
		if err != nil {
			t.Fatal(err)
		}
		drain(stream)
		if !errors.Is(stream.Err(), ErrStreamFailed) {
			t.Errorf("%q: err = %v", event, stream.Err())
		}
	}
}

// A failure before the stream starts is a JSON error with the real status, and it is never retried.
func TestAFailureBeforeTheStreamStartsIsATypedErrorAndNotRetried(t *testing.T) {
	cases := []struct {
		name   string
		answer scripted
		want   error
	}{
		{"insufficient balance", failed(402, 40201, "", nil), ErrInsufficientBalance},
		{"unavailable", failed(503, 503, "", nil), nil},
		{"concurrency", failed(429, 42901, "", nil), ErrConcurrencyLimit},
		{"envelope error on 200", scripted{status: 200, body: `{"code":40301,"msg":"model not allowed for this API key"}`}, ErrModelNotAllowed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := newScriptedAPI(t, tc.answer)
			_, err := api.client(t).Stream(context.Background(), streamInput)
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("err = %T %v", err, err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("errors.Is(%v, %v) = false", err, tc.want)
			}
			if len(api.requests()) != 1 {
				t.Errorf("a stream was sent %d times", len(api.requests()))
			}
		})
	}
}

func TestASuccessThatIsNotAStreamIsAnError(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"text":"not a stream"}`))
	_, err := api.client(t).Stream(context.Background(), streamInput)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || !strings.Contains(apiErr.Message, "expected an event stream") {
		t.Fatalf("err = %v", err)
	}
}

func TestStreamArgumentsAndTransportFailures(t *testing.T) {
	api := newScriptedAPI(t, sse("data: [DONE]\n\n"))
	client := api.client(t)
	if _, err := client.Stream(context.Background(), StreamInput{}); err == nil {
		t.Error("a stream without a model was sent")
	}
	if _, err := client.Stream(context.Background(), StreamInput{Model: "m", IdempotencyKey: "a\nb"}); err == nil {
		t.Error("a key with a line break was sent")
	}
	stream, err := client.Stream(context.Background(), StreamInput{Model: "m", IdempotencyKey: "stream-key"})
	if err != nil {
		t.Fatal(err)
	}
	drain(stream)
	if stream.Err() != nil || api.only(t).header.Get("Idempotency-Key") != "stream-key" || api.only(t).body != `{"model":"m","input":{}}` {
		t.Errorf("err %v, request %+v", stream.Err(), api.only(t))
	}

	calls := 0
	offline, _ := New(Options{APIKey: testKey, BaseURL: "https://api.example.invalid", HTTPClient: doerFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("connection refused")
	})})
	if _, err := offline.Stream(context.Background(), streamInput); err == nil || calls != 1 {
		t.Errorf("err %v after %d calls", err, calls)
	}
}

func TestStreamEnforcesMaxLineLength(t *testing.T) {
	huge := "data: " + strings.Repeat("a", 8192) + "\n\n"
	api := newScriptedAPI(t, sse(chunk("ok")+huge))
	stream, err := api.client(t).Stream(context.Background(), streamInput)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()
	stream.maxLineBytes = 512

	if !stream.Next() || stream.Text() != "ok" {
		t.Fatalf("expected first valid chunk, err=%v text=%q", stream.Err(), stream.Text())
	}
	if stream.Next() {
		t.Fatal("oversized SSE line should terminate the stream")
	}
	var streamErr *StreamError
	if !errors.As(stream.Err(), &streamErr) || !errors.Is(stream.Err(), ErrStreamFailed) {
		t.Fatalf("err = %v, want ErrStreamFailed", stream.Err())
	}
	if streamErr.Partial != "ok" || streamErr.TaskID != "sr_s" || !strings.Contains(streamErr.Message, "512") {
		t.Errorf("streamErr = %+v", streamErr)
	}
}

func TestStreamIdleReadTimeout(t *testing.T) {
	unblock := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-SparkRay-Task-Id", "sr_idle")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(chunk("partial")))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	defer func() {
		close(unblock)
		server.Close()
	}()

	client, err := New(Options{
		APIKey:            testKey,
		BaseURL:           server.URL,
		StreamIdleTimeout: 60 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stream, err := client.Stream(context.Background(), streamInput)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	parts := drain(stream)
	if strings.Join(parts, "") != "partial" {
		t.Errorf("parts = %v, want [partial]", parts)
	}
	var streamErr *StreamError
	if !errors.As(stream.Err(), &streamErr) || !errors.Is(stream.Err(), ErrStreamInterrupted) {
		t.Fatalf("err = %v, want ErrStreamInterrupted", stream.Err())
	}
	if !errors.Is(streamErr, context.DeadlineExceeded) || streamErr.Partial != "partial" || streamErr.TaskID != "sr_idle" {
		t.Errorf("streamErr = %+v", streamErr)
	}
}

func TestStreamDoesNotCutOffReasoningPauseLongerThanRequestTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-SparkRay-Task-Id", "sr_reason")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(chunk("think")))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		time.Sleep(80 * time.Millisecond)
		_, _ = w.Write([]byte(chunk("ing") + "data: [DONE]\n\n"))
	}))
	defer server.Close()

	// Short RequestTimeout (25ms), default StreamIdleTimeout (5m): must NOT abort the 80ms reasoning pause!
	client, err := New(Options{
		APIKey:         testKey,
		BaseURL:        server.URL,
		RequestTimeout: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if client.streamIdleTimeout != DefaultStreamIdleTimeout {
		t.Fatalf("streamIdleTimeout = %v, want %v", client.streamIdleTimeout, DefaultStreamIdleTimeout)
	}
	stream, err := client.Stream(context.Background(), streamInput)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()
	drain(stream)
	if stream.Err() != nil || stream.Text() != "thinking" {
		t.Fatalf("err=%v text=%q, want nil and \"thinking\"", stream.Err(), stream.Text())
	}
}

func TestSSEErrorRedactsTheKeyAndKeepsPartialText(t *testing.T) {
	api := newScriptedAPI(t, sse(chunk("seen")+`data: {"error":{"message":"denied `+testKey+`"}}`+"\r\n\r\n"))
	stream, err := api.client(t).Stream(context.Background(), StreamInput{Model: "m", IdempotencyKey: "once"})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	drain(stream)
	var failure *StreamError
	if !errors.As(stream.Err(), &failure) || failure.Partial != "seen" || failure.TaskID != "sr_s" {
		t.Fatal("lost partial output or task ID")
	}
	if strings.Contains(failure.Error(), testKey) || !strings.Contains(failure.Message, "denied") {
		t.Fatal("expected a redacted stream diagnostic")
	}
	if api.only(t).header.Get("Idempotency-Key") != "once" {
		t.Fatal("stream did not forward the key exactly once")
	}
}

func TestSSEStopsAtDoneWithoutATrailingNewline(t *testing.T) {
	api := newScriptedAPI(t, sse(": heartbeat\r\ndata:  \r\n"+chunk("ok")+"data: [DONE]"))
	stream, err := api.client(t).Stream(context.Background(), streamInput)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if parts := drain(stream); len(parts) != 1 || parts[0] != "ok" || stream.Err() != nil || stream.Next() {
		t.Fatalf("chunks %q, err %v", parts, stream.Err())
	}
}

func TestStreamCancellationPreservesPartialOutput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(chunk("first")))
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := New(Options{APIKey: testKey, BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.Stream(ctx, streamInput)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Next() {
		t.Fatalf("missing first chunk: %v", stream.Err())
	}
	cancel()
	var failure *StreamError
	if stream.Next() || !errors.Is(stream.Err(), context.Canceled) ||
		!errors.As(stream.Err(), &failure) || failure.Partial != "first" || !failure.Interrupted {
		t.Fatalf("unexpected cancellation: %v", stream.Err())
	}
}
