package sparkray

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var errStreamLineTooLong = errors.New("sparkray: stream line exceeded maximum length")

// StreamInput is the body of a streamed text request.
type StreamInput struct {
	// Model is a text model ID from the catalogue.
	Model string
	// Input holds chat-completion parameters such as messages and max_tokens.
	Input map[string]any
	// IdempotencyKey is sent as the Idempotency-Key header when set.
	IdempotencyKey string
}

// StreamChunk is one chat-completion chunk of a stream.
type StreamChunk struct {
	ID      string              `json:"id"`
	Object  string              `json:"object"`
	Created int64               `json:"created"`
	Model   string              `json:"model"`
	Choices []StreamChunkChoice `json:"choices"`
	// Raw is the chunk exactly as received.
	Raw json.RawMessage `json:"-"`
}

// StreamChunkChoice is one choice of a chunk.
type StreamChunkChoice struct {
	Index int `json:"index"`
	Delta struct {
		Role    string `json:"role,omitempty"`
		Content string `json:"content,omitempty"`
	} `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

// Stream reads a running text stream chunk by chunk:
//
//	stream, err := client.Stream(ctx, input)
//	if err != nil { … }          // *APIError: nothing was streamed
//	defer stream.Close()
//	for stream.Next() {
//		fmt.Print(stream.Chunk().Choices[0].Delta.Content)
//	}
//	if err := stream.Err(); err != nil { … } // *StreamError
//
// A stream is a paid request and is never retried automatically.
type Stream struct {
	// TaskID is the X-SparkRay-Task-Id of the task that holds the charge.
	TaskID    string
	Model     string
	RequestID string

	mu           sync.Mutex
	body         io.ReadCloser
	cancel       context.CancelFunc
	ctx          context.Context
	reader       *bufio.Reader
	idleTimeout  time.Duration
	maxLineBytes int
	redact       func(string) string
	chunk        *StreamChunk
	text         strings.Builder
	err          error
	done         bool
}

// Stream runs a text model (POST /api/v1/jobs/stream) and returns the open
// stream. A failure before the stream starts — 402, 403, 429, 502, 503 … — is
// an *APIError and nothing was streamed. It is never retried: a retry would be
// a second paid request.
func (c *Client) Stream(ctx context.Context, in StreamInput) (*Stream, error) {
	if strings.TrimSpace(in.Model) == "" {
		return nil, errors.New("sparkray: Model is required")
	}
	input := in.Input
	if input == nil {
		input = map[string]any{}
	}
	spec := request{
		method: http.MethodPost,
		path:   "/api/v1/jobs/stream",
		body: struct {
			Model string         `json:"model"`
			Input map[string]any `json:"input"`
		}{in.Model, input},
		headers: map[string]string{"Accept": "text/event-stream"},
	}
	if key := strings.TrimSpace(in.IdempotencyKey); key != "" {
		if strings.ContainsAny(key, "\r\n") || len(key) > maxIdempotencyKeyLength {
			return nil, errors.New("sparkray: the idempotency key must be at most 255 characters without line breaks")
		}
		spec.headers["Idempotency-Key"] = key
	}
	streamCtx, cancel := context.WithCancel(ctx)
	req, err := c.newRequest(streamCtx, spec)
	if err != nil {
		cancel()
		return nil, err
	}
	var headerTimedOut atomic.Bool
	var headerTimer *time.Timer
	if c.streamIdleTimeout > 0 {
		headerTimer = time.AfterFunc(c.streamIdleTimeout, func() {
			headerTimedOut.Store(true)
			cancel()
		})
	}
	resp, err := c.httpClient.Do(req)
	if headerTimer != nil {
		headerTimer.Stop()
	}
	if err != nil {
		cancel()
		if headerTimedOut.Load() && ctx.Err() == nil {
			err = context.DeadlineExceeded
		}
		return nil, c.transportFailure(spec, err)
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode/100 != 2 || mediaType != "text/event-stream" {
		defer func() {
			_ = resp.Body.Close()
			cancel()
		}()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
		apiErr, _ := c.decode(spec, resp.StatusCode, resp.Header, raw)
		if apiErr == nil {
			// A 2xx that is not an event stream: an envelope we cannot read as one.
			apiErr = &APIError{
				Status:    resp.StatusCode,
				Message:   c.redact(fmt.Sprintf("expected an event stream, got %q: %s", mediaType, snippet(raw))),
				RequestID: c.redact(requestIDFrom(resp.Header, "")),
			}
		}
		return nil, apiErr
	}
	return &Stream{
		TaskID:       c.redact(resp.Header.Get("X-SparkRay-Task-Id")),
		Model:        resp.Header.Get("X-SparkRay-Model"),
		RequestID:    requestIDFrom(resp.Header, ""),
		body:         resp.Body,
		cancel:       cancel,
		ctx:          ctx,
		reader:       bufio.NewReader(resp.Body),
		idleTimeout:  c.streamIdleTimeout,
		maxLineBytes: maxResponseBytes,
		redact:       c.redact,
	}, nil
}

// Next advances to the next chunk. It returns false at [DONE] and on any
// failure; check Err afterwards.
func (s *Stream) Next() bool {
	if s.done || s.err != nil {
		return false
	}
	for {
		line, readErr := s.readLine()
		if errors.Is(readErr, errStreamLineTooLong) {
			_ = s.Close()
			s.err = &StreamError{
				TaskID:  s.TaskID,
				Partial: s.text.String(),
				Message: fmt.Sprintf("stream line exceeded %d bytes", s.lineLimit()),
				Err:     readErr,
			}
			return false
		}
		line = strings.TrimRight(line, "\r\n")
		if data, ok := strings.CutPrefix(line, "data:"); ok {
			data = strings.TrimSpace(data)
			if data == "[DONE]" {
				s.done = true
				return false
			}
			if data != "" {
				return s.accept(data)
			}
		}
		if readErr != nil {
			cause := readErr
			if errors.Is(readErr, io.EOF) {
				cause = nil
			}
			s.err = &StreamError{TaskID: s.TaskID, Partial: s.text.String(), Interrupted: true, Err: cause}
			return false
		}
	}
}

func (s *Stream) lineLimit() int {
	if s.maxLineBytes > 0 {
		return s.maxLineBytes
	}
	return maxResponseBytes
}

func (s *Stream) readLine() (string, error) {
	var timedOut atomic.Bool
	var timer *time.Timer
	s.mu.Lock()
	cancel := s.cancel
	s.mu.Unlock()
	if s.idleTimeout > 0 && cancel != nil {
		timer = time.AfterFunc(s.idleTimeout, func() {
			timedOut.Store(true)
			cancel()
		})
	}
	line, err := s.readBoundedLine()
	if timer != nil {
		timer.Stop()
	}
	if timedOut.Load() && (s.ctx == nil || s.ctx.Err() == nil) {
		return "", context.DeadlineExceeded
	}
	return line, err
}

func (s *Stream) readBoundedLine() (string, error) {
	limit := s.lineLimit()
	var buf []byte
	for {
		frag, err := s.reader.ReadSlice('\n')
		if len(buf)+len(frag) > limit {
			return "", errStreamLineTooLong
		}
		if err != bufio.ErrBufferFull {
			if len(buf) == 0 {
				return string(frag), err
			}
			buf = append(buf, frag...)
			return string(buf), err
		}
		buf = append(buf, frag...)
	}
}

// accept decodes one data line.
func (s *Stream) accept(data string) bool {
	var probe struct {
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal([]byte(data), &probe); err != nil {
		s.err = &StreamError{TaskID: s.TaskID, Partial: s.text.String(), Message: "malformed stream event: " + snippet([]byte(s.redact(data)))}
		return false
	}
	if len(probe.Error) > 0 && string(probe.Error) != "null" {
		streamErr := &StreamError{TaskID: s.TaskID, Partial: s.text.String()}
		var detail struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    any    `json:"code"`
		}
		if json.Unmarshal(probe.Error, &detail) == nil {
			streamErr.Message, streamErr.Type = detail.Message, detail.Type
			if detail.Code != nil {
				streamErr.Code = fmt.Sprint(detail.Code)
			}
		} else {
			var text string
			_ = json.Unmarshal(probe.Error, &text)
			streamErr.Message = text
		}
		streamErr.Message = s.redact(streamErr.Message)
		streamErr.Type = s.redact(streamErr.Type)
		streamErr.Code = s.redact(streamErr.Code)
		s.err = streamErr
		return false
	}
	chunk := &StreamChunk{}
	if err := json.Unmarshal([]byte(data), chunk); err != nil {
		s.err = &StreamError{TaskID: s.TaskID, Partial: s.text.String(), Message: "malformed stream chunk: " + err.Error()}
		return false
	}
	chunk.Raw = json.RawMessage(data)
	for _, choice := range chunk.Choices {
		s.text.WriteString(choice.Delta.Content)
	}
	s.chunk = chunk
	return true
}

// Chunk is the chunk Next advanced to.
func (s *Stream) Chunk() *StreamChunk { return s.chunk }

// Text is all content received so far, concatenated.
func (s *Stream) Text() string { return s.text.String() }

// Err is nil after a stream that ended with [DONE], a *StreamError otherwise.
func (s *Stream) Err() error { return s.err }

// Close releases the connection. It is safe to call more than once.
func (s *Stream) Close() error {
	s.mu.Lock()
	cancel := s.cancel
	s.cancel = nil
	body := s.body
	s.body = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if body == nil {
		return nil
	}
	return body.Close()
}
