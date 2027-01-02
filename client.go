// Package sparkray is the official SparkRay client for Go.
//
// SparkRay serves image, video, audio and text models behind one API, billed
// in USD, pay as you go. This package covers the asynchronous task workflow end
// to end — find a model, upload reference material, quote a request for free,
// create the task (paid), wait for a terminal state and collect the result —
// plus text streaming, balance and usage, the asset library and webhook
// verification.
//
// Two response dialects sit behind one client, and this package hides the
// difference:
//
//   - The unified surface (/v1/*) answers bare JSON objects and reports errors
//     as {"error":{message,type,code}}. Task create, get, list and purge use it.
//   - The job surface (/api/v1/*) wraps everything in a {code,msg,data,
//     request_id} envelope. Quote, retry, streaming, balance, usage, uploads,
//     download links and assets use it.
//
// Both kinds of failure become *APIError, classified against the sentinel
// errors (ErrInsufficientBalance, ErrPriceChanged, …) for errors.Is.
//
// Spending is always explicit: Quote is free and read-only, CreateTask and Run
// are paid. CreateTaskGuarded and Run quote first, refuse an unusable quote or
// one above your MaxCostUSD, and send the quoted amount as expectedCost so the
// server refuses rather than reserves more.
//
// It depends on the standard library only.
package sparkray

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Version is this package's version, and the only place that number is
// written down. UserAgent derives from it.
const Version = "0.2.1"

// UserAgent identifies this client on every API request, so a log can answer
// "which client versions are affected". The shape matches the sibling clients
// (SparkRay-Java/…, SparkRay-PHP/…).
const UserAgent = "SparkRay-Go/" + Version

// Defaults for a new Client. Every one of them can be overridden in Options.
const (
	// APIBaseURL is the production API origin. Both surfaces live under it:
	// /v1/* and /api/v1/*.
	APIBaseURL = "https://api.sparkray.ai"

	// DefaultRequestTimeout bounds one JSON API attempt, not the whole call.
	// Give the context its own deadline to bound a call including retries.
	DefaultRequestTimeout = 30 * time.Second

	// DefaultEnhanceTimeout bounds EnhancePrompt when Options.RequestTimeout is
	// not set. The server rewrites while the call waits and can try for 40
	// seconds before it gives up; hanging up early loses a result it may charge.
	DefaultEnhanceTimeout = 50 * time.Second

	// DefaultUploadTimeout bounds the PUT that streams bytes into object
	// storage. It is far longer than DefaultRequestTimeout because large
	// media takes a while on an ordinary uplink.
	DefaultUploadTimeout = 10 * time.Minute

	// DefaultStreamIdleTimeout bounds how long Stream waits for response
	// headers and between consecutive SSE lines. Set generously (5 minutes) so
	// reasoning models pausing longer than DefaultRequestTimeout are not cut
	// off mid-stream.
	DefaultStreamIdleTimeout = 5 * time.Minute

	// DefaultWaitTimeout bounds WaitForTerminal before the task's own
	// deadlineAt is known: the 20 minute task deadline plus TaskDeadlineGrace.
	// Once a poll returns deadlineAt, the wait ends at deadlineAt plus the
	// grace instead. It is a local bound, not a verdict on the task.
	DefaultWaitTimeout = 20*time.Minute + TaskDeadlineGrace

	// TaskDeadlineGrace is added to a task's deadlineAt to get the default
	// end of a wait.
	TaskDeadlineGrace = 60 * time.Second

	// DefaultPollInterval is the first gap between task polls; the gap grows
	// by half on every pass and stops at MaxPollInterval.
	DefaultPollInterval = 2 * time.Second
	// MaxPollInterval caps the growth of the polling gap.
	MaxPollInterval = 20 * time.Second

	// DefaultMaxRetries is how many extra attempts a retry-safe request gets.
	DefaultMaxRetries = 2

	// WebhookTolerance is the default clock skew VerifyWebhook accepts.
	WebhookTolerance = 5 * time.Minute

	minPollAfterHint           = 500 * time.Millisecond
	maxPollAfterHint           = 30 * time.Second
	maxParsedRetryAfterSeconds = 365 * 24 * 3600
	baseRetryDelay             = 500 * time.Millisecond
	maxRetryDelay              = 8 * time.Second
	maxRetryAfter              = 60 * time.Second
	maxResponseBytes           = 8 << 20
	maxIdempotencyKeyLength    = 255
	maxRetryKeyLength          = 200
)

// Task states. queued and running are in flight; succeeded, failed, expired
// and canceled are terminal. Anything this client does not know is treated as
// terminal, so a state added later ends a wait instead of extending it forever.
const (
	StateQueued    = "queued"
	StateRunning   = "running"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
	StateCanceled  = "canceled"
	StateExpired   = "expired"
)

// Error codes a task record may carry in ErrorCode. The set is open; handle a
// value you do not recognise as a generic failure.
const (
	// ErrorCodeReviewPending on a queued or running task means the submission
	// is being verified. It is not a failure: keep the ID and keep polling.
	ErrorCodeReviewPending = "review_pending"
	// ErrorCodeSubmissionRejected on a failed, settled task means it was
	// rejected before running and the reservation was released.
	ErrorCodeSubmissionRejected = "submission_rejected"
)

// Content states of a task record.
const (
	ContentPresent = "present"
	ContentExpired = "expired"
	ContentPurged  = "purged"
)

// envelope is the shape every /api/v1 endpoint returns. Data stays raw so each
// call site decodes it into whatever it actually expects.
type envelope struct {
	Code      int             `json:"code"`
	Msg       string          `json:"msg"`
	Data      json.RawMessage `json:"data"`
	RequestID string          `json:"request_id"`
}

// unifiedError is the error body of the /v1 surface.
type unifiedError struct {
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
}

var contextDeadlineExceeded = context.DeadlineExceeded

// ModelPrice is one price tier of a model.
type ModelPrice struct {
	// Variant identifies the tier, for example "720p" or
	// "duration=5;resolution=720p". Empty when the model has a single price.
	Variant string `json:"variant"`
	// Unit is the billing unit, for example per_image or per_second. Treat it
	// as open: a unit added later must not break a client that only displays
	// it.
	Unit string `json:"unit"`
	// Price is a decimal USD string. Keep it a string end to end; binary
	// floating point cannot hold these amounts exactly. A list price is not a
	// quote: price a concrete request with Quote.
	Price string `json:"price"`
	// RegularPrice is the undiscounted price, present only while an offer runs.
	RegularPrice string     `json:"regularPrice,omitempty"`
	OfferLabel   string     `json:"offerLabel,omitempty"`
	OfferPercent string     `json:"offerPercent,omitempty"`
	OfferEndsAt  *time.Time `json:"offerEndsAt,omitempty"`
	Currency     string     `json:"currency"`
}

// ModelExample is an input that validates against the model's current schema.
type ModelExample struct {
	ID         string         `json:"id"`
	Input      map[string]any `json:"input"`
	SortWeight int            `json:"sortWeight"`
}

// Model is one callable endpoint from the authenticated catalogue. The typed
// fields are the ones an integration usually reads; the catalogue may carry
// more, and fields beyond Model may be absent.
type Model struct {
	// Model is the exact identifier to pass as CreateTaskInput.Model.
	Model  string `json:"model"`
	Family string `json:"family"`
	// DisplayName is for your UI, not for calls.
	DisplayName string `json:"displayName"`
	// Provider is the model's creator, the lab that built it.
	Provider string `json:"provider"`
	// Modality is image, video, audio or text.
	Modality string `json:"modality"`
	// Tasks classifies the endpoint, for example text-to-image. The set is
	// open and grows as models are added.
	Tasks []string `json:"tasks"`
	Async bool     `json:"async"`
	// Toolkit groups related endpoints for display. It takes no part in
	// routing, pricing or authorization, and the set is open.
	Toolkit string `json:"toolkit,omitempty"`
	// TaskTimeoutSeconds is the platform execution deadline, not the duration
	// of the media that comes out.
	TaskTimeoutSeconds int  `json:"taskTimeoutSeconds"`
	Enabled            bool `json:"enabled"`
	Available          bool `json:"available"`
	// QuantityField names the input field that multiplies the price.
	QuantityField string       `json:"quantityField"`
	Pricing       []ModelPrice `json:"pricing"`
	StartingPrice *ModelPrice  `json:"startingPrice,omitempty"`
	// InputSchema is JSON Schema and stays raw on purpose: it is what
	// validates your input and what a form generator renders, and both jobs
	// want the document itself. Request it with ListModelsOptions.IncludeSchema
	// or read it from GetModel.
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
	// Version changes whenever the schema or metadata changes; cache on it.
	Version       string         `json:"version"`
	Availability  string         `json:"availability"`
	Badges        []string       `json:"badges"`
	RelatedModels []string       `json:"relatedModels"`
	Examples      []ModelExample `json:"examples,omitempty"`
	UpdatedAt     *time.Time     `json:"updatedAt,omitempty"`
}

// ModelList is the ListModels response.
type ModelList struct {
	Total int     `json:"total"`
	Items []Model `json:"items"`
}

// ModelID is one row of ListModelIDs: an identifier, no price and no schema.
type ModelID struct {
	ID     string `json:"id"`
	Object string `json:"object"`
	// Created is the Unix time of the response, not a release date.
	Created  int64    `json:"created"`
	OwnedBy  string   `json:"owned_by"`
	Modality string   `json:"modality,omitempty"`
	Tasks    []string `json:"tasks,omitempty"`
}

// ModelIDList is the ListModelIDs response.
type ModelIDList struct {
	Object string    `json:"object"`
	Data   []ModelID `json:"data"`
}

// Quote is the free, read-only price estimate for one exact request. It
// reserves nothing, creates nothing and locks nothing: it is an estimate, and
// the price can still change before you create the task. Send AmountUSD back
// as CreateTaskInput.ExpectedCost (CreateTaskGuarded does this for you) and
// the server refuses the task instead of reserving more.
//
// Every amount is a decimal USD string. Compare them as decimals, never as
// binary floating point; CheckQuote does.
type Quote struct {
	ServerTime time.Time `json:"serverTime"`
	Model      string    `json:"model"`
	// AmountUSD is the amount that would be reserved for this exact input.
	AmountUSD string `json:"amountUsd"`
	// Amount is the legacy alias of AmountUSD; read AmountUSD.
	Amount   string `json:"amount"`
	Currency string `json:"currency"`
	// Unit and Quantity are the billing unit and count.
	Unit     string `json:"unit"`
	Quantity Number `json:"quantity"`
	// PriceType is "estimate".
	PriceType   string `json:"priceType"`
	BillingMode string `json:"billingMode,omitempty"`
	Variant     string `json:"variant,omitempty"`
	UnitPrice   Number `json:"unitPrice,omitempty"`
	UnitAmount  Number `json:"unitAmount,omitempty"`
	// ExpectedAmountUSD and MaxAmountUSD are present only for some models: the
	// expected and the worst-case amount.
	ExpectedAmountUSD string `json:"expectedAmountUsd,omitempty"`
	MaxAmountUSD      string `json:"maxAmountUsd,omitempty"`
	// RegularAmountUSD, OfferLabel, OfferPercent and OfferEndsAt are present
	// while a time-limited price applies.
	RegularAmountUSD string          `json:"regularAmountUsd,omitempty"`
	OfferLabel       string          `json:"offerLabel,omitempty"`
	OfferPercent     string          `json:"offerPercent,omitempty"`
	OfferEndsAt      *time.Time      `json:"offerEndsAt,omitempty"`
	BillingRoutes    json.RawMessage `json:"billingRoutes,omitempty"`
}

// Number is a JSON value that may arrive as a number or as a string; it keeps
// the text exactly as received, so no precision is lost on the way through.
type Number string

// UnmarshalJSON accepts a JSON number, a JSON string or null.
func (n *Number) UnmarshalJSON(data []byte) error {
	text := strings.TrimSpace(string(data))
	switch {
	case text == "null":
		*n = ""
	case strings.HasPrefix(text, `"`):
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		*n = Number(s)
	default:
		var number json.Number
		if err := json.Unmarshal(data, &number); err != nil {
			return err
		}
		*n = Number(number)
	}
	return nil
}

// CreateTaskInput is the body shared by Quote and CreateTask.
type CreateTaskInput struct {
	// Model is an exact identifier from the catalogue.
	Model string `json:"model"`
	// Input holds the model-specific parameters, validated against that
	// model's input schema. Nil is sent as {}. Media fields take a public HTTPS
	// URL, an upload URI (sparkray://f/…) or a saved asset URI (sparkray://a/…).
	Input map[string]any `json:"input"`
	// WebhookURL is an optional public HTTPS endpoint that receives the
	// task.succeeded or task.failed notification. Verify every delivery with
	// VerifyWebhook before acting on it.
	WebhookURL string `json:"webhookUrl,omitempty"`
	// CallBackURL is the former name of WebhookURL and is sent as webhookUrl
	// when WebhookURL is empty.
	//
	// Deprecated: use WebhookURL.
	CallBackURL string `json:"-"`
	// ExpectedCost, a decimal USD string, makes the server refuse the task
	// (409, ErrPriceChanged) instead of reserving more than this. Set it to
	// the AmountUSD of a quote exactly as received; CreateTaskGuarded does so.
	ExpectedCost string `json:"expectedCost,omitempty"`
}

// wire returns the body to send: Input defaults to {} and the deprecated
// CallBackURL travels as webhookUrl.
func (in CreateTaskInput) wire() CreateTaskInput {
	out := in
	if out.Input == nil {
		out.Input = map[string]any{}
	}
	if out.WebhookURL == "" {
		out.WebhookURL = in.CallBackURL
	}
	return out
}

// CreateTaskResult is the acceptance record, not a result.
type CreateTaskResult struct {
	TaskID string `json:"taskId"`
	// ID repeats TaskID on the unified surface.
	ID    string `json:"id,omitempty"`
	Model string `json:"model,omitempty"`
	// State is queued or running for a new submission. An idempotent replay
	// reports the original task, whose state may have moved on since.
	State string `json:"state"`
	// EstimatedCost is the amount reserved (held), not the final charge.
	EstimatedCost string    `json:"estimatedCost"`
	CreatedAt     time.Time `json:"createdAt"`
	// PendingVerification is set by job-surface responses while the
	// submission is being verified. The task exists: keep the ID, keep
	// polling, never resubmit.
	PendingVerification bool `json:"pendingVerification,omitempty"`
	// IdempotencyKey is the key this create was sent under. Reusing it with
	// the identical request returns this same task instead of a new one.
	IdempotencyKey string `json:"-"`
}

// InFlight reports whether the task was still queued or running when the
// service produced this answer. Everything else is terminal, including a state
// this client has never heard of — same rule as Task.InFlight.
func (r *CreateTaskResult) InFlight() bool {
	return r.State == StateQueued || r.State == StateRunning
}

// RetryTaskResult additionally names the task this one was created from.
type RetryTaskResult struct {
	CreateTaskResult
	SourceTaskID string `json:"sourceTaskId"`
}

// Asset is one output entry of a finished task, when the model reports its
// outputs as objects. Every field is optional.
type Asset struct {
	// Key identifies this output for CreateDownloadURL.
	Key string `json:"key,omitempty"`
	// URL is a short-lived signed link that works on its own. Never persist
	// it, never log it, and never attach your API key to it.
	URL       string     `json:"url,omitempty"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty"`
	MIME      string     `json:"mime,omitempty"`
	Width     int        `json:"width,omitempty"`
	Height    int        `json:"height,omitempty"`
	Role      string     `json:"role,omitempty"`
	// Pending means the output is not linkable yet.
	Pending bool `json:"pending,omitempty"`
	// Unavailable means it will not arrive; do not keep waiting for it.
	Unavailable bool `json:"unavailable,omitempty"`
}

// TaskOutput is the result payload of a succeeded task. Its shape is
// model-specific: Assets is filled when the model reports an "assets" list of
// objects, and Raw always holds the whole payload as received. URLs collects
// the links from the places result lists commonly appear.
type TaskOutput struct {
	Assets []Asset `json:"assets,omitempty"`
	// Raw is the output JSON exactly as received.
	Raw json.RawMessage `json:"-"`
}

// UnmarshalJSON keeps the raw payload and decodes Assets when it fits.
func (o *TaskOutput) UnmarshalJSON(data []byte) error {
	o.Raw = append(json.RawMessage(nil), data...)
	var shape struct {
		Assets []Asset `json:"assets"`
	}
	// A model whose output has another shape still decodes: Raw carries it.
	if json.Unmarshal(data, &shape) == nil {
		o.Assets = shape.Assets
	}
	return nil
}

// MarshalJSON writes the payload back as received.
func (o TaskOutput) MarshalJSON() ([]byte, error) {
	if len(o.Raw) > 0 {
		return o.Raw, nil
	}
	type plain TaskOutput
	return json.Marshal(plain(o))
}

// outputListKeys are the fields result lists commonly appear under.
var outputListKeys = []string{"assets", "images", "videos", "audios", "outputs", "files", "resultUrls", "urls", "data"}

// URLs returns every link found under the usual result fields (assets,
// images, videos, audios, outputs, files, resultUrls, urls, data), in that
// order: plain strings and the "url" of objects. The links are short-lived;
// use them now, and use CreateDownloadURL for a fresh one later.
func (o *TaskOutput) URLs() []string {
	if o == nil || len(o.Raw) == 0 {
		return nil
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(o.Raw, &fields) != nil {
		return nil
	}
	var urls []string
	add := func(raw json.RawMessage) {
		var text string
		if json.Unmarshal(raw, &text) == nil {
			if text != "" {
				urls = append(urls, text)
			}
			return
		}
		var object struct {
			URL string `json:"url"`
		}
		if json.Unmarshal(raw, &object) == nil && object.URL != "" {
			urls = append(urls, object.URL)
		}
	}
	for _, key := range outputListKeys {
		raw, ok := fields[key]
		if !ok {
			continue
		}
		var list []json.RawMessage
		if json.Unmarshal(raw, &list) == nil {
			for _, item := range list {
				add(item)
			}
			continue
		}
		add(raw)
	}
	return urls
}

// TaskRetention says when this task's content is scheduled for removal.
type TaskRetention struct {
	OutputsExpireAt time.Time `json:"outputsExpireAt"`
	PromptsExpireAt time.Time `json:"promptsExpireAt"`
	Source          string    `json:"source"`
}

// Task is the full record returned by GetTask and ListTasks. Terminal and
// non-terminal states share this shape.
type Task struct {
	TaskID string `json:"taskId"`
	// SourceTaskID is set when this task came from RetryTask.
	SourceTaskID string `json:"sourceTaskId,omitempty"`
	Model        string `json:"model"`
	State        string `json:"state"`
	// Input is the submitted input, present only while it is retained.
	Input map[string]any `json:"input,omitempty"`
	// Output is present only for a succeeded task whose outputs are retained
	// and not purged. "Terminal" and "downloadable" are separate facts: check
	// Output and ContentState.
	Output *TaskOutput `json:"output,omitempty"`
	// ErrorCode is open-ended; see ErrorCodeReviewPending and
	// ErrorCodeSubmissionRejected. Treat unknown values as a generic failure.
	ErrorCode string `json:"errorCode,omitempty"`
	// ErrorMessage explains the failure in English. Do not parse it.
	ErrorMessage string `json:"errorMessage,omitempty"`
	// Cost is a decimal USD string: the reservation while Settled is false,
	// and the final charge once Settled is true. Never present an unsettled
	// Cost as the amount charged.
	Cost    string `json:"cost"`
	Settled bool   `json:"settled"`

	CreatedAt   time.Time  `json:"createdAt"`
	DeadlineAt  *time.Time `json:"deadlineAt,omitempty"`
	CompletedAt *time.Time `json:"completedAt,omitempty"`
	// ContentState is present, expired or purged.
	ContentState     string         `json:"contentState,omitempty"`
	ContentRemovedBy string         `json:"contentRemovedBy,omitempty"`
	PurgedAt         *time.Time     `json:"purgedAt,omitempty"`
	Retention        *TaskRetention `json:"retention,omitempty"`
}

// InFlight reports whether the task is still queued or running. Everything
// else is terminal, including a state this client has never heard of.
func (t *Task) InFlight() bool {
	return t.State == StateQueued || t.State == StateRunning
}

// UnderReview reports a submission that is still being verified. The task
// exists and is not a failure: keep the ID, keep polling, never resubmit.
func (t *Task) UnderReview() bool {
	return t.InFlight() && t.ErrorCode == ErrorCodeReviewPending
}

// Err returns a *TaskFailedError when the task ended in any state other than
// succeeded, and nil while it is in flight or after it succeeded.
func (t *Task) Err() error {
	if t == nil || t.InFlight() || t.State == StateSucceeded {
		return nil
	}
	return &TaskFailedError{Task: t}
}

// ReadyAssets returns the outputs that have a usable URL right now.
func (t *Task) ReadyAssets() []Asset {
	if t == nil || t.Output == nil {
		return nil
	}
	ready := make([]Asset, 0, len(t.Output.Assets))
	for _, asset := range t.Output.Assets {
		if asset.URL != "" && !asset.Unavailable {
			ready = append(ready, asset)
		}
	}
	return ready
}

// HasPendingAssets reports whether an output is still pending. A task can be
// succeeded with its files not yet linkable.
func (t *Task) HasPendingAssets() bool {
	if t == nil || t.Output == nil {
		return false
	}
	for _, asset := range t.Output.Assets {
		if asset.Pending && !asset.Unavailable {
			return true
		}
	}
	return false
}

// PurgeResult reports what PurgeTask removed.
type PurgeResult struct {
	TaskID string `json:"taskId"`
	// ContentState is purged after a successful purge and on every repeat.
	ContentState string `json:"contentState"`
	// PurgedAt is the time of the first purge, not of this call.
	PurgedAt         *time.Time `json:"purgedAt,omitempty"`
	ContentRemovedBy string     `json:"contentRemovedBy,omitempty"`
	// BillingRetained is always true: purging content never touches billing
	// records.
	BillingRetained bool `json:"billingRetained"`
	// MediaDeletionPending is true while stored objects are still being
	// removed in the background.
	MediaDeletionPending bool `json:"mediaDeletionPending"`
}

// UploadTicket is a presigned slot for exactly one file.
type UploadTicket struct {
	FileID string `json:"fileId"`
	// Key is the final URI and is unusable until the commit succeeds. Put
	// UploadedFile.URI in task input, never this.
	Key       string `json:"key"`
	UploadURL string `json:"uploadUrl"`
	Method    string `json:"method"`
	// Headers must be forwarded to the PUT exactly as given.
	Headers map[string]string `json:"headers"`
	// ExpiresAt is when the upload URL stops working. Ask for a ticket right
	// before uploading, not in advance.
	ExpiresAt time.Time `json:"expiresAt"`
	// MaxBytes is the authoritative ceiling for this upload.
	MaxBytes int64 `json:"maxBytes"`
}

// UploadedFile is a committed (or imported) file, ready to be referenced by a
// task.
type UploadedFile struct {
	FileID      string `json:"fileId"`
	Status      string `json:"status"`
	Bytes       int64  `json:"bytes"`
	ContentType string `json:"contentType"`
	SHA256      string `json:"sha256"`
	// URI is the sparkray://f/fil_... value to put in task input. Use this one,
	// not the upload URL, not a storage key, not the bare file ID.
	URI string `json:"uri"`
	// ExpiresAt is when the temporary upload is removed (at most 24 hours).
	ExpiresAt time.Time `json:"expiresAt"`
}

// DownloadTicket is a fresh signed link to one output of a finished task.
// The URL is short-lived: never persist it and never write it to a log.
type DownloadTicket struct {
	Key       string    `json:"key"`
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expiresAt"`
}

// HTTPDoer is the slice of *http.Client this package needs, so that tests can
// substitute a transport without a network.
type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Options configures New. Every zero value falls back to a documented default.
type Options struct {
	// APIKey defaults to the SPARKRAY_API_KEY environment variable. Keep it
	// server-side; it is a bearer credential for your balance.
	APIKey string
	// BaseURL is the API origin and defaults to APIBaseURL. A trailing /api/v1
	// (the form 0.1 took) is accepted and removed.
	BaseURL string
	// HTTPClient defaults to a client with no timeout of its own, because
	// every request here already carries a context deadline.
	HTTPClient HTTPDoer

	RequestTimeout time.Duration
	UploadTimeout  time.Duration
	// StreamIdleTimeout bounds how long Stream waits for response headers and
	// between consecutive SSE lines (DefaultStreamIdleTimeout by default). Set
	// a negative duration to disable the idle timeout and rely solely on the
	// caller's context.
	StreamIdleTimeout time.Duration
	WaitTimeout       time.Duration
	// MaxRetries is the number of extra attempts a retry-safe request gets
	// (DefaultMaxRetries). Set it to -1 to disable retries entirely.
	MaxRetries int

	// Now and Rand exist for deterministic tests.
	Now  func() time.Time
	Rand func() float64
	// Sleep must return the context error if the context ends first.
	Sleep func(ctx context.Context, d time.Duration) error
}

// Client calls the SparkRay API. It is safe for concurrent use.
type Client struct {
	apiKey            string
	baseURL           string
	httpClient        HTTPDoer
	requestTimeout    time.Duration
	enhanceTimeout    time.Duration
	uploadTimeout     time.Duration
	streamIdleTimeout time.Duration
	waitTimeout       time.Duration
	maxRetries        int
	now               func() time.Time
	rand              func() float64
	sleep             func(ctx context.Context, d time.Duration) error
}

// New builds a client. It fails when no API key is available, because every
// endpoint here needs one and discovering that at the first call is worse.
func New(opts Options) (*Client, error) {
	key := strings.TrimSpace(opts.APIKey)
	if key == "" {
		key = strings.TrimSpace(os.Getenv("SPARKRAY_API_KEY"))
	}
	if key == "" {
		return nil, errors.New("sparkray: SPARKRAY_API_KEY is required")
	}

	base := opts.BaseURL
	if base == "" {
		base = APIBaseURL
	}
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("sparkray: BaseURL must be an absolute URL")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || strings.Contains(base, "#") {
		return nil, errors.New("sparkray: BaseURL must not include credentials, a query or a fragment")
	}
	// The API key is a bearer credential, and http hands it over in the clear. Loopback is the
	// exception: that is local development and never touches a network.
	if parsed.Scheme != "https" && !(parsed.Scheme == "http" && isLoopback(parsed.Hostname())) {
		return nil, errors.New("sparkray: BaseURL must use HTTPS; HTTP is allowed only for loopback")
	}
	base = strings.TrimRight(base, "/")
	base = strings.TrimSuffix(base, "/api/v1")

	client := &Client{
		apiKey:            key,
		baseURL:           base,
		httpClient:        opts.HTTPClient,
		requestTimeout:    opts.RequestTimeout,
		enhanceTimeout:    opts.RequestTimeout,
		uploadTimeout:     opts.UploadTimeout,
		streamIdleTimeout: opts.StreamIdleTimeout,
		waitTimeout:       opts.WaitTimeout,
		maxRetries:        opts.MaxRetries,
		now:               opts.Now,
		rand:              opts.Rand,
		sleep:             opts.Sleep,
	}
	if client.httpClient == nil {
		client.httpClient = defaultHTTPClient()
	}
	if client.requestTimeout <= 0 {
		client.requestTimeout = DefaultRequestTimeout
		client.enhanceTimeout = DefaultEnhanceTimeout
	}
	if client.uploadTimeout <= 0 {
		client.uploadTimeout = DefaultUploadTimeout
	}
	if opts.StreamIdleTimeout < 0 {
		client.streamIdleTimeout = 0
	} else if opts.StreamIdleTimeout == 0 {
		client.streamIdleTimeout = DefaultStreamIdleTimeout
	}
	if client.maxRetries == 0 {
		client.maxRetries = DefaultMaxRetries
	}
	if client.maxRetries < 0 {
		client.maxRetries = 0
	}
	if client.now == nil {
		client.now = time.Now
	}
	if client.rand == nil {
		// Used only to jitter back-off, never for anything security related.
		client.rand = rand.Float64
	}
	if client.sleep == nil {
		client.sleep = sleepWithContext
	}
	return client, nil
}

var (
	sharedTransportOnce sync.Once
	sharedTransport     *http.Transport
)

// defaultHTTPClient builds the default pooled HTTP client when callers do not
// supply Options.HTTPClient. When http.DefaultTransport is a *http.Transport, a
// single package-level clone with MaxIdleConnsPerHost=64, MaxIdleConns=128 and
// IdleConnTimeout=90s is shared across clients so creating multiple Clients
// never leaks idle connection pools. If http.DefaultTransport was replaced with
// a custom RoundTripper, &http.Client{} is returned so it is never bypassed.
func defaultHTTPClient() *http.Client {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok || base == nil {
		return &http.Client{}
	}
	sharedTransportOnce.Do(func() {
		tr := base.Clone()
		tr.MaxIdleConns = 128
		tr.MaxIdleConnsPerHost = 64
		tr.IdleConnTimeout = 90 * time.Second
		sharedTransport = tr
	})
	return &http.Client{Transport: sharedTransport}
}

// ── Models ──────────────────────────────────────────────────────────────

// ListModelsOptions filters the catalogue. A zero field means "do not
// filter". The values are passed to the catalogue as given.
type ListModelsOptions struct {
	// Modality is image, video, audio or text.
	Modality string
	// Provider is the model's creator.
	Provider string
	// Task is an exact task, for example text-to-image.
	Task string
	// Search matches names and descriptions.
	Search string
	// IncludeSchema adds each model's input JSON Schema. It makes the
	// response much larger.
	IncludeSchema bool
	// IncludeExamples adds inputs that already validate against that schema.
	IncludeExamples bool
}

// ListModels returns the catalogue rows, with prices, that this API key can
// see. It needs no key capability.
func (c *Client) ListModels(ctx context.Context, opts ListModelsOptions) (*ModelList, error) {
	query := url.Values{}
	for name, value := range map[string]string{
		"modality": opts.Modality,
		"provider": opts.Provider,
		"task":     opts.Task,
		"search":   opts.Search,
	} {
		if value != "" {
			query.Set(name, value)
		}
	}
	if opts.IncludeSchema {
		query.Set("includeSchema", "1")
	}
	if opts.IncludeExamples {
		query.Set("includeExamples", "1")
	}
	out := &ModelList{}
	if err := c.do(ctx, request{method: http.MethodGet, path: withQuery("/api/v1/models", query), replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// GetModel reads one model with its input schema and pricing detail.
//
// A model identifier contains slashes and travels as path segments: each
// segment is escaped on its own and the slashes stay.
func (c *Client) GetModel(ctx context.Context, model string) (*Model, error) {
	path, err := modelPath(model)
	if err != nil {
		return nil, err
	}
	out := &Model{}
	if err := c.do(ctx, request{method: http.MethodGet, path: "/api/v1/models/" + path, replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// ListModelIDs lists the model IDs this key can call (GET /v1/models): no
// prices, no schemas. It needs no key capability and spends nothing, which
// makes it the cheapest check that a key and the network work.
func (c *Client) ListModelIDs(ctx context.Context) (*ModelIDList, error) {
	out := &ModelIDList{}
	if err := c.do(ctx, request{method: http.MethodGet, path: "/v1/models", dialect: unifiedSurface, replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

func modelPath(model string) (string, error) {
	model = strings.TrimSpace(model)
	if model == "" {
		return "", errors.New("sparkray: model is required")
	}
	segments := strings.Split(model, "/")
	for i, segment := range segments {
		if segment == "" || segment == "." || segment == ".." {
			return "", fmt.Errorf("sparkray: model %q is not a valid identifier", model)
		}
		segments[i] = url.PathEscape(segment)
	}
	return strings.Join(segments, "/"), nil
}

// ── Tasks ───────────────────────────────────────────────────────────────

// Quote prices one exact request without creating a task, holding funds or
// starting anything. It is free and read-only. The answer is an estimate, not
// a locked price; check it with CheckQuote, or let CreateTaskGuarded do the
// whole quote → check → create sequence.
//
// Only Model and Input are sent. A 503 is ErrPricingUnavailable: retry later,
// and never substitute a catalogue list price.
func (c *Client) Quote(ctx context.Context, input CreateTaskInput) (*Quote, error) {
	if strings.TrimSpace(input.Model) == "" {
		return nil, errors.New("sparkray: input.Model is required")
	}
	body := struct {
		Model string         `json:"model"`
		Input map[string]any `json:"input"`
	}{Model: input.Model, Input: input.wire().Input}
	out := &Quote{}
	// A quote creates no task and holds no funds, so retrying is safe.
	if err := c.do(ctx, request{
		method: http.MethodPost, path: "/api/v1/jobs/quote", body: body,
		replayable: true, out: out, op: opQuote,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// NewIdempotencyKey mints a random UUID v4. Store it next to your own record
// of the job before you send it: the point of the key is to be available again
// after the crash that lost the response.
func NewIdempotencyKey() (string, error) {
	var b [16]byte
	if _, err := cryptorand.Read(b[:]); err != nil {
		return "", fmt.Errorf("sparkray: generating an idempotency key: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

// resolveIdempotencyKey returns the caller's key, or a fresh one when it is
// empty.
func resolveIdempotencyKey(given string, limit int) (string, error) {
	key := strings.TrimSpace(given)
	if key == "" {
		return NewIdempotencyKey()
	}
	if len(key) > limit {
		return "", fmt.Errorf("sparkray: the idempotency key is %d characters; the limit is %d", len(key), limit)
	}
	if strings.ContainsAny(key, "\r\n") {
		return "", errors.New("sparkray: the idempotency key must not contain line breaks")
	}
	return key, nil
}

// CreateTask submits a generation (POST /v1/tasks) and returns as soon as it
// is accepted. **It is a paid call** and does not check the price first; use
// CreateTaskGuarded or Run for the quote → check → create sequence.
//
// Acceptance is not completion. The returned state is queued or running; read
// the outcome back with GetTask or WaitForTerminal. EstimatedCost is held, not
// charged.
//
// Every create carries an Idempotency-Key. Leave idempotencyKey empty and a
// fresh UUID is minted for this one logical create; pass your own (see
// NewIdempotencyKey) to be able to repeat the create after an ambiguous
// failure, for example across a process restart. Either way the same key is
// reused for every automatic retry, so a timeout, a reset connection or a 5xx
// never creates a second task: the server answers a repeated key with the
// original task. The same key with a different request is
// ErrIdempotencyConflict; a changed request needs a new key.
//
// On a create that failed after it was sent, errors.As finds a *CreateError. It
// carries the key that was used, and OutcomeUnknown tells whether the task may
// exist anyway.
func (c *Client) CreateTask(ctx context.Context, input CreateTaskInput, idempotencyKey string) (*CreateTaskResult, error) {
	if strings.TrimSpace(input.Model) == "" {
		return nil, errors.New("sparkray: input.Model is required")
	}
	if input.ExpectedCost != "" {
		if nanos, err := parseNanoUSD(input.ExpectedCost); err != nil || nanos <= 0 {
			return nil, fmt.Errorf("sparkray: ExpectedCost must be a positive decimal USD amount, got %q", input.ExpectedCost)
		}
	}
	key, err := resolveIdempotencyKey(idempotencyKey, maxIdempotencyKeyLength)
	if err != nil {
		return nil, err
	}
	out := &CreateTaskResult{}
	if err := c.submit(ctx, request{
		method:  http.MethodPost,
		path:    "/v1/tasks",
		dialect: unifiedSurface,
		body:    input.wire(),
		out:     out,
	}, key, input.ExpectedCost, out); err != nil {
		return nil, err
	}
	return out, nil
}

// submit sends one paid create under its idempotency key and completes
// accepted, which is part of spec.out. Every failure comes back with a
// *CreateError for errors.As to find.
func (c *Client) submit(ctx context.Context, spec request, key, expectedCost string, accepted *CreateTaskResult) error {
	var header http.Header
	outcome := &createOutcome{}
	spec.headers = map[string]string{"Idempotency-Key": key}
	// Safe to resend: the server folds a repeated key back onto the original task.
	spec.replayable = true
	spec.op = opCreate
	spec.respHeader = &header
	spec.outcome = outcome
	if err := c.do(ctx, spec); err != nil {
		return createFailure(&CreateError{
			IdempotencyKey: key, ExpectedCost: expectedCost,
			TaskID: c.redact(outcome.taskID), OutcomeUnknown: outcome.unknown, Err: err,
		})
	}
	if strings.TrimSpace(accepted.TaskID) == "" {
		accepted.TaskID = strings.TrimSpace(accepted.ID)
	}
	if accepted.TaskID == "" {
		accepted.TaskID = c.redact(header.Get(headerTaskID))
	}
	accepted.IdempotencyKey = key
	return nil
}

// createFailure is the error to return for failure: the refusal itself when the
// server refused the call, so that a type assertion still finds it.
func createFailure(failure *CreateError) error {
	if refusal, ok := failure.Err.(*APIError); ok {
		return refusal.ofPaidCall(failure)
	}
	return failure
}

// GetTask reads one task created by this API key (GET /v1/tasks/{taskId}). An
// unknown task and another key's task are both ErrNotFound.
func (c *Client) GetTask(ctx context.Context, taskID string) (*Task, error) {
	id, err := requireID(taskID, "taskID")
	if err != nil {
		return nil, err
	}
	out := &Task{}
	if err := c.do(ctx, request{
		method: http.MethodGet, path: "/v1/tasks/" + url.PathEscape(id),
		dialect: unifiedSurface, replayable: true, out: out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// WaitOptions tunes WaitForTerminal. Every zero field takes its default.
type WaitOptions struct {
	// Timeout is the local bound on the whole wait. By default the wait ends
	// at the task's deadlineAt plus TaskDeadlineGrace (DefaultWaitTimeout
	// until the first poll reports deadlineAt). It is not a service level.
	Timeout time.Duration
	// Interval is the first gap between polls, DefaultPollInterval by default.
	Interval time.Duration
	// MaxInterval caps how far that gap grows, MaxPollInterval by default.
	MaxInterval time.Duration
	// AcceptPendingAssets returns a terminal task even when its outputs are
	// still pending, so they have no URL yet. Leave it false to get back a
	// record you can actually download from.
	AcceptPendingAssets bool
}

// pollTask performs a single-attempt task read inside WaitForTerminal (no
// nested retry amplification) and extracts any X-SparkRay-Poll-After-Ms hint.
func (c *Client) pollTask(ctx context.Context, id string) (*Task, time.Duration, error) {
	out := &Task{}
	var respHeader http.Header
	if err := c.do(ctx, request{
		method:     http.MethodGet,
		path:       "/v1/tasks/" + url.PathEscape(id),
		dialect:    unifiedSurface,
		replayable: false,
		out:        out,
		respHeader: &respHeader,
	}); err != nil {
		return nil, 0, err
	}
	return out, parsePollAfterMs(respHeader.Get("X-SparkRay-Poll-After-Ms")), nil
}

// WaitForTerminal polls a task until it stops being queued or running, backing
// off progressively (2s -> 3s -> 4.5s, up to 20s by default) with jitter, and
// returns the terminal record. Each poll is a single attempt so transient errors
// and 429s never trigger nested retry amplification; Retry-After (seconds or
// HTTP-date) and X-SparkRay-Poll-After-Ms hints are honored inside the wait
// budget. A failed, expired or canceled task is returned with a nil error; call
// Task.Err to turn it into a *TaskFailedError (Run does).
//
// A task under review (ErrorCodeReviewPending) is still in flight and is
// polled like any other. Transient poll failures — network errors, 429 and
// 5xx — are retried inside the same timeout; an answer such as 404 ends the
// wait at once.
//
// A local timeout is not a verdict: it returns *WaitTimeoutError carrying the
// task ID, and the task keeps running and is billed normally. Resume polling
// with that ID; never resubmit.
func (c *Client) WaitForTerminal(ctx context.Context, taskID string, opts WaitOptions) (*Task, error) {
	id, err := requireID(taskID, "taskID")
	if err != nil {
		return nil, err
	}
	timeout := opts.Timeout
	followDeadline := timeout <= 0 && c.waitTimeout <= 0
	if timeout <= 0 {
		timeout = c.waitTimeout
	}
	if timeout <= 0 {
		timeout = DefaultWaitTimeout
	}
	callerSpecifiedInterval := opts.Interval > 0 || opts.MaxInterval > 0
	interval := opts.Interval
	maxInterval := opts.MaxInterval
	if interval <= 0 {
		interval = DefaultPollInterval
		if maxInterval > 0 && maxInterval < interval {
			interval = maxInterval
		}
	}
	if maxInterval <= 0 {
		maxInterval = max(MaxPollInterval, interval)
	} else if maxInterval < interval {
		maxInterval = interval
	}
	initialInterval := interval

	var cancels []context.CancelFunc
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
	}()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	cancels = append(cancels, cancel)

	lastState := ""
	consecutiveErrors := 0
	for {
		task, pollAfter, err := c.pollTask(waitCtx, id)
		var delay time.Duration
		if err != nil {
			if fatal := c.waitError(ctx, waitCtx, id, timeout, lastState, err); fatal != nil {
				return nil, fatal
			}
			consecutiveErrors++
			pollDelay := c.pollJitter(interval)
			errBase := initialInterval * time.Duration(1<<uint(min(consecutiveErrors, 10)))
			if errBase <= 0 || errBase > maxInterval {
				errBase = maxInterval
			}
			errDelay := c.pollJitter(errBase)
			delay = max(pollDelay, errDelay)
			var apiErr *APIError
			if errors.As(err, &apiErr) && apiErr.RetryAfter > 0 {
				retryDelay := c.positiveJitter(apiErr.RetryAfter, 0.25)
				if retryDelay > delay {
					delay = retryDelay
				}
			}
		} else {
			consecutiveErrors = 0
			lastState = task.State
			if !task.InFlight() && (opts.AcceptPendingAssets || !task.HasPendingAssets()) {
				return task, nil
			}
			if followDeadline && task.DeadlineAt != nil {
				// The default bound follows the task's own deadline once it is known.
				end := task.DeadlineAt.Add(TaskDeadlineGrace)
				if floor := time.Now().Add(2 * maxInterval); end.Before(floor) {
					end = floor
				}
				next, cancelNext := context.WithDeadline(ctx, end)
				cancels = append(cancels, cancelNext)
				waitCtx = next
				timeout = time.Until(end).Round(time.Second)
				followDeadline = false
			}
			if !callerSpecifiedInterval && pollAfter > 0 {
				delay = c.positiveJitter(pollAfter, 0.15)
			} else {
				delay = c.pollJitter(interval)
			}
		}
		if dl, ok := waitCtx.Deadline(); ok {
			remaining := time.Until(dl)
			if remaining <= 0 {
				return nil, &WaitTimeoutError{TaskID: id, Timeout: timeout, LastState: lastState}
			}
			if delay > remaining {
				delay = remaining
			}
		}
		if err := c.sleep(waitCtx, delay); err != nil {
			if fatal := c.waitError(ctx, waitCtx, id, timeout, lastState, err); fatal != nil {
				return nil, fatal
			}
			return nil, &WaitTimeoutError{TaskID: id, Timeout: timeout, LastState: lastState}
		}
		nextInterval := time.Duration(math.Round(float64(interval) * 1.5))
		if nextInterval <= 0 || nextInterval > maxInterval {
			nextInterval = maxInterval
		}
		interval = nextInterval
	}
}

// waitError classifies a failed poll. It returns the error to give up with, or
// nil when the wait still has budget and should simply poll again.
//
//   - the caller cancelled: hand their own error back unchanged.
//   - the local wait budget ran out: *WaitTimeoutError, carrying the task ID.
//   - one poll failed transiently (timeout, network, 429, 5xx) while budget
//     remains: poll again.
//   - anything else is an answer from the server (404, 401, 403 …): return it.
func (c *Client) waitError(
	ctx context.Context,
	waitCtx context.Context,
	taskID string,
	timeout time.Duration,
	lastState string,
	err error,
) error {
	if ctx.Err() != nil {
		return err
	}
	if waitCtx.Err() != nil {
		return &WaitTimeoutError{TaskID: taskID, Timeout: timeout, LastState: lastState}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	var transport *transportError
	if errors.As(err, &transport) {
		return nil
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.Retryable() {
		return nil
	}
	return err
}

// RetryOptions tunes RetryTaskWith.
type RetryOptions struct {
	// IdempotencyKey defaults to a fresh UUID for this one logical retry and
	// is reused across the client's own resends. At most 200 characters.
	IdempotencyKey string
	// ExpectedCost, when set, must be a positive decimal USD amount; the
	// server refuses the retry (ErrPriceChanged) rather than reserve more.
	ExpectedCost string
}

// RetryTask creates a NEW paid task from the retained request of a task this
// key created. The source task is not modified; current pricing and
// permissions apply. See RetryTaskWith.
func (c *Client) RetryTask(ctx context.Context, taskID, idempotencyKey string) (*RetryTaskResult, error) {
	return c.RetryTaskWith(ctx, taskID, RetryOptions{IdempotencyKey: idempotencyKey})
}

// RetryTaskWith is RetryTask with an optional expectedCost guard. A source
// that cannot be retried is a 409 with Reason ReasonRetryUnavailable or
// ReasonRetryInBatch. As with CreateTask, errors.As finds a *CreateError on a
// failure after the request was sent.
func (c *Client) RetryTaskWith(ctx context.Context, taskID string, opts RetryOptions) (*RetryTaskResult, error) {
	id, err := requireID(taskID, "taskID")
	if err != nil {
		return nil, err
	}
	if opts.ExpectedCost != "" {
		if nanos, err := parseNanoUSD(opts.ExpectedCost); err != nil || nanos <= 0 {
			return nil, fmt.Errorf("sparkray: ExpectedCost must be a positive decimal USD amount, got %q", opts.ExpectedCost)
		}
	}
	key, err := resolveIdempotencyKey(opts.IdempotencyKey, maxRetryKeyLength)
	if err != nil {
		return nil, err
	}
	body := map[string]string{"taskId": id}
	if opts.ExpectedCost != "" {
		body["expectedCost"] = opts.ExpectedCost
	}
	out := &RetryTaskResult{}
	if err := c.submit(ctx, request{
		method: http.MethodPost,
		path:   "/api/v1/jobs/retry",
		body:   body,
		out:    out,
	}, key, opts.ExpectedCost, &out.CreateTaskResult); err != nil {
		return nil, err
	}
	return out, nil
}

// PurgeTask permanently removes a finished task's stored input and outputs
// (DELETE /v1/tasks/{taskId}/content). Billing records stay, which
// BillingRetained says on the way back. It is idempotent: a repeat returns
// the original PurgedAt. It is not a cancel — there is no cancel endpoint —
// and a task that is still queued, running, under review or unsettled
// answers 409. Needs the purge_tasks capability.
func (c *Client) PurgeTask(ctx context.Context, taskID string) (*PurgeResult, error) {
	id, err := requireID(taskID, "taskID")
	if err != nil {
		return nil, err
	}
	out := &PurgeResult{}
	if err := c.do(ctx, request{
		method:     http.MethodDelete,
		path:       "/v1/tasks/" + url.PathEscape(id) + "/content",
		dialect:    unifiedSurface,
		replayable: true,
		out:        out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// TaskList is one page of task history.
type TaskList struct {
	Object string `json:"object"`
	Data   []Task `json:"data"`
	// HasMore and NextCursor say whether another page follows. NextCursor is
	// "" on the last page; it is opaque, so pass it back unchanged.
	HasMore    bool   `json:"has_more"`
	NextCursor string `json:"next_cursor"`
}

// ListTasksOptions filters task history. A zero field means "do not filter".
// Keep every filter unchanged while following the cursor.
type ListTasksOptions struct {
	// Limit is the page size, 1 to 100; the server defaults to 50.
	Limit int
	// Cursor is the NextCursor of the previous page.
	Cursor string
	// State is one task state, or several separated by commas.
	State string
	// Model is one model ID, or several separated by commas.
	Model string
	// From (inclusive) and To (exclusive) bound the creation time, as RFC 3339
	// or a UTC date YYYY-MM-DD (a date in To includes that whole day).
	From string
	To   string
	// ID selects one exact task ID; Query matches an exact task or request ID.
	ID    string
	Query string
}

// ListTasks returns one page of the tasks this API key created, newest first
// (GET /v1/tasks). Another key's tasks are never listed. An invalid filter or
// cursor is a 400 with Reason ReasonInvalidFilter.
func (c *Client) ListTasks(ctx context.Context, opts ListTasksOptions) (*TaskList, error) {
	if opts.Limit < 0 {
		return nil, errors.New("sparkray: Limit must not be negative")
	}
	query := url.Values{}
	for name, value := range map[string]string{
		"cursor": opts.Cursor,
		"state":  opts.State,
		"model":  opts.Model,
		"from":   opts.From,
		"to":     opts.To,
		"id":     opts.ID,
		"q":      opts.Query,
	} {
		if value != "" {
			query.Set(name, value)
		}
	}
	if opts.Limit > 0 {
		query.Set("limit", strconv.Itoa(opts.Limit))
	}
	out := &TaskList{}
	if err := c.do(ctx, request{
		method: http.MethodGet, path: withQuery("/v1/tasks", query),
		dialect: unifiedSurface, replayable: true, out: out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// EachTask walks every page of ListTasks, starting at opts.Cursor, and calls
// fn once per task. Return false from fn to stop early; the error is the first
// page that failed. Only the cursor moves between pages, and a cursor that
// comes back twice is refused instead of looping.
func (c *Client) EachTask(ctx context.Context, opts ListTasksOptions, fn func(Task) bool) error {
	if fn == nil {
		return errors.New("sparkray: fn is required")
	}
	return eachPage(opts.Cursor, "task listing", func(cursor string) (string, bool, error) {
		opts.Cursor = cursor
		page, err := c.ListTasks(ctx, opts)
		if err != nil {
			return "", false, err
		}
		for _, task := range page.Data {
			if !fn(task) {
				return "", false, nil
			}
		}
		return page.NextCursor, page.HasMore, nil
	})
}

// Tasks is EachTask as an iterator:
//
//	for task, err := range client.Tasks(ctx, opts) {
//		if err != nil { return err }
//		…
//	}
//
// A failed page yields its error once and ends the iteration.
func (c *Client) Tasks(ctx context.Context, opts ListTasksOptions) iter.Seq2[Task, error] {
	return func(yield func(Task, error) bool) {
		stopped := false
		err := c.EachTask(ctx, opts, func(task Task) bool {
			if !yield(task, nil) {
				stopped = true
				return false
			}
			return true
		})
		if err != nil && !stopped {
			yield(Task{}, err)
		}
	}
}

// ── Media ───────────────────────────────────────────────────────────────

// uploadContentTypes maps a file extension to the content type UploadFile
// declares when the caller passes none. It is a convenience, not a list of
// what the server accepts: the server takes the content type as given, and
// whether a model accepts the file is decided when the task input is
// validated.
//
// ".key" is left out on purpose. It is also the usual extension of a PEM
// private key, and inferring a type from it would stream that key into object
// storage. Pass the content type explicitly to upload such a file.
var uploadContentTypes = map[string]string{
	".gif":  "image/gif",
	".jpeg": "image/jpeg",
	".jpg":  "image/jpeg",
	".png":  "image/png",
	".webp": "image/webp",
	".mp4":  "video/mp4",
	".webm": "video/webm",
	".mov":  "video/quicktime",
	".mp3":  "audio/mpeg",
	".wav":  "audio/wav",

	".pdf":     "application/pdf",
	".doc":     "application/msword",
	".docx":    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".xls":     "application/vnd.ms-excel",
	".xlsx":    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	".ppt":     "application/vnd.ms-powerpoint",
	".pptx":    "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	".pages":   "application/vnd.apple.pages",
	".numbers": "application/vnd.apple.numbers",
	".txt":     "text/plain",
	".md":      "text/markdown",

	".safetensors": "application/octet-stream",
}

// CreateUploadURL asks for a presigned slot for exactly one file. Declare the
// exact size: commit checks that the uploaded object has exactly that size.
// The ticket's MaxBytes is the authoritative ceiling; a declared size above the
// limit is a 413.
func (c *Client) CreateUploadURL(ctx context.Context, contentType string, size int64) (*UploadTicket, error) {
	if strings.TrimSpace(contentType) == "" {
		return nil, errors.New("sparkray: contentType is required")
	}
	if size <= 0 {
		return nil, errors.New("sparkray: size must be the exact number of bytes you are about to upload")
	}
	out := &UploadTicket{}
	if err := c.do(ctx, request{
		method: http.MethodPost,
		path:   "/api/v1/common/upload-url",
		body:   map[string]any{"contentType": contentType, "bytes": size},
		// No automatic retry: each call allocates a fresh fileId and a fresh ticket.
		replayable: false,
		out:        out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// CommitUpload verifies the uploaded bytes against the ticket and returns the
// sparkray://f/ URI to put in task input. A 409 means the uploaded bytes do
// not match the ticket (size or content type): ask for a new ticket and upload
// again.
func (c *Client) CommitUpload(ctx context.Context, fileID string) (*UploadedFile, error) {
	id, err := requireID(fileID, "fileID")
	if err != nil {
		return nil, err
	}
	out := &UploadedFile{}
	path := "/api/v1/files/" + url.PathEscape(id) + "/commit"
	if err := c.do(ctx, request{method: http.MethodPost, path: path, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// Upload runs all three steps: take a ticket, PUT the bytes straight into
// object storage, then commit. Only the URI on the returned file belongs in
// task input — not the upload URL, not a storage key, not the bare file ID.
// Uploads are temporary (at most 24 hours); save a file to the asset library
// (SaveAsset, UploadAssetFile) to keep it.
//
// When the PUT fails on the network, the whole ticket flow is restarted once
// with a fresh ticket. Uploading is free; you pay for the task that consumes
// the file.
func (c *Client) Upload(ctx context.Context, data []byte, contentType string) (*UploadedFile, error) {
	if len(data) == 0 {
		return nil, errors.New("sparkray: refusing to upload an empty file")
	}
	return c.upload(ctx, bytes.NewReader(data), int64(len(data)), contentType)
}

// upload takes a ticket for size bytes of contentType, streams them from body
// and commits the result, restarting once after a network failure of the PUT.
func (c *Client) upload(ctx context.Context, body io.ReaderAt, size int64, contentType string) (*UploadedFile, error) {
	for attempt := 0; ; attempt++ {
		ticket, err := c.CreateUploadURL(ctx, contentType, size)
		if err != nil {
			return nil, err
		}
		if ticket.MaxBytes > 0 && size > ticket.MaxBytes {
			return nil, fmt.Errorf("sparkray: file is %d bytes, above this ticket's ceiling of %d", size, ticket.MaxBytes)
		}
		err = c.putUpload(ctx, ticket, body, size)
		var redacted *redactedError
		if err != nil && attempt == 0 && ctx.Err() == nil && errors.As(err, &redacted) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return c.CommitUpload(ctx, ticket.FileID)
	}
}

// UploadFile uploads a local file. An empty contentType is inferred from the
// extension (see the list in this package); pass one explicitly for anything
// else. The file is streamed from disk rather than read into memory first.
func (c *Client) UploadFile(ctx context.Context, path, contentType string) (*UploadedFile, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("sparkray: reading %s: %w", path, err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("sparkray: reading %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("sparkray: %s is not a regular file", path)
	}
	if info.Size() == 0 {
		return nil, errors.New("sparkray: refusing to upload an empty file")
	}
	if contentType == "" {
		inferred, ok := uploadContentTypes[strings.ToLower(filepath.Ext(path))]
		if !ok {
			return nil, fmt.Errorf("sparkray: cannot infer a content type from %q; pass one explicitly", filepath.Ext(path))
		}
		contentType = inferred
	}
	return c.upload(ctx, file, info.Size(), contentType)
}

// ImportFile asks the server to download a weights file from a direct public
// HTTP(S) URL (a bare repository ID is not accepted) and store it as an upload
// of this account. The answer has the same shape as a commit; use its URI in
// task input.
//
// token is optional and accepted only when the URL host is huggingface.co: it
// is sent as a Bearer header for that one download and never stored. A token
// with any other host is refused. Imports have their own rate limit, and they
// are not retried automatically.
func (c *Client) ImportFile(ctx context.Context, fileURL, token string) (*UploadedFile, error) {
	if strings.TrimSpace(fileURL) == "" {
		return nil, errors.New("sparkray: fileURL is required")
	}
	body := map[string]string{"url": fileURL}
	if token != "" {
		body["token"] = token
	}
	out := &UploadedFile{}
	if err := c.do(ctx, request{method: http.MethodPost, path: "/api/v1/files/import", body: body, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// putUpload sends size bytes read from body to object storage.
func (c *Client) putUpload(ctx context.Context, ticket *UploadTicket, body io.ReaderAt, size int64) error {
	ctx, cancel := context.WithTimeout(ctx, c.uploadTimeout)
	defer cancel()

	method := ticket.Method
	if method == "" {
		method = http.MethodPut
	}
	req, err := http.NewRequestWithContext(ctx, method, ticket.UploadURL, io.NewSectionReader(body, 0, size))
	if err != nil {
		return fmt.Errorf("sparkray: building the upload request: %s", stripLiteral(err.Error(), ticket.UploadURL))
	}
	// net/http only works out the length of a few in-memory body types by itself. Without this
	// line a file body would go out chunked, which presigned PUTs refuse, so the length is stated.
	req.ContentLength = size
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(io.NewSectionReader(body, 0, size)), nil
	}

	// Every header from the ticket is forwarded verbatim, except that net/http does not read two
	// of them from Header, so a naive loop would drop them silently.
	for name, value := range ticket.Headers {
		switch http.CanonicalHeaderKey(name) {
		case "Content-Length":
			declared, parseErr := strconv.ParseInt(value, 10, 64)
			if parseErr == nil && declared != size {
				return fmt.Errorf("sparkray: this ticket was issued for %d bytes but the file is %d", declared, size)
			}
		case "Host":
			req.Host = value
		default:
			req.Header.Set(name, value)
		}
	}

	// This hop carries no Authorization: the presigned URL is itself the credential, and sending
	// the API key would hand it to a third party.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// Redaction is mandatory here; wrapping err directly with %w is exactly the shape of the
		// credential leak. The reasoning is on withoutSignedURL.
		return fmt.Errorf("sparkray: uploading to object storage: %w", withoutSignedURL(err, ticket.UploadURL))
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode/100 != 2 {
		return &APIError{
			Status:  resp.StatusCode,
			Message: "presigned upload was rejected by object storage",
		}
	}
	return nil
}

// redactedURLPlaceholder stands in for a presigned URL that was removed from an
// error message.
const redactedURLPlaceholder = "<presigned URL redacted>"

// redactedError displays a failure without sensitive request details while
// keeping the cause reachable for errors.Is and errors.As.
type redactedError struct {
	text  string
	cause error
}

func (e *redactedError) Error() string { return e.text }

// Unwrap preserves errors.Is and errors.As for the original cause.
func (e *redactedError) Unwrap() error { return e.cause }

// withoutSignedURL strips a presigned URL out of a transport error.
//
// http.Client.Do reports a transport failure as *url.Error, and its Error()
// prints the URL it failed against. On this path that URL is the upload
// ticket: a short-lived write authorization whose signature travels in the
// query string. net/url never masks the query, so the default rendering hands
// the whole grant to whoever reads the log line.
func withoutSignedURL(err error, signed string) error {
	if err == nil {
		return nil
	}

	text, cause := err.Error(), err
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		cause = urlErr.Err
		operation := strings.TrimSpace(urlErr.Op)
		if operation == "" {
			operation = "request"
		}
		text = operation + " to " + redactedURLPlaceholder + " failed"
		if cause != nil {
			text += ": " + cause.Error()
		}
	}
	// A literal sweep as a backstop, in case the cause copied the URL into its own text.
	return &redactedError{text: stripLiteral(text, signed), cause: cause}
}

// stripLiteral removes a secret, and separately its query string, from a
// message.
func stripLiteral(text, secret string) string {
	if secret == "" {
		return text
	}
	text = strings.ReplaceAll(text, secret, redactedURLPlaceholder)
	if at := strings.Index(secret, "?"); at >= 0 && at+1 < len(secret) {
		text = strings.ReplaceAll(text, secret[at+1:], redactedURLPlaceholder)
	}
	return text
}

// CreateDownloadURL issues a fresh short-lived link to one output of a
// finished task. Leave key empty to select the first output. A 410 with Reason
// ReasonAssetUnavailable means the output is gone. Never persist the URL or
// write it to a log, and do not attach your API key when fetching it.
func (c *Client) CreateDownloadURL(ctx context.Context, taskID, key string) (*DownloadTicket, error) {
	id, err := requireID(taskID, "taskID")
	if err != nil {
		return nil, err
	}
	body := map[string]string{"taskId": id}
	if key != "" {
		body["key"] = key
	}
	out := &DownloadTicket{}
	if err := c.do(ctx, request{
		method: http.MethodPost, path: "/api/v1/common/download-url", body: body, replayable: true, out: out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// ── Account ─────────────────────────────────────────────────────────────

// Balance is what this account can spend right now, as decimal USD strings.
type Balance struct {
	// Balance equals Available.
	Balance   string `json:"balance"`
	Available string `json:"available"`
	// Held is reserved for tasks that have not settled yet.
	Held     string `json:"held"`
	Currency string `json:"currency"`
}

// GetBalance reads the account balance in USD. Needs the read_balance
// capability.
func (c *Client) GetBalance(ctx context.Context) (*Balance, error) {
	out := &Balance{}
	if err := c.do(ctx, request{
		method: http.MethodGet, path: "/api/v1/chat/credit", replayable: true, out: out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// UsageBucket is the activity of one day, model, origin or key.
type UsageBucket struct {
	Calls     int64 `json:"calls"`
	Succeeded int64 `json:"succeeded"`
	// Failed counts failed and expired tasks.
	Failed int64  `json:"failed"`
	Spend  string `json:"spend"`
}

// UsageDay is one UTC day (YYYY-MM-DD).
type UsageDay struct {
	Day string `json:"day"`
	UsageBucket
}

// UsageModel is one model's share of the period.
type UsageModel struct {
	Model      string     `json:"model"`
	LastUsedAt *time.Time `json:"lastUsedAt,omitempty"`
	UsageBucket
}

// UsageOrigin is one origin's share of the period.
type UsageOrigin struct {
	Origin string `json:"origin"`
	UsageBucket
}

// UsageKey is one API key's share of the period.
type UsageKey struct {
	APIKeyID string `json:"apiKeyId"`
	UsageBucket
}

// UsageReport is spend and call counts over one period, attributed to task
// creation time.
type UsageReport struct {
	// From and To echo the period actually used, both inclusive UTC dates.
	From     string `json:"from"`
	To       string `json:"to"`
	TimeZone string `json:"timeZone"`
	// TotalSpend sums settled charges only; unsettled reservations appear as
	// PendingCalls and HeldUSD.
	TotalCalls   int64  `json:"totalCalls"`
	TotalSpend   string `json:"totalSpend"`
	PendingCalls int64  `json:"pendingCalls"`
	HeldUSD      string `json:"heldUsd"`
	// The lists are sparse: a day or model with no activity is absent.
	Days    []UsageDay    `json:"days"`
	Models  []UsageModel  `json:"models"`
	Origins []UsageOrigin `json:"origins"`
	Keys    []UsageKey    `json:"keys"`
}

// UsageOptions filters a usage query. From and To are UTC dates (YYYY-MM-DD),
// both inclusive; left empty the server reports the last 30 days ending today.
type UsageOptions struct {
	From   string
	To     string
	Model  string
	State  string
	Origin string
}

// GetUsage reports this API key's spend and call counts. Needs the read_usage
// capability. Settlement can land late, so a figure read today can still
// change; use GetTask or WaitForTerminal to follow a task.
func (c *Client) GetUsage(ctx context.Context, opts UsageOptions) (*UsageReport, error) {
	query := url.Values{}
	for name, value := range map[string]string{
		"from": opts.From, "to": opts.To, "model": opts.Model, "state": opts.State, "origin": opts.Origin,
	} {
		if value != "" {
			query.Set(name, value)
		}
	}
	out := &UsageReport{}
	if err := c.do(ctx, request{method: http.MethodGet, path: withQuery("/api/v1/usage", query), replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// ── Transport ───────────────────────────────────────────────────────────

// dialect selects how a response body is read.
type dialect int

const (
	// jobSurface is /api/v1/*: the {code,msg,data,request_id} envelope.
	jobSurface dialect = iota
	// unifiedSurface is /v1/*: bare JSON objects, {"error":{…}} on failure.
	unifiedSurface
)

// request describes one call to the API.
type request struct {
	method  string
	path    string
	body    any
	headers map[string]string
	dialect dialect
	// replayable says whether sending these exact bytes again is safe. It
	// gates every automatic retry: a transport error does not prove the server
	// never saw the request, so anything that would create or charge twice is
	// only resent when an idempotency key makes the duplicate harmless.
	replayable bool
	out        any
	respHeader *http.Header
	// op marks calls whose errors are classified differently (a 503 on a
	// quote means pricing is unavailable).
	op operation
	// outcome, set on paid calls, collects what the attempts say about the task.
	outcome *createOutcome
	// timeout bounds one attempt; the client's request timeout when zero.
	timeout time.Duration
}

// headerTaskID names the task of a create. On a refusal the server may have set
// it for a task it then rejected, so only read it from a 2xx.
const headerTaskID = "X-SparkRay-Task-Id"

// createOutcome is what the attempts of one create leave behind.
type createOutcome struct {
	// unknown: some attempt may have created the task without telling us.
	unknown bool
	// taskID was read from a success whose body could not be used.
	taskID string
	// rewrite: the call is EnhancePrompt, which has its own rules.
	rewrite bool
}

// Reasons of a 503 from EnhancePrompt that settle the matter: the rewrite failed
// and was not charged, or was never started.
const (
	reasonEnhancementFailed      = "ENHANCEMENT_FAILED"
	reasonEnhancementUnavailable = "ENHANCEMENT_UNAVAILABLE"
)

// unanswered records an attempt that was sent and never answered.
func (o *createOutcome) unanswered() {
	if o != nil {
		o.unknown = true
	}
}

// answered records an answer that did not yield a usable result. refusal is nil
// for a success that could not be read.
func (o *createOutcome) answered(status int, refusal *APIError, header http.Header) {
	if o == nil {
		return
	}
	if status/100 == 2 && refusal != nil && refusal.Code != 0 {
		// An envelope may report a refusal under HTTP 2xx; its code carries the class (40201 -> 402).
		for status = refusal.Code; status >= 1000; {
			status /= 10
		}
	}
	if o.rewrite {
		switch {
		case refusal != nil && (refusal.Reason == reasonEnhancementFailed || refusal.Reason == reasonEnhancementUnavailable):
		case status/100 == 2, status == http.StatusRequestTimeout, status >= 500,
			// An earlier request under this key has no result yet. It may still get one, and be charged.
			status == http.StatusConflict:
			o.unknown = true
		}
		return
	}
	switch {
	case status/100 == 2:
		o.unknown, o.taskID = true, header.Get(headerTaskID)
	case status == http.StatusRequestTimeout, status >= 500:
		o.unknown = true
	}
}

// do performs a request, decodes the response of either dialect and retries
// what is worth retrying.
func (c *Client) do(ctx context.Context, spec request) error {
	for attempt := 0; ; attempt++ {
		status, header, body, err := c.attempt(ctx, spec)
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("sparkray: %s %s: %w", spec.method, spec.path, ctx.Err())
			}
			if !spec.replayable || attempt >= c.maxRetries {
				return c.transportFailure(spec, err)
			}
			if waitErr := c.sleep(ctx, c.backoff(attempt, 0)); waitErr != nil {
				return waitErr
			}
			continue
		}

		apiErr, data := c.decode(spec, status, header, body)
		if apiErr != nil {
			spec.outcome.answered(status, apiErr, header)
			// A server that asks for a longer wait than this call can give gets its answer handed
			// back at once rather than slept through: see canWaitFor.
			if spec.replayable && attempt < c.maxRetries && apiErr.Retryable() {
				delay := c.backoff(attempt, apiErr.RetryAfter)
				if apiErr.RetryAfter > 0 && !c.canWaitFor(ctx, delay) {
					return apiErr
				}
				if waitErr := c.sleep(ctx, delay); waitErr != nil {
					return waitErr
				}
				continue
			}
			return apiErr
		}

		if spec.respHeader != nil {
			*spec.respHeader = header
		}
		if spec.out == nil {
			return nil
		}
		if len(data) == 0 || string(data) == "null" {
			spec.outcome.answered(status, nil, header)
			return &APIError{
				Status: status, Message: "successful response carried no data",
				RequestID: c.redact(requestIDFrom(header, "")), op: spec.op,
			}
		}
		if err := json.Unmarshal(data, spec.out); err != nil {
			spec.outcome.answered(status, nil, header)
			return fmt.Errorf("sparkray: decoding the %s response: %w", spec.path, err)
		}
		return nil
	}
}

// Redact only diagnostic fields. Successful response bodies must remain unchanged.
func (c *Client) redact(text string) string {
	if c.apiKey == "" {
		return text
	}
	return strings.ReplaceAll(text, c.apiKey, "[redacted]")
}

func (c *Client) transportFailure(spec request, cause error) error {
	// A custom HTTP client may include request headers in a transport error.
	text := cause.Error()
	if safe := c.redact(text); safe != text {
		cause = &redactedError{text: safe, cause: cause}
	}
	return &transportError{method: spec.method, path: c.redact(spec.path), err: cause}
}

// decode turns one response into either an *APIError or the payload to read.
func (c *Client) decode(spec request, status int, header http.Header, body []byte) (*APIError, json.RawMessage) {
	retryAfter := parseRetryAfter(header.Get("Retry-After"), c.now())
	failure := func(code int, message, reason, requestID string) *APIError {
		return &APIError{
			Status: status, Code: code, Message: c.redact(message), Reason: c.redact(reason),
			RequestID: c.redact(requestIDFrom(header, requestID)), RetryAfter: retryAfter, op: spec.op,
		}
	}
	unified := func() *APIError {
		var parsed unifiedError
		if json.Unmarshal(body, &parsed) != nil || parsed.Error == nil {
			return nil
		}
		apiErr := failure(0, parsed.Error.Message, "", "")
		apiErr.Type, apiErr.ErrorCode = c.redact(parsed.Error.Type), c.redact(parsed.Error.Code)
		return apiErr
	}

	if spec.dialect == unifiedSurface {
		if status/100 == 2 {
			return nil, body
		}
		if apiErr := unified(); apiErr != nil {
			return apiErr, nil
		}
		// A few /v1 failures (an invalid task-list filter) answer in the envelope; read it rather
		// than lose the code and reason.
		var env envelope
		if json.Unmarshal(body, &env) == nil && env.Code != 0 {
			return failure(env.Code, env.Msg, failureReason(env.Data), env.RequestID), nil
		}
		return failure(0, fmt.Sprintf("unexpected response: %s", snippet(body)), "", ""), nil
	}

	var env envelope
	// code is always non-zero, which makes it double as the test for "is this our envelope".
	if json.Unmarshal(body, &env) != nil || env.Code == 0 {
		if status/100 != 2 {
			if apiErr := unified(); apiErr != nil {
				return apiErr, nil
			}
		}
		// Not an envelope - usually an HTML error page from an edge network.
		return failure(0, fmt.Sprintf("response was not the SparkRay envelope: %s", snippet(body)), "", ""), nil
	}
	if status/100 != 2 || env.Code != CodeSuccess {
		return failure(env.Code, env.Msg, failureReason(env.Data), env.RequestID), nil
	}
	return nil, env.Data
}

// requestIDFrom prefers the request ID in the body, then the response headers.
func requestIDFrom(header http.Header, fromBody string) string {
	if fromBody != "" {
		return fromBody
	}
	if id := header.Get("X-SparkRay-Request-Id"); id != "" {
		return id
	}
	return header.Get("X-Request-Id")
}

// newRequest builds an authenticated API request.
func (c *Client) newRequest(ctx context.Context, spec request) (*http.Request, error) {
	var payload io.Reader
	if spec.body != nil {
		raw, err := json.Marshal(spec.body)
		if err != nil {
			return nil, fmt.Errorf("encoding the request body: %w", err)
		}
		payload = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, spec.method, c.baseURL+spec.path, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("User-Agent", UserAgent)
	if spec.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// Caller headers are written last, so they override any default above, including the
	// User-Agent - anyone embedding this client in their own SDK needs that.
	for name, value := range spec.headers {
		req.Header.Set(name, value)
	}
	return req, nil
}

// attempt performs exactly one HTTP round trip under its own deadline.
func (c *Client) attempt(ctx context.Context, spec request) (_ int, _ http.Header, _ []byte, err error) {
	timeout := spec.timeout
	if timeout == 0 {
		timeout = c.requestTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := c.newRequest(ctx, spec)
	if err != nil {
		return 0, nil, nil, err
	}
	if ctx.Err() == nil {
		// From here on a failure no longer proves that the server never saw the request.
		defer func() {
			if err != nil {
				spec.outcome.unanswered()
			}
		}()
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	// Read ceiling: a broken intermediary can emit bytes indefinitely.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return 0, nil, nil, err
	}
	if len(body) > maxResponseBytes {
		return 0, nil, nil, fmt.Errorf("response exceeded %d bytes", maxResponseBytes)
	}
	return resp.StatusCode, resp.Header, body, nil
}

// backoff waits as long as the server asked (with +0..25% positive jitter so
// synchronized clients spread out), and otherwise doubles from 0.5 s with
// jitter, capped at 8 s.
func (c *Client) backoff(attempt int, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return c.positiveJitter(retryAfter, 0.25)
	}
	delay := time.Duration(1<<uint(min(attempt, 16))) * baseRetryDelay
	if delay <= 0 || delay > maxRetryDelay {
		delay = maxRetryDelay
	}
	return min(c.jitter(delay), maxRetryDelay)
}

// canWaitFor reports whether a Retry-After delay, including its positive jitter, fits
// this call: not when the server asks for more than a minute, or for more than
// the context has left. Then the server's own answer is returned at once.
func (c *Client) canWaitFor(ctx context.Context, retryAfter time.Duration) bool {
	if retryAfter <= 0 {
		return true
	}
	if retryAfter > maxRetryAfter {
		return false
	}
	if deadline, ok := ctx.Deadline(); ok && retryAfter > time.Until(deadline) {
		return false
	}
	return true
}

// failureReason reads data.reason from a failure envelope. Any non-empty
// string is kept verbatim, so a reason the server adds later still reaches the
// caller.
func failureReason(data json.RawMessage) string {
	if len(data) == 0 {
		return ""
	}
	var shape struct {
		Reason json.RawMessage `json:"reason"`
	}
	if json.Unmarshal(data, &shape) != nil || len(shape.Reason) == 0 {
		return ""
	}
	var reason string
	if json.Unmarshal(shape.Reason, &reason) != nil {
		return ""
	}
	return reason
}

// jitter spreads a delay over ±20 percent.
func (c *Client) jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*c.rand()))
}

// pollJitter applies ±25 percent jitter after clamping so capped poll intervals
// stay spread across concurrent callers.
func (c *Client) pollJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	jittered := time.Duration(math.Round(float64(d) * (0.75 + 0.5*c.rand())))
	if jittered <= 0 {
		return time.Nanosecond
	}
	return jittered
}

// positiveJitter adds 0..maxFraction positive jitter so callers never wake
// earlier than a server-requested Retry-After or poll hint.
func (c *Client) positiveJitter(d time.Duration, maxFraction float64) time.Duration {
	if d <= 0 || maxFraction <= 0 {
		return d
	}
	return time.Duration(math.Round(float64(d) * (1.0 + c.rand()*maxFraction)))
}

// parsePollAfterMs reads X-SparkRay-Poll-After-Ms and clamps it safely to
// [minPollAfterHint, maxPollAfterHint] before converting to time.Duration so
// huge header values cannot overflow int64. Invalid or non-positive values return 0.
func parsePollAfterMs(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	ms, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(ms) || math.IsInf(ms, 0) || ms <= 0 {
		return 0
	}
	if ms <= float64(minPollAfterHint/time.Millisecond) {
		return minPollAfterHint
	}
	if ms >= float64(maxPollAfterHint/time.Millisecond) {
		return maxPollAfterHint
	}
	return time.Duration(math.Round(ms)) * time.Millisecond
}

// parseRetryAfter reads the header in both of its documented forms: a count of
// seconds (integer or decimal), or an HTTP date. Values are clamped before
// scaling to time.Duration so huge numeric headers cannot overflow int64.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		if seconds >= maxParsedRetryAfterSeconds {
			return maxParsedRetryAfterSeconds * time.Second
		}
		return time.Duration(seconds) * time.Second
	}
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && !math.IsNaN(seconds) && !math.IsInf(seconds, 0) {
		if seconds <= 0 {
			return 0
		}
		if seconds >= maxParsedRetryAfterSeconds {
			return maxParsedRetryAfterSeconds * time.Second
		}
		return time.Duration(math.Round(seconds * float64(time.Second)))
	}
	if when, err := http.ParseTime(value); err == nil {
		if delay := when.Sub(now); delay > 0 {
			if delay > maxParsedRetryAfterSeconds*time.Second {
				return maxParsedRetryAfterSeconds * time.Second
			}
			return delay
		}
	}
	return 0
}

// sleepWithContext waits, or gives up early when the context ends.
func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// snippet renders the start of an unexpected body on one line, so that an edge
// network's HTML page is readable in a log without flooding it.
func snippet(body []byte) string {
	const limit = 200
	if len(body) > 4*limit {
		body = body[:4*limit]
	}
	runes := []rune(strings.Join(strings.Fields(string(body)), " "))
	if len(runes) == 0 {
		return "(empty body)"
	}
	if len(runes) > limit {
		return string(runes[:limit]) + "…"
	}
	return string(runes)
}

// isLoopback reports whether a host is this machine.
func isLoopback(host string) bool {
	host = strings.ToLower(strings.Trim(host, "[]"))
	return host == "localhost" || host == "::1" || strings.HasPrefix(host, "127.")
}
