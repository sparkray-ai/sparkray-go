package sparkray

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Sentinel errors. Every error this package returns can be tested against
// them with errors.Is; the concrete types (*APIError, *QuoteUnusableError,
// *BudgetExceededError, *CreateError, *WaitError, *WaitTimeoutError,
// *TaskFailedError, *StreamError) carry the details and are recovered with
// errors.As. A call the server refused is always an *APIError itself; on a paid
// call errors.As also finds its *CreateError or *WaitError.
//
// A server error is classified from its HTTP status and machine-readable code
// first. The stable English messages listed in the API contract are only a
// fallback for responses that carry no finer code, so a localized message never
// changes the classification of an error that has one.
var (
	// ErrAuthentication: the API key is missing, malformed, unknown, revoked or
	// expired, or the account is inactive (HTTP 401).
	ErrAuthentication = errors.New("sparkray: authentication failed")
	// ErrPermission: the request is not permitted (HTTP 403). ErrModelNotAllowed,
	// ErrIPNotAllowed, ErrModelUnavailable, ErrEmailNotVerified and
	// ErrMissingCapability are refinements of it, so a check for ErrPermission
	// matches all of them.
	ErrPermission = errors.New("sparkray: permission denied")
	// ErrModelNotAllowed: the key is restricted to other models.
	ErrModelNotAllowed = fmt.Errorf("%w: model not allowed for this API key", ErrPermission)
	// ErrIPNotAllowed: the client IP is not on the key's allow list.
	ErrIPNotAllowed = fmt.Errorf("%w: client IP not allowed for this API key", ErrPermission)
	// ErrModelUnavailable: the model is not available on this account, whichever
	// key is used. Changing the key's permissions does not help.
	ErrModelUnavailable = fmt.Errorf("%w: model not available on this account", ErrPermission)
	// ErrEmailNotVerified: the account's email address is not verified, which
	// blocks uploads, file imports and creating API keys. Running models is not
	// affected, and changing the key's permissions does not help.
	ErrEmailNotVerified = fmt.Errorf("%w: email address not verified", ErrPermission)
	// ErrMissingCapability: the key lacks the capability this route needs
	// (run_models, read_tasks, read_usage, read_balance, read_assets,
	// manage_assets or purge_tasks). Topping up does not help; use a key that
	// has the permission.
	ErrMissingCapability = fmt.Errorf("%w: this key lacks the required permission", ErrPermission)
	// ErrInsufficientBalance: the balance cannot cover the reservation (HTTP 402).
	ErrInsufficientBalance = errors.New("sparkray: insufficient balance")
	// ErrSpendCapExceeded: a key or workspace spend cap is reached (HTTP 402).
	ErrSpendCapExceeded = errors.New("sparkray: spend cap exceeded")
	// ErrPriceChanged: the reservation would exceed the expectedCost that was
	// sent (HTTP 409). Nothing was created. Quote again and decide again; this
	// package never resubmits at a higher price on its own.
	ErrPriceChanged = errors.New("sparkray: price changed")
	// ErrIdempotencyConflict: the Idempotency-Key was already used for a
	// different request (HTTP 409). A changed request needs a new key.
	ErrIdempotencyConflict = errors.New("sparkray: idempotency key reused for a different request")
	// ErrRateLimited: the per-account request rate limit was hit (HTTP 429).
	ErrRateLimited = errors.New("sparkray: rate limited")
	// ErrConcurrencyLimit: too many tasks are active (HTTP 429). It clears only
	// when a running task finishes, so it is never retried automatically.
	ErrConcurrencyLimit = errors.New("sparkray: too many active tasks")
	// ErrNotFound: unknown resource, or a task created by another key (HTTP 404).
	ErrNotFound = errors.New("sparkray: not found")
	// ErrPricingUnavailable: no price can be produced right now (HTTP 503 on a
	// quote or a create). Retry later; never substitute a list price.
	ErrPricingUnavailable = errors.New("sparkray: pricing unavailable")

	// ErrQuoteUnusable: client-side spend guard. The quote carried no usable
	// amount, so the guarded create was refused before anything was sent.
	ErrQuoteUnusable = errors.New("sparkray: quote unusable")
	// ErrBudgetExceeded: client-side spend guard. The quoted worst case is
	// above the caller's MaxCostUSD, so nothing was created.
	ErrBudgetExceeded = errors.New("sparkray: quoted cost exceeds the maximum")
	// ErrWaitTimeout: the local wait ran out. The task keeps running and is
	// billed normally; resume polling with the task ID, never resubmit.
	ErrWaitTimeout = errors.New("sparkray: wait timed out")
	// ErrTaskFailed: the task ended failed, expired or canceled.
	ErrTaskFailed = errors.New("sparkray: task did not succeed")
	// ErrStreamFailed: the stream reported an error inside the event stream.
	ErrStreamFailed = errors.New("sparkray: stream failed")
	// ErrStreamInterrupted: the stream ended without its [DONE] marker.
	ErrStreamInterrupted = errors.New("sparkray: stream interrupted")
)

// Business codes worth naming. They travel in the job-surface envelope's code
// field (/api/v1/*) and refine the HTTP status, which several of them share.
const (
	CodeSuccess = 200
	// CodeUnsupportedCombination: a parameter, or this combination of
	// parameters, is not supported. Change the request; retrying does not help.
	CodeUnsupportedCombination = 40004
	CodeInsufficientBalance    = 40201
	// CodeSpendCapReached: a key or workspace spend cap (daily, monthly or
	// total) is reached.
	CodeSpendCapReached = 40202
	CodeModelNotAllowed = 40301
	CodeIPNotAllowed    = 40302
	// CodeModelUnavailable: the account, not the key, cannot use this model.
	CodeModelUnavailable = 40303
	// CodeEmailNotVerified: uploads, file imports and key creation need a
	// verified email address.
	CodeEmailNotVerified = 40310
	// CodePriceChanged: the reservation would exceed the expectedCost sent.
	CodePriceChanged = 40901
	// CodeQuoteRejected is the former name of CodePriceChanged.
	//
	// Deprecated: use CodePriceChanged. There is no quote ID or locked quote;
	// the code means the price went up versus expectedCost.
	CodeQuoteRejected         = CodePriceChanged
	CodeTooManyActiveTasks    = 42901
	CodeDependencyUnavailable = 503
)

// Machine reasons a job-surface error may carry in data.reason, surfaced as
// APIError.Reason. The server may add values; keep a default branch.
const (
	// ReasonInvalidFilter (400): a bad time range, filter or cursor.
	ReasonInvalidFilter = "INVALID_FILTER"
	// ReasonAssetUnavailable (400 on quote, 410 on downloads and assets): a
	// referenced upload, asset or output is not available.
	ReasonAssetUnavailable = "ASSET_UNAVAILABLE"
	// ReasonQuoteRequired (400): a retry's expectedCost is not a positive
	// decimal.
	ReasonQuoteRequired = "QUOTE_REQUIRED"
	// ReasonRetryUnavailable (409): the source task cannot be retried.
	ReasonRetryUnavailable = "RETRY_UNAVAILABLE"
	// ReasonRetryInBatch (409): retry the batch line instead.
	ReasonRetryInBatch = "RETRY_IN_BATCH"
	// ReasonLibraryFull (409): the asset library is full.
	ReasonLibraryFull = "LIBRARY_FULL"
	// ReasonConflict (409): the request does not match a saved operation.
	ReasonConflict = "CONFLICT"
)

// errorReasons is the set above. TestContractHasNotDrifted pins it to the
// contract.
var errorReasons = []string{
	ReasonInvalidFilter, ReasonAssetUnavailable, ReasonQuoteRequired,
	ReasonRetryUnavailable, ReasonRetryInBatch, ReasonLibraryFull, ReasonConflict,
}

// operation names an API call whose meaning changes how an error is classified.
type operation int

const (
	opOther operation = iota
	opQuote
	opCreate
)

// APIError is a call the server rejected. It covers both response dialects:
// the job surface (/api/v1/*, {code,msg,data,request_id} envelope) and the
// unified surface (/v1/*, {"error":{message,type,code}}). Recover it with
// errors.As, or test it against the sentinels with errors.Is.
type APIError struct {
	// Status is the HTTP status. It is 0 when no response was parsed.
	Status int
	// Code is the job-surface business code (for example 40201), and 0 on the
	// unified surface or when the body was not an envelope.
	Code int
	// Type and ErrorCode are error.type and error.code of a unified-surface
	// error (for example "permission_error" and "forbidden"); empty on the job
	// surface.
	Type      string
	ErrorCode string
	// Message is the server's explanation. Branch on the sentinels, Code,
	// ErrorCode or Reason rather than on this text.
	Message string
	// Reason is data.reason of a job-surface error, a stable machine-readable
	// refinement of Code (see the Reason* constants), passed through verbatim.
	Reason string
	// RequestID correlates this call with the server logs; quote it to support.
	RequestID string
	// RetryAfter is the server's own backoff request, 0 when absent.
	RetryAfter time.Duration

	op operation
	// paid is the *CreateError or *WaitError of the paid call this error ended.
	// It wraps the same error without this field, so neither leads back here.
	paid error
}

// ofPaidCall returns e as the error of a paid call. It is a copy: e itself may
// be in use elsewhere.
func (e *APIError) ofPaidCall(details error) *APIError {
	refusal := *e
	refusal.paid = details
	return &refusal
}

// As lets errors.As find the *CreateError or *WaitError of a refused paid call.
func (e *APIError) As(target any) bool {
	switch target := target.(type) {
	case **CreateError:
		if details, ok := e.paid.(*CreateError); ok {
			*target = details
			return true
		}
	case **WaitError:
		if details, ok := e.paid.(*WaitError); ok {
			*target = details
			return true
		}
	}
	return false
}

// Error is the refusal; on a paid call it also says how to recover.
func (e *APIError) Error() string {
	if e.paid != nil {
		return e.paid.Error()
	}
	message := e.Message
	if message == "" {
		message = "request failed"
	}
	parts := []string{"sparkray: " + message}
	if e.Code != 0 {
		parts = append(parts, fmt.Sprintf("code %d", e.Code))
	}
	if e.ErrorCode != "" {
		parts = append(parts, "code "+e.ErrorCode)
	}
	if e.Type != "" {
		parts = append(parts, "type "+e.Type)
	}
	if e.Reason != "" {
		parts = append(parts, "reason "+e.Reason)
	}
	if e.Status != 0 {
		parts = append(parts, fmt.Sprintf("HTTP %d", e.Status))
	}
	if e.RequestID != "" {
		parts = append(parts, "request_id "+e.RequestID)
	}
	return strings.Join(parts, ", ")
}

// Retryable reports whether sending the identical request again may succeed:
// a rate limit or a server-side failure. 402, 403, 404 and 409 never are, and
// neither is the concurrency limit, which clears only when a task finishes.
func (e *APIError) Retryable() bool {
	if e.concurrencyLimit() {
		return false
	}
	switch e.Status {
	case 429, 500, 502, 503, 504:
		return true
	}
	return false
}

func (e *APIError) says(fragment string) bool {
	return strings.Contains(strings.ToLower(e.Message), strings.ToLower(fragment))
}

func (e *APIError) concurrencyLimit() bool {
	return e.Code == CodeTooManyActiveTasks || (e.Status == 429 && e.says("too many active tasks"))
}

func (e *APIError) modelNotAllowed() bool {
	return e.Code == CodeModelNotAllowed || e.ErrorCode == "model_not_allowed" ||
		(e.Status == 403 && e.says("model not allowed"))
}

func (e *APIError) ipNotAllowed() bool {
	return e.Code == CodeIPNotAllowed || (e.Status == 403 && e.says("IP not allowed"))
}

// modelUnavailable also reads the message: the unified surface reports this case
// with the same "forbidden" code as a missing capability.
func (e *APIError) modelUnavailable() bool {
	return e.Code == CodeModelUnavailable ||
		(e.Status == 403 && e.Code == 0 && e.says("isn't available on this account"))
}

func (e *APIError) emailNotVerified() bool { return e.Code == CodeEmailNotVerified }

// Is classifies the error against the package sentinels.
func (e *APIError) Is(target error) bool {
	switch target {
	case ErrAuthentication:
		return e.Status == 401 || e.ErrorCode == "invalid_api_key"
	case ErrPermission:
		return e.Status == 403
	case ErrModelNotAllowed:
		return e.modelNotAllowed()
	case ErrIPNotAllowed:
		return e.ipNotAllowed()
	case ErrMissingCapability:
		return e.Status == 403 && !e.modelNotAllowed() && !e.ipNotAllowed() &&
			!e.modelUnavailable() && !e.emailNotVerified()
	case ErrModelUnavailable:
		return e.modelUnavailable()
	case ErrEmailNotVerified:
		return e.emailNotVerified()
	case ErrInsufficientBalance:
		return e.Code == CodeInsufficientBalance || e.ErrorCode == "insufficient_balance" ||
			(e.Status == 402 && e.Code == 0 && e.says("insufficient balance"))
	case ErrSpendCapExceeded:
		return e.Code == CodeSpendCapReached || e.ErrorCode == "spend_cap_exceeded" ||
			(e.Status == 402 && e.Code == 0 && e.says("spend cap exceeded"))
	case ErrPriceChanged:
		return e.Code == CodePriceChanged || (e.Status == 409 && e.Code == 0 && e.says("review the updated price"))
	case ErrIdempotencyConflict:
		return e.Status == 409 && e.Code != CodePriceChanged && e.Reason == "" && e.says("idempotency key")
	case ErrRateLimited:
		return e.Status == 429 && !e.concurrencyLimit()
	case ErrConcurrencyLimit:
		return e.concurrencyLimit()
	case ErrNotFound:
		return e.Status == 404
	case ErrPricingUnavailable:
		return e.Status == 503 && (e.op == opQuote || e.says("pricing is temporarily unavailable"))
	}
	return false
}

// QuoteUnusableError means the spend guard could not read a price from the
// quote — the amount was missing, empty, malformed, zero or negative — and so
// refused to create the task. Nothing was sent.
type QuoteUnusableError struct {
	Model string
	// Problem says what was wrong with the quoted amount.
	Problem string
	// Quote is the quote as received; nil when the quote call itself failed.
	Quote *Quote
}

func (e *QuoteUnusableError) Error() string {
	return fmt.Sprintf("sparkray: refusing to create a task for %q: the quote is unusable (%s); nothing was created",
		e.Model, e.Problem)
}

// Is matches ErrQuoteUnusable.
func (e *QuoteUnusableError) Is(target error) bool { return target == ErrQuoteUnusable }

// BudgetExceededError means the quoted worst case is above the caller's
// ceiling. Nothing was created.
type BudgetExceededError struct {
	Model string
	// MaxCostUSD is the ceiling the caller set.
	MaxCostUSD string
	// WorstCaseUSD is max(amountUsd, maxAmountUsd) of the quote.
	WorstCaseUSD string
	Quote        *Quote
}

func (e *BudgetExceededError) Error() string {
	return fmt.Sprintf("sparkray: refusing to create a task for %q: quoted worst case %s USD is above the maximum of %s USD; nothing was created",
		e.Model, e.WorstCaseUSD, e.MaxCostUSD)
}

// Is matches ErrBudgetExceeded.
func (e *BudgetExceededError) Is(target error) bool { return target == ErrBudgetExceeded }

// CreateError is what errors.As finds on a create that failed after its request
// was sent: by CreateTask, CreateTaskGuarded, Run, RetryTask or RetryTaskWith. A
// failed EnhancePrompt has one too; see there for what the key does for it. It
// carries the Idempotency-Key that was used, including one minted by this
// package. When the server refused the create, the returned error is the
// *APIError; without a usable answer it is the *CreateError, which wraps the
// cause, such as the context error.
//
// When OutcomeUnknown is true the task may exist and be billed. Send the
// identical request again under IdempotencyKey: the server answers with the
// original task instead of creating a second one. After CreateTaskGuarded or
// Run that means CreateTask with the same input, ExpectedCost set to the value
// here, and this key.
type CreateError struct {
	// IdempotencyKey is the key every attempt of this create was sent under.
	IdempotencyKey string
	// ExpectedCost is the expectedCost that was sent, empty when there was none.
	// It is part of the request a key belongs to.
	ExpectedCost string
	// TaskID is set when the server accepted the task but its response could not
	// be read. Poll it with WaitForTerminal; there is nothing to resend.
	TaskID string
	// OutcomeUnknown is true when at least one attempt ended without a clear
	// answer: a timeout, a dropped connection, a canceled context, a 408, a 5xx
	// or an unreadable success response. It stays true when a later attempt was
	// refused, because that refusal says nothing about the earlier attempt.
	OutcomeUnknown bool
	// Err is the cause.
	Err error

	// rewrite marks a failure of EnhancePrompt, which has no task to speak of.
	rewrite bool
}

func (e *CreateError) Error() string {
	switch {
	case e.rewrite && e.OutcomeUnknown:
		return fmt.Sprintf("%v; the rewrite may have been charged: send the identical request again with idempotency key %q to get its result without paying again; a 409 means it is still running or failed without a charge, so if that lasts longer than a minute use a new key",
			e.Err, e.IdempotencyKey)
	case e.rewrite && e.rewriteFailed():
		return fmt.Sprintf("%v; the rewrite failed without a charge, and its idempotency key only gives a 409 from now on: back off, then send the request again with a new key",
			e.Err)
	case e.TaskID != "":
		return fmt.Sprintf("%v; task %s was created and is billed normally: read it with this ID, do not resubmit",
			e.Err, e.TaskID)
	case e.OutcomeUnknown:
		same := "the identical request"
		if e.ExpectedCost != "" {
			same += fmt.Sprintf(" (ExpectedCost %q)", e.ExpectedCost)
		}
		return fmt.Sprintf("%v; the task may have been created: send %s again with idempotency key %q to get the original task back without paying twice",
			e.Err, same, e.IdempotencyKey)
	}
	return e.Err.Error()
}

// rewriteFailed reports the server's answer that the rewrite failed for good.
func (e *CreateError) rewriteFailed() bool {
	refusal, ok := e.Err.(*APIError)
	return ok && refusal.Reason == reasonEnhancementFailed
}

// Unwrap returns the cause.
func (e *CreateError) Unwrap() error { return e.Err }

// WaitError is what errors.As finds when Run created the task but waiting for it
// failed: the context ended, or a poll was refused. The task keeps running and
// is billed normally. Read it later with GetTask or WaitForTerminal; never
// resubmit. When the server refused the poll, the returned error is the
// *APIError; otherwise it is the *WaitError, which wraps the cause, so
// errors.Is(err, context.DeadlineExceeded) still holds.
type WaitError struct {
	TaskID string
	// IdempotencyKey is the key the task was created under.
	IdempotencyKey string
	// Err is the cause.
	Err error
}

func (e *WaitError) Error() string {
	return fmt.Sprintf("sparkray: task %s was created and is billed normally; read the result with this ID, do not resubmit: %v",
		e.TaskID, e.Err)
}

// Unwrap returns the cause.
func (e *WaitError) Unwrap() error { return e.Err }

// WaitTimeoutError means a local polling deadline elapsed. It is not evidence
// that the task failed: the task keeps running and is billed normally, so keep
// TaskID and resume polling later instead of submitting the work twice.
type WaitTimeoutError struct {
	TaskID    string
	Timeout   time.Duration
	LastState string
	// IdempotencyKey is the key the task was created under. Only Run sets it.
	IdempotencyKey string
}

func (e *WaitTimeoutError) Error() string {
	return fmt.Sprintf(
		"sparkray: task %s did not finish within the local %s wait (last state %q); it is still running — poll it again, do not resubmit",
		e.TaskID, e.Timeout, e.LastState,
	)
}

// Unwrap lets errors.Is(err, context.DeadlineExceeded) recognise this.
func (e *WaitTimeoutError) Unwrap() error { return contextDeadlineExceeded }

// Is matches ErrWaitTimeout.
func (e *WaitTimeoutError) Is(target error) bool { return target == ErrWaitTimeout }

// TaskFailedError reports a task that ended failed, expired or canceled.
type TaskFailedError struct {
	Task *Task
	// IdempotencyKey is the key the task was created under. Only Run sets it.
	IdempotencyKey string
}

func (e *TaskFailedError) Error() string {
	if e.Task == nil {
		return "sparkray: task did not succeed"
	}
	text := fmt.Sprintf("sparkray: task %s ended %s", e.Task.TaskID, e.Task.State)
	if e.Task.ErrorCode != "" {
		text += " (" + e.Task.ErrorCode + ")"
	}
	if e.Task.ErrorMessage != "" {
		text += ": " + e.Task.ErrorMessage
	}
	return text
}

// Is matches ErrTaskFailed.
func (e *TaskFailedError) Is(target error) bool { return target == ErrTaskFailed }

// TaskID, ErrorCode, ErrorMessage, Settled and Cost expose the terminal record.
func (e *TaskFailedError) TaskID() string {
	return e.taskField(func(t *Task) string { return t.TaskID })
}
func (e *TaskFailedError) ErrorCode() string {
	return e.taskField(func(t *Task) string { return t.ErrorCode })
}
func (e *TaskFailedError) ErrorMessage() string {
	return e.taskField(func(t *Task) string { return t.ErrorMessage })
}
func (e *TaskFailedError) Cost() string { return e.taskField(func(t *Task) string { return t.Cost }) }

// Settled reports whether Cost is final.
func (e *TaskFailedError) Settled() bool { return e.Task != nil && e.Task.Settled }

func (e *TaskFailedError) taskField(read func(*Task) string) string {
	if e.Task == nil {
		return ""
	}
	return read(e.Task)
}

// StreamError is a failure after a stream started: an error event inside the
// stream (Interrupted false, matches ErrStreamFailed) or an end of stream
// without the [DONE] marker (Interrupted true, matches ErrStreamInterrupted).
// Either way the request was paid for; it is never retried automatically.
type StreamError struct {
	// TaskID is the X-SparkRay-Task-Id of the stream, when the server sent one.
	TaskID string
	// Partial is the text received before the failure.
	Partial string
	// Message, Type and Code come from the error event, when there was one.
	Message string
	Type    string
	Code    string
	// Interrupted is true when the stream ended without [DONE].
	Interrupted bool
	// Err is the underlying read error of an interrupted stream, if any.
	Err error
}

func (e *StreamError) Error() string {
	var text string
	if e.Interrupted {
		text = "sparkray: stream interrupted before [DONE]"
	} else {
		text = "sparkray: stream failed"
		if e.Message != "" {
			text += ": " + e.Message
		}
	}
	if e.Err != nil {
		text += ": " + e.Err.Error()
	}
	if e.TaskID != "" {
		text += " (task " + e.TaskID + ")"
	}
	return text
}

// Unwrap exposes the read error of an interrupted stream.
func (e *StreamError) Unwrap() error { return e.Err }

// Is matches ErrStreamInterrupted or ErrStreamFailed.
func (e *StreamError) Is(target error) bool {
	if e.Interrupted {
		return target == ErrStreamInterrupted
	}
	return target == ErrStreamFailed
}

// transportError marks a failure that never produced an HTTP response: a
// refused connection, a reset, a per-attempt timeout. Waiting treats it as
// transient; it unwraps to the cause.
type transportError struct {
	method, path string
	err          error
}

func (e *transportError) Error() string {
	return fmt.Sprintf("sparkray: %s %s: %v", e.method, e.path, e.err)
}

func (e *transportError) Unwrap() error { return e.err }
