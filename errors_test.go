package sparkray

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Each server failure, in either dialect, must land on exactly the sentinels that describe it.
func TestErrorClassificationCoversBothDialects(t *testing.T) {
	all := []error{
		ErrAuthentication, ErrPermission, ErrModelNotAllowed, ErrIPNotAllowed, ErrMissingCapability,
		ErrModelUnavailable, ErrEmailNotVerified,
		ErrInsufficientBalance, ErrSpendCapExceeded, ErrPriceChanged, ErrIdempotencyConflict,
		ErrRateLimited, ErrConcurrencyLimit, ErrNotFound, ErrPricingUnavailable,
	}
	cases := []struct {
		name string
		err  *APIError
		want []error
	}{
		{"v1 401", &APIError{Status: 401, Type: "authentication_error", ErrorCode: "invalid_api_key"}, []error{ErrAuthentication}},
		{"job 401", &APIError{Status: 401, Code: 401}, []error{ErrAuthentication}},
		{"v1 403 capability", &APIError{Status: 403, Type: "permission_error", ErrorCode: "forbidden", Message: "this key lacks read_usage"}, []error{ErrPermission, ErrMissingCapability}},
		{"job 403 capability", &APIError{Status: 403, Code: 403}, []error{ErrPermission, ErrMissingCapability}},
		{"job 40301", &APIError{Status: 403, Code: 40301}, []error{ErrPermission, ErrModelNotAllowed}},
		{"v1 model_not_allowed", &APIError{Status: 403, ErrorCode: "model_not_allowed"}, []error{ErrPermission, ErrModelNotAllowed}},
		{"v1 model message", &APIError{Status: 403, ErrorCode: "task_creation_failed", Message: "model not allowed for this API key"}, []error{ErrPermission, ErrModelNotAllowed}},
		{"job 40302", &APIError{Status: 403, Code: 40302}, []error{ErrPermission, ErrIPNotAllowed}},
		{"v1 IP message", &APIError{Status: 403, ErrorCode: "forbidden", Message: "client IP not allowed for this key"}, []error{ErrPermission, ErrIPNotAllowed}},
		{"v1 IP message as sent", &APIError{Status: 403, ErrorCode: "forbidden", Message: "client IP not allowed for this API key"}, []error{ErrPermission, ErrIPNotAllowed}},
		{"v1 capability message as sent", &APIError{Status: 403, ErrorCode: "forbidden", Message: "operation not available to this API key"}, []error{ErrPermission, ErrMissingCapability}},
		{"job 40303", &APIError{Status: 403, Code: 40303}, []error{ErrPermission, ErrModelUnavailable}},
		{"v1 model unavailable message", &APIError{Status: 403, ErrorCode: "forbidden", Message: "This model isn't available on this account."}, []error{ErrPermission, ErrModelUnavailable}},
		{"job 40310", &APIError{Status: 403, Code: 40310, Message: "Please verify your email address before uploading files."}, []error{ErrPermission, ErrEmailNotVerified}},
		{"v1 balance as sent", &APIError{Status: 402, ErrorCode: "insufficient_balance", Message: "Your balance is too low for this request."}, []error{ErrInsufficientBalance}},
		{"job 40201", &APIError{Status: 402, Code: 40201}, []error{ErrInsufficientBalance}},
		{"v1 insufficient message", &APIError{Status: 402, ErrorCode: "task_creation_failed", Message: "insufficient balance"}, []error{ErrInsufficientBalance}},
		{"v1 insufficient_balance", &APIError{Status: 402, ErrorCode: "insufficient_balance"}, []error{ErrInsufficientBalance}},
		{"job 40202", &APIError{Status: 402, Code: 40202}, []error{ErrSpendCapExceeded}},
		{"v1 spend cap at auth", &APIError{Status: 402, Type: "insufficient_quota", ErrorCode: "spend_cap_exceeded"}, []error{ErrSpendCapExceeded}},
		{"v1 spend cap message", &APIError{Status: 402, ErrorCode: "task_creation_failed", Message: "monthly spend cap exceeded"}, []error{ErrSpendCapExceeded}},
		{"job 40901", &APIError{Status: 409, Code: 40901}, []error{ErrPriceChanged}},
		{"v1 price message", &APIError{Status: 409, ErrorCode: "task_creation_failed", Message: "review the updated price"}, []error{ErrPriceChanged}},
		{"v1 idempotency", &APIError{Status: 409, ErrorCode: "task_creation_failed", Message: "use a new idempotency key for a different request"}, []error{ErrIdempotencyConflict}},
		{"job idempotency", &APIError{Status: 409, Code: 409, Message: "idempotency key reused for a different request"}, []error{ErrIdempotencyConflict}},
		{"job retry unavailable", &APIError{Status: 409, Code: 409, Reason: ReasonRetryUnavailable}, nil},
		{"v1 429", &APIError{Status: 429, Type: "rate_limit_error", ErrorCode: "rate_limit_exceeded"}, []error{ErrRateLimited}},
		{"job 42901", &APIError{Status: 429, Code: 42901}, []error{ErrConcurrencyLimit}},
		{"v1 concurrency message", &APIError{Status: 429, ErrorCode: "task_creation_failed", Message: "too many active tasks, wait for a running task to finish"}, []error{ErrConcurrencyLimit}},
		{"v1 404", &APIError{Status: 404, ErrorCode: "not_found"}, []error{ErrNotFound}},
		{"quote 503", &APIError{Status: 503, Code: 503, op: opQuote}, []error{ErrPricingUnavailable}},
		{"create 503 pricing", &APIError{Status: 503, ErrorCode: "task_creation_failed", Message: "pricing is temporarily unavailable; please retry shortly", op: opCreate}, []error{ErrPricingUnavailable}},
		{"create 503 model", &APIError{Status: 503, ErrorCode: "task_creation_failed", Message: "this model is temporarily unavailable; please retry shortly", op: opCreate}, nil},
		{"read 503", &APIError{Status: 503, Code: 503}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, sentinel := range all {
				want := false
				for _, w := range tc.want {
					want = want || w == sentinel
				}
				if got := errors.Is(tc.err, sentinel); got != want {
					t.Errorf("errors.Is(%v, %v) = %v, want %v", tc.err, sentinel, got, want)
				}
			}
		})
	}
}

func TestRetryableFollowsTheRetryTable(t *testing.T) {
	for status, want := range map[int]bool{400: false, 401: false, 402: false, 403: false, 404: false, 409: false, 410: false, 429: true, 500: true, 502: true, 503: true, 504: true} {
		if got := (&APIError{Status: status}).Retryable(); got != want {
			t.Errorf("status %d: Retryable = %v", status, got)
		}
	}
	if (&APIError{Status: 429, Code: CodeTooManyActiveTasks}).Retryable() {
		t.Error("the concurrency limit is retried")
	}
}

func TestErrorTextCarriesEveryDetail(t *testing.T) {
	text := (&APIError{Status: 409, Code: 409, Type: "invalid_request_error", ErrorCode: "purge_failed", Reason: "RETRY_UNAVAILABLE", Message: "no", RequestID: "req_1"}).Error()
	for _, part := range []string{"no", "code 409", "code purge_failed", "type invalid_request_error", "reason RETRY_UNAVAILABLE", "HTTP 409", "request_id req_1"} {
		if !strings.Contains(text, part) {
			t.Errorf("%q lacks %q", text, part)
		}
	}
	if text := (&APIError{}).Error(); text != "sparkray: request failed" {
		t.Errorf("empty error = %q", text)
	}
	if text := (&QuoteUnusableError{Model: "m", Problem: "no amountUsd"}).Error(); !strings.Contains(text, "no amountUsd") {
		t.Errorf("%q", text)
	}
	if text := (&BudgetExceededError{Model: "m", MaxCostUSD: "1", WorstCaseUSD: "2"}).Error(); !strings.Contains(text, "2 USD") {
		t.Errorf("%q", text)
	}
	timeout := &WaitTimeoutError{TaskID: "sr_1", Timeout: time.Minute, LastState: "running"}
	if !strings.Contains(timeout.Error(), "sr_1") || !errors.Is(timeout, context.DeadlineExceeded) {
		t.Errorf("%v", timeout)
	}
	if text := (&TaskFailedError{}).Error(); text == "" || (&TaskFailedError{}).TaskID() != "" || (&TaskFailedError{}).Settled() {
		t.Errorf("an empty TaskFailedError misbehaves: %q", text)
	}
	cause := errors.New("reset")
	interrupted := &StreamError{Interrupted: true, Err: cause, TaskID: "sr_s"}
	if !errors.Is(interrupted, cause) || !strings.Contains(interrupted.Error(), "reset") {
		t.Errorf("%v", interrupted)
	}
	transport := &transportError{method: "GET", path: "/v1/tasks/x", err: cause}
	if !errors.Is(transport, cause) || !strings.Contains(transport.Error(), "GET /v1/tasks/x") {
		t.Errorf("%v", transport)
	}
}

func TestReasonsAndCodes(t *testing.T) {
	if len(errorReasons) != 7 || CodeQuoteRejected != CodePriceChanged {
		t.Errorf("reasons %v", errorReasons)
	}
}
