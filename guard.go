package sparkray

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// The spend guard: quote (free, read-only) → check → create (paid).
//
// A quote is usable only when amountUsd (falling back to amount) is present,
// parses as a decimal and is greater than zero. Anything else means "no
// price", and the guard fails closed: nothing is created. The worst case is
// max(amountUsd, maxAmountUsd) when maxAmountUsd is present and parseable.
// A guarded create sends expectedCost = amountUsd exactly as quoted, so the
// server refuses (ErrPriceChanged) rather than reserve more; this package never
// resubmits at a higher price on its own. Money is compared in integer
// nano-dollars, never in binary floating point.

// GuardOptions tunes CreateTaskGuarded.
type GuardOptions struct {
	// MaxCostUSD is an optional ceiling, a decimal USD string such as "0.25".
	// When it is set, a quote whose worst case is above it is refused with
	// *BudgetExceededError and nothing is created. A malformed ceiling is an
	// error before anything is sent.
	MaxCostUSD string
	// IdempotencyKey is passed to CreateTask; empty mints a fresh one.
	IdempotencyKey string
}

// CheckQuote applies the spend guard to a quote you already hold. It returns
// the expectedCost to send with the create (amountUsd exactly as quoted), or
// *QuoteUnusableError when the quote has no usable price, or
// *BudgetExceededError when its worst case is above maxCostUSD. Leave
// maxCostUSD empty for no ceiling; the usable-price check always applies.
func CheckQuote(quote *Quote, maxCostUSD string) (string, error) {
	ceiling, hasCeiling, err := parseCeiling(maxCostUSD)
	if err != nil {
		return "", err
	}
	return checkQuote(quote, maxCostUSD, ceiling, hasCeiling)
}

func parseCeiling(maxCostUSD string) (int64, bool, error) {
	text := strings.TrimSpace(maxCostUSD)
	if text == "" {
		return 0, false, nil
	}
	nanos, err := parseNanoUSD(text)
	if err != nil || nanos < 0 {
		return 0, false, fmt.Errorf("sparkray: MaxCostUSD must be a non-negative decimal USD amount, got %q", maxCostUSD)
	}
	return nanos, true, nil
}

func checkQuote(quote *Quote, maxCostUSD string, ceiling int64, hasCeiling bool) (string, error) {
	if quote == nil {
		return "", &QuoteUnusableError{Problem: "no quote"}
	}
	unusable := func(problem string) error {
		return &QuoteUnusableError{Model: quote.Model, Problem: problem, Quote: quote}
	}
	quoted := strings.TrimSpace(quote.AmountUSD)
	if quoted == "" {
		quoted = strings.TrimSpace(quote.Amount)
	}
	if quoted == "" {
		return "", unusable("no amountUsd")
	}
	amount, err := parseNanoUSD(quoted)
	if err != nil {
		return "", unusable(fmt.Sprintf("amountUsd %q is not a decimal amount", quoted))
	}
	if amount <= 0 {
		return "", unusable(fmt.Sprintf("amountUsd %q is not above zero", quoted))
	}

	worst, worstText := amount, quoted
	if text := strings.TrimSpace(quote.MaxAmountUSD); text != "" {
		if maxAmount, err := parseNanoUSD(text); err == nil && maxAmount > worst {
			worst, worstText = maxAmount, text
		}
	}
	if hasCeiling && worst > ceiling {
		return "", &BudgetExceededError{
			Model: quote.Model, MaxCostUSD: maxCostUSD, WorstCaseUSD: worstText, Quote: quote,
		}
	}
	return quoted, nil
}

// CreateTaskGuarded quotes the request (free), applies the spend guard and
// only then creates the task (paid), sending the quoted amount as
// expectedCost. It returns the quote it acted on together with the result.
//
// Nothing is created when the quote call fails (including
// ErrPricingUnavailable on a 503), when the quote has no usable price
// (ErrQuoteUnusable), or when its worst case is above opts.MaxCostUSD
// (ErrBudgetExceeded). When the price rises between quote and create, the
// server refuses with ErrPriceChanged and nothing is created; quote again and
// decide again. On a create that failed after it was sent, errors.As finds a
// *CreateError, as for CreateTask.
func (c *Client) CreateTaskGuarded(ctx context.Context, input CreateTaskInput, opts GuardOptions) (*CreateTaskResult, *Quote, error) {
	ceiling, hasCeiling, err := parseCeiling(opts.MaxCostUSD)
	if err != nil {
		return nil, nil, err
	}
	quote, err := c.Quote(ctx, input)
	if err != nil {
		return nil, nil, err
	}
	expected, err := checkQuote(quote, opts.MaxCostUSD, ceiling, hasCeiling)
	if err != nil {
		return nil, quote, err
	}
	input.ExpectedCost = expected
	result, err := c.CreateTask(ctx, input, opts.IdempotencyKey)
	if err != nil {
		return nil, quote, err
	}
	return result, quote, nil
}

// RunOptions tunes Run.
type RunOptions struct {
	// MaxCostUSD and IdempotencyKey are as in GuardOptions.
	MaxCostUSD     string
	IdempotencyKey string
	// Wait tunes the polling after the create.
	Wait WaitOptions
}

// Run is the whole paid flow in one call: CreateTaskGuarded, then
// WaitForTerminal. It returns the terminal task; a task that ended failed,
// expired or canceled is returned together with its *TaskFailedError.
//
// That is the only error a task comes with: after any other one the returned
// Task is nil, and the task may still be running. Once it is accepted every
// error names it. When the wait runs out the error is *WaitTimeoutError; when
// the context ends or a poll is refused, errors.As finds a *WaitError. Both
// carry the task ID and the idempotency key. The task keeps running and is
// billed normally. Poll it again with WaitForTerminal; never call Run again for
// the same work.
//
// On a create that failed after it was sent, errors.As finds a *CreateError with
// the idempotency key that was used.
func (c *Client) Run(ctx context.Context, input CreateTaskInput, opts RunOptions) (*Task, error) {
	created, quote, err := c.CreateTaskGuarded(ctx, input, GuardOptions{
		MaxCostUSD: opts.MaxCostUSD, IdempotencyKey: opts.IdempotencyKey,
	})
	if err != nil {
		return nil, err
	}
	if created.TaskID == "" {
		expected, _ := CheckQuote(quote, "")
		return nil, &CreateError{
			IdempotencyKey: created.IdempotencyKey, ExpectedCost: expected, OutcomeUnknown: true,
			Err: errors.New("sparkray: the create response carried no task ID"),
		}
	}
	task, err := c.WaitForTerminal(ctx, created.TaskID, opts.Wait)
	if err == nil {
		err = task.Err()
		var failed *TaskFailedError
		if errors.As(err, &failed) {
			failed.IdempotencyKey = created.IdempotencyKey
		}
		return task, err
	}
	// The task exists and is billed, so the error names it. No Task goes with it: callers read a Task
	// next to an error as one that ended and may be submitted again.
	var timeout *WaitTimeoutError
	if errors.As(err, &timeout) {
		timeout.IdempotencyKey = created.IdempotencyKey
		return nil, err
	}
	failure := &WaitError{TaskID: created.TaskID, IdempotencyKey: created.IdempotencyKey, Err: err}
	if refusal, ok := err.(*APIError); ok {
		return nil, refusal.ofPaidCall(failure)
	}
	return nil, failure
}
