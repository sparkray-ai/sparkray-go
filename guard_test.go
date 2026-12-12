package sparkray

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func quoteData(fields string) scripted {
	return okData(`{"serverTime":"2026-12-12T10:00:00Z","model":"m","currency":"USD","unit":"per_image",
		"quantity":"1","priceType":"estimate"` + fields + `}`)
}

var guardInput = CreateTaskInput{Model: "m", Input: map[string]any{"prompt": "a lighthouse"}}

func TestAGuardedCreateSendsTheQuotedAmountAsExpectedCost(t *testing.T) {
	api := newScriptedAPI(t, quoteData(`,"amountUsd":"0.050000000","amount":"0.050000000"`), bare(202, acceptedJSON))
	result, quote, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{MaxCostUSD: "0.05"})
	if err != nil {
		t.Fatalf("CreateTaskGuarded: %v", err)
	}
	seen := api.requests()
	if len(seen) != 2 || seen[0].path() != "/api/v1/jobs/quote" || seen[1].path() != "/v1/tasks" {
		t.Fatalf("requests = %v", seen)
	}
	if fmt.Sprint(seen[0].json(t)) != "map[input:map[prompt:a lighthouse] model:m]" {
		t.Errorf("quote body = %s", seen[0].body)
	}
	// Exactly as quoted: the string is passed through, never re-rendered from a number.
	if got := seen[1].json(t)["expectedCost"]; got != "0.050000000" {
		t.Errorf("expectedCost = %v", got)
	}
	if quote.AmountUSD != "0.050000000" || quote.PriceType != "estimate" || quote.Quantity != "1" || result.TaskID != "sr_new" {
		t.Errorf("quote %+v, result %+v", quote, result)
	}
}

func TestTheGuardFailsClosedOnAnUnusableQuote(t *testing.T) {
	cases := map[string]string{
		"missing":          ``,
		"empty":            `,"amountUsd":"","amount":""`,
		"zero":             `,"amountUsd":"0","amount":"0"`,
		"zero with digits": `,"amountUsd":"0.000000000"`,
		"negative":         `,"amountUsd":"-0.05"`,
		"malformed":        `,"amountUsd":"about five cents"`,
		"exponent":         `,"amountUsd":"5e-2"`,
		"too precise":      `,"amountUsd":"0.0500000001"`,
		"leading plus":     `,"amountUsd":"+0.05"`,
	}
	for name, fields := range cases {
		t.Run(name, func(t *testing.T) {
			api := newScriptedAPI(t, quoteData(fields))
			_, quote, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{})
			var unusable *QuoteUnusableError
			if !errors.As(err, &unusable) || !errors.Is(err, ErrQuoteUnusable) {
				t.Fatalf("err = %v", err)
			}
			if unusable.Quote == nil || quote == nil || unusable.Model != "m" || !strings.Contains(err.Error(), "nothing was created") {
				t.Errorf("unusable = %+v", unusable)
			}
			if len(api.requests()) != 1 {
				t.Errorf("a task was created from an unusable quote: %v", api.requests())
			}
		})
	}
}

func TestTheGuardFallsBackToTheLegacyAmountField(t *testing.T) {
	api := newScriptedAPI(t, quoteData(`,"amount":"0.07"`), bare(202, acceptedJSON))
	if _, _, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := api.requests()[1].json(t)["expectedCost"]; got != "0.07" {
		t.Errorf("expectedCost = %v", got)
	}
}

func TestTheWorstCaseIsCheckedAgainstTheCeiling(t *testing.T) {
	cases := []struct {
		name, fields, ceiling, worst string
		allowed                      bool
	}{
		{"amount under", `,"amountUsd":"0.05"`, "0.10", "", true},
		{"amount equal", `,"amountUsd":"0.10"`, "0.10", "", true},
		{"amount over", `,"amountUsd":"0.100000001"`, "0.10", "0.100000001", false},
		{"max amount over", `,"amountUsd":"0.05","maxAmountUsd":"0.25"`, "0.10", "0.25", false},
		{"max amount under", `,"amountUsd":"0.05","maxAmountUsd":"0.08"`, "0.10", "", true},
		{"max amount malformed is ignored", `,"amountUsd":"0.05","maxAmountUsd":"n/a"`, "0.10", "", true},
		{"zero ceiling", `,"amountUsd":"0.000000001"`, "0", "0.000000001", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			answers := []scripted{quoteData(tc.fields)}
			if tc.allowed {
				answers = append(answers, bare(202, acceptedJSON))
			}
			api := newScriptedAPI(t, answers...)
			_, _, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{MaxCostUSD: tc.ceiling})
			if tc.allowed {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			var over *BudgetExceededError
			if !errors.As(err, &over) || !errors.Is(err, ErrBudgetExceeded) || over.WorstCaseUSD != tc.worst || over.MaxCostUSD != tc.ceiling {
				t.Fatalf("err = %v (%+v)", err, over)
			}
			if len(api.requests()) != 1 {
				t.Errorf("a task was created above the ceiling: %v", api.requests())
			}
		})
	}
}

func TestAMalformedCeilingSendsNothing(t *testing.T) {
	api := newScriptedAPI(t)
	for _, ceiling := range []string{"ten dollars", "-1", "1e2"} {
		if _, _, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{MaxCostUSD: ceiling}); err == nil {
			t.Errorf("ceiling %q was accepted", ceiling)
		}
		if _, err := CheckQuote(&Quote{AmountUSD: "1"}, ceiling); err == nil {
			t.Errorf("CheckQuote accepted ceiling %q", ceiling)
		}
	}
	if len(api.requests()) != 0 {
		t.Errorf("requests were sent: %v", api.requests())
	}
}

// On a price change the server refuses and nothing is created; the guard reports it and stops.
func TestAPriceChangeIsReportedAndNeverResubmitted(t *testing.T) {
	api := newScriptedAPI(t,
		quoteData(`,"amountUsd":"0.05"`),
		v1Failed(409, "api_error", "task_creation_failed", "review the updated price"),
	)
	_, quote, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{MaxCostUSD: "1"})
	if !errors.Is(err, ErrPriceChanged) || quote == nil {
		t.Fatalf("err = %v", err)
	}
	if len(api.requests()) != 2 || api.sleepCount() != 0 {
		t.Errorf("%d requests, %d sleeps; want one quote and one create", len(api.requests()), api.sleepCount())
	}
}

func TestPricingUnavailableBlocksTheSpend(t *testing.T) {
	api := newScriptedAPI(t, failed(503, 503, "", nil), failed(503, 503, "", nil), failed(503, 503, "", nil))
	_, _, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{MaxCostUSD: "1"})
	if !errors.Is(err, ErrPricingUnavailable) {
		t.Fatalf("err = %v", err)
	}
	for _, seen := range api.requests() {
		if seen.path() != "/api/v1/jobs/quote" {
			t.Errorf("%s was called although no price was available", seen.path())
		}
	}
	if len(api.requests()) != 3 {
		t.Errorf("the free quote was tried %d times, want 3", len(api.requests()))
	}
}

func TestAMalformedQuoteResponseBlocksTheSpend(t *testing.T) {
	api := newScriptedAPI(t, scripted{status: 200, body: `{"code":200,"msg":"success","data":{"amountUsd":5}}`})
	_, _, err := api.client(t).CreateTaskGuarded(context.Background(), guardInput, GuardOptions{})
	if err == nil || len(api.requests()) != 1 {
		t.Fatalf("err %v after %d requests", err, len(api.requests()))
	}
}

// Two guarded submits under the same key create one task: the second gets the original back.
func TestADuplicateGuardedSubmitWithTheSameKeyCreatesOnce(t *testing.T) {
	var mu sync.Mutex
	tasks := map[string]string{}
	var creates int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/jobs/quote" {
			_, _ = w.Write([]byte(`{"code":200,"msg":"success","data":{"model":"m","amountUsd":"0.05","amount":"0.05","currency":"USD","priceType":"estimate"}}`))
			return
		}
		creates++
		key := r.Header.Get("Idempotency-Key")
		if _, ok := tasks[key]; !ok {
			tasks[key] = fmt.Sprintf("sr_%d", len(tasks)+1)
		}
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"taskId":%q,"id":%q,"model":"m","state":"queued","estimatedCost":"0.05","createdAt":"2026-12-12T10:00:00Z"}`, tasks[key], tasks[key])
	}))
	defer server.Close()
	client, _ := New(Options{APIKey: testKey, BaseURL: server.URL})

	key, _ := NewIdempotencyKey()
	first, _, err := client.CreateTaskGuarded(context.Background(), guardInput, GuardOptions{IdempotencyKey: key})
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := client.CreateTaskGuarded(context.Background(), guardInput, GuardOptions{IdempotencyKey: key})
	if err != nil {
		t.Fatal(err)
	}
	if first.TaskID != second.TaskID || len(tasks) != 1 || creates != 2 {
		t.Errorf("first %s, second %s, %d distinct tasks", first.TaskID, second.TaskID, len(tasks))
	}
}

func TestCheckQuoteWithoutAQuote(t *testing.T) {
	if _, err := CheckQuote(nil, ""); !errors.Is(err, ErrQuoteUnusable) {
		t.Errorf("err = %v", err)
	}
	if expected, err := CheckQuote(&Quote{AmountUSD: " 0.5 "}, ""); err != nil || expected != "0.5" {
		t.Errorf("expected %q, err %v", expected, err)
	}
}

func TestRunWaitsAndReportsTheOutcome(t *testing.T) {
	quote := quoteData(`,"amountUsd":"0.05"`)
	failedTask := strings.Replace(taskJSON, `"state":"succeeded"`, `"state":"failed","errorCode":"generation_failed","errorMessage":"the model returned no output"`, 1)

	ok := newScriptedAPI(t, quote, bare(202, acceptedJSON), bare(200, runningTaskJSON("sr_new")), bare(200, taskJSON))
	task, err := ok.client(t).Run(context.Background(), guardInput, RunOptions{MaxCostUSD: "0.10", Wait: WaitOptions{Interval: time.Millisecond, Timeout: time.Second}})
	if err != nil || task.State != StateSucceeded {
		t.Fatalf("task %+v, err %v", task, err)
	}
	if got := ok.requests()[2].path(); got != "/v1/tasks/sr_new" {
		t.Errorf("polled %s", got)
	}

	bad := newScriptedAPI(t, quote, bare(202, acceptedJSON), bare(200, failedTask))
	task, err = bad.client(t).Run(context.Background(), guardInput, RunOptions{Wait: WaitOptions{Interval: time.Millisecond}})
	var failure *TaskFailedError
	if !errors.As(err, &failure) || task == nil || failure.ErrorCode() != "generation_failed" {
		t.Fatalf("task %+v, err %v", task, err)
	}

	over := newScriptedAPI(t, quoteData(`,"amountUsd":"5"`))
	if _, err := over.client(t).Run(context.Background(), guardInput, RunOptions{MaxCostUSD: "1"}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("err = %v", err)
	}

	lost := newScriptedAPI(t, quote, bare(202, acceptedJSON), v1Failed(404, "invalid_request_error", "not_found", "task not found"))
	if _, err := lost.client(t).Run(context.Background(), guardInput, RunOptions{Wait: WaitOptions{Interval: time.Millisecond}}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}
