<div align="center">

# sparkray-go

**Official Go SDK for [SparkRay](https://sparkray.ai)** — image, video, audio and text models behind one API.

[Get a key](https://sparkray.ai) · [Docs](https://sparkray.ai/docs)

</div>

---

SparkRay bills in USD, pay as you go. Media generation is asynchronous: you can price a request for
free before you spend, create the task, and collect the result when it finishes. This package covers
that whole flow, plus text streaming, uploads, the asset library, balance and usage, and webhook
verification.

- Requires Go 1.23+. **Standard library only.**
- Every paid call is explicit. `Quote`, `ListModelIDs`, `GetTask` and the other reads spend nothing.

## Install

Install the latest tagged version from your Go module.

```bash
go get github.com/sparkray-ai/sparkray-go@latest
```

Or work from a local clone:

```bash
git clone https://github.com/sparkray-ai/sparkray-go
cd your-module
go mod edit -replace github.com/sparkray-ai/sparkray-go=../sparkray-go
go get github.com/sparkray-ai/sparkray-go
```

Set your key in the environment (keys start with `sk-sr-`; keep them server-side):

```bash
export SPARKRAY_API_KEY=sk-sr-...
```

A complete program lives in [`examples/quickstart`](examples/quickstart/main.go). By default it only
reads and quotes; it spends only when you pass `-run` together with a `-max-cost`:

```bash
go run ./examples/quickstart -model <model-id> -prompt "a lighthouse at dawn"
go run ./examples/quickstart -model <model-id> -prompt "a lighthouse at dawn" -max-cost 0.10 -run
```

## 1. Check the connection (free)

`ListModelIDs` reads the model IDs your key can call. It requires no additional permissions
and lets you verify connectivity without incurring a charge.

```go
client, err := sparkray.New(sparkray.Options{}) // reads SPARKRAY_API_KEY
if err != nil {
	return err
}
models, err := client.ListModelIDs(ctx)
if err != nil {
	return err
}
for _, model := range models.Data {
	log.Println(model.ID, model.Modality)
}
```

`ListModels` returns the catalogue rows with list prices, and `GetModel` one model with its input
schema — build `Input` from that schema, every model has its own fields.

## 2. Price the exact request (free)

A quote is an estimate for this exact input. It reserves nothing, creates nothing and does not lock
the price.

```go
request := sparkray.CreateTaskInput{
	Model: "MODEL_ID_FROM_THE_CATALOG",
	Input: map[string]any{"prompt": "a lighthouse at dawn"},
}
quote, err := client.Quote(ctx, request)
if err != nil {
	return err // a 503 here is sparkray.ErrPricingUnavailable: retry later
}
log.Printf("estimate: %s %s (worst case %q)", quote.AmountUSD, quote.Currency, quote.MaxAmountUSD)

// CheckQuote applies the spend guard: it fails when the quote has no usable price
// or when its worst case is above your ceiling.
if _, err := sparkray.CheckQuote(quote, "0.10"); err != nil {
	return err
}
```

## 3. Run it (paid)

`Run` quotes again, refuses an unusable quote or one above `MaxCostUSD`, creates the task with the
quoted amount as `expectedCost`, and waits for the result. The server refuses (rather than reserves
more) if the price went up in between.

```go
task, err := client.Run(ctx, request, sparkray.RunOptions{MaxCostUSD: "0.10"})
var create *sparkray.CreateError
var wait *sparkray.WaitError
var timeout *sparkray.WaitTimeoutError
switch {
case errors.As(err, &create) && create.OutcomeUnknown && create.TaskID == "":
	// The create got no clear answer, so the task may exist. Save these two values, then call
	// client.CreateTask with the same input, this ExpectedCost and this key: you get the
	// original task back and do not pay twice.
	log.Println("unclear:", create.IdempotencyKey, create.ExpectedCost)
	return err
case errors.As(err, &timeout):
	// The task is still running and billed normally. Keep the ID and poll later
	// with client.WaitForTerminal; never resubmit.
	log.Println("still running:", timeout.TaskID)
	return err
case errors.As(err, &wait):
	log.Println("still running:", wait.TaskID) // the same, after a canceled context or a refused poll
	return err
case err != nil:
	return err // includes *sparkray.TaskFailedError, with the task record in task
}
log.Println(task.TaskID, task.State, "charged", task.Cost)
```

Once the task is accepted, every error from `Run` names it, also when your context's deadline passes or
the key may not read tasks: `*WaitError` and `*WaitTimeoutError` carry `TaskID` and `IdempotencyKey`.
The returned `task` is nil then. It comes with an error only when the task ended failed, expired or
canceled. `errors.Is(err, context.DeadlineExceeded)` holds when your deadline ended the wait.

To split the steps yourself, use `CreateTaskGuarded` (quote → check → create) and then
`WaitForTerminal`. `CreateTask` creates without a quote; it is the plain paid call.

## 4. Read the result

```go
final, err := client.WaitForTerminal(ctx, "sr_...", sparkray.WaitOptions{})
if err != nil {
	return err
}
if err := final.Err(); err != nil {
	return err // failed, expired or canceled: ErrorCode, ErrorMessage, Settled, Cost
}
if final.Output != nil {
	for _, link := range final.Output.URLs() {
		log.Println(link) // short-lived; download now, never store or log it in production
	}
}
// Later, a fresh link to the first output:
ticket, err := client.CreateDownloadURL(ctx, final.TaskID, "")
if err != nil {
	return err
}
_ = ticket.URL
```

- The output shape is model-specific. `Output.Raw` holds it as received; `Output.URLs()` collects
  links from the usual fields; `Output.Assets` is filled when the model reports an `assets` list.
- `Cost` is the reservation while `Settled` is false and the final charge once it is true.
- "Terminal" and "downloadable" are separate facts: check `Output` and `ContentState`.
- A task whose `ErrorCode` is `review_pending` (`task.UnderReview()`) is being verified. It exists
  and is not a failure: keep polling, never resubmit.
- The wait ends at the task's `deadlineAt` plus a minute unless you set `WaitOptions.Timeout`.

## 5. Errors and retries

Server rejections come back as `*sparkray.APIError` (both response dialects), and every error can be
tested with `errors.Is` against the package sentinels:

```go
var apiErr *sparkray.APIError
if errors.As(err, &apiErr) {
	log.Println(apiErr.Status, apiErr.Code, apiErr.ErrorCode, apiErr.Reason, apiErr.RequestID)
}
switch {
case errors.Is(err, sparkray.ErrInsufficientBalance):
	// top up, then try again
case errors.Is(err, sparkray.ErrEmailNotVerified):
	// verify the account's email address; uploads, imports and new keys need it
case errors.Is(err, sparkray.ErrMissingCapability):
	// this key lacks the permission for the route; topping up does not help
case errors.Is(err, sparkray.ErrPriceChanged):
	// nothing was created; quote again and decide again
case errors.Is(err, sparkray.ErrConcurrencyLimit):
	// wait for a running task to finish
}
```

| Sentinel | When |
| --- | --- |
| `ErrAuthentication` | 401: missing, unknown, revoked or expired key |
| `ErrPermission` | any 403; the five below refine it |
| `ErrMissingCapability`, `ErrModelNotAllowed`, `ErrIPNotAllowed` | the key: its permissions, model list or IP allow list |
| `ErrModelUnavailable`, `ErrEmailNotVerified` | the account: changing the key does not help |
| `ErrInsufficientBalance`, `ErrSpendCapExceeded` | 402 |
| `ErrPriceChanged` | 409: the reservation would exceed `expectedCost`; nothing was created |
| `ErrIdempotencyConflict` | 409: the key was used for a different request |
| `ErrRateLimited`, `ErrConcurrencyLimit` | 429 |
| `ErrNotFound` | 404, including a task created by another key |
| `ErrPricingUnavailable` | 503 on a quote or create |
| `ErrQuoteUnusable`, `ErrBudgetExceeded` | client-side spend guard; nothing was sent to create |
| `ErrWaitTimeout` | local wait ran out (`*WaitTimeoutError` carries `TaskID`) |
| `*WaitError` (with `errors.As`) | `Run` created the task but could not follow it; carries `TaskID` |
| `*CreateError` (with `errors.As`) | a create failed after it was sent; carries `IdempotencyKey` and `OutcomeUnknown` |
| `ErrTaskFailed` | task ended failed, expired or canceled (`*TaskFailedError`) |
| `ErrStreamFailed`, `ErrStreamInterrupted` | streaming (`*StreamError`) |

Retries are automatic and bounded (two by default, `Options.MaxRetries`; exponential backoff from
0.5 s with jitter, capped at 8 s). Reads, quotes, purges and creates are retried on network errors,
429 and 5xx. `Retry-After` is honoured when present; a wait longer than a minute is returned to you
instead of slept through. 402, 403, 404 and 409 are never retried, and neither is "too many active
tasks". Streams are never retried: a retry would be a second paid request.

Every create and retry carries an `Idempotency-Key`. Leave the argument empty and a UUID is minted
per call and reused for that call's own retries, so a timeout never creates a second task. When the
call fails anyway, `*CreateError` hands that key back. If its `OutcomeUnknown` is true, resend the
identical request, `ExpectedCost` included, under the same key. Pass your own key
(`sparkray.NewIdempotencyKey`) when you need to repeat a create after a crash; a changed request
always needs a new key.

## 6. Webhooks

Set `CreateTaskInput.WebhookURL` (public HTTPS) to be notified with `task.succeeded` or
`task.failed`. Verify every delivery against the **raw** body before parsing it:

```go
http.HandleFunc("/sparkray/webhook", func(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "unreadable body", http.StatusBadRequest)
		return
	}
	event, err := sparkray.ParseWebhook(os.Getenv("SPARKRAY_WEBHOOK_SECRET"), r.Header, body, 0)
	if err != nil {
		http.Error(w, "rejected", http.StatusUnauthorized)
		return
	}
	w.WriteHeader(http.StatusNoContent)
	// Dedupe on event.DeliveryID and re-read the task for the authoritative record.
	log.Println(event.DeliveryID, event.Event, event.TaskID, event.State)
})
```

The signature is `v1=` + hex(HMAC-SHA256(secret, `"<timestamp>.<raw body>"`)) in
`X-SparkRay-Signature`; during a secret rotation `X-SparkRay-Previous-Signature` is accepted too.
The comparison is constant-time and the timestamp must be within five minutes (pass a different
tolerance as the last argument). Treat a webhook as a hint: answer fast, dedupe, and call `GetTask`.

## 7. Spend safety

- `Quote` is free; `CreateTask`, `CreateTaskGuarded`, `Run`, `RetryTask` and `Stream` are paid.
- The guard treats a quote without a positive, parseable `amountUsd` as having no price and creates
  nothing. It never substitutes a list price, and never resubmits at a higher price.
- The worst case is `max(amountUsd, maxAmountUsd)`; above your `MaxCostUSD` nothing is created.
- Money is compared in integer nano-dollars; keep amounts as the decimal strings they arrive as.
- A key only sees the tasks it created.

## More

Use `GetAssetsUsage(ctx)` for quota and
`ListAssetEntities(ctx, sparkray.ListAssetEntitiesOptions{Kind: "character"})` for Cast.
Pass `NextCursor` back as `Cursor`. Read ordered reference URIs with `GetAssetEntity(ctx, id)`.
For a paid rewrite call `EnhancePrompt(ctx, sparkray.EnhancePromptInput{Prompt: prompt, TaskType: "text-to-image"})`.
Before rewriting, check `GET /console/v1/catalog/prompt-enhance` and approve the current
`maxCostUsd` reservation. Generation is a separate paid request. When a rewrite fails with a
`*CreateError` whose `OutcomeUnknown` is true, it may have been charged: send the identical request with
`IdempotencyKey` set to the key from the error, and a finished rewrite comes back at no extra cost. A 409
means it is still running or failed; a failed rewrite is not charged, and needs a new key.

**Streaming text.** `Stream` runs a text model and reads chat-completion chunks; an error event or an
end without `[DONE]` becomes a `*StreamError` carrying the partial text and the task ID.

```go
stream, err := client.Stream(ctx, sparkray.StreamInput{
	Model: "TEXT_MODEL_ID",
	Input: map[string]any{"messages": []map[string]any{{"role": "user", "content": "Hello"}}},
})
if err != nil {
	return err
}
defer stream.Close()
for stream.Next() {
	for _, choice := range stream.Chunk().Choices {
		log.Print(choice.Delta.Content)
	}
}
if err := stream.Err(); err != nil {
	return err
}
```

**Uploads.** `UploadFile` (or `Upload` for bytes) returns a `sparkray://f/…` URI for task input.
Uploads are temporary (at most 24 hours). `ImportFile` imports a weights file from a direct URL.

```go
uploaded, err := client.UploadFile(ctx, "./reference.png", "")
if err != nil {
	return err
}
input := map[string]any{"prompt": "slow push-in", "image_url": uploaded.URI}
_ = input
```

**Asset library.** `SaveAsset` keeps a task output or an upload with a stable `sparkray://a/…` URI;
`ListAssets`, `GetAsset`, `UpdateAsset` (name, favorite, tags) and `DeleteAsset` manage it.

**Account and history.** `GetBalance`, `GetUsage`, `ListTasks` / `EachTask` / `Tasks` (cursor
pagination), `PurgeTask` (removes a finished task's stored input and outputs; billing records stay).

```go
balance, err := client.GetBalance(ctx)
if err != nil {
	return err
}
log.Printf("%s USD available, %s held", balance.Available, balance.Held)

for task, err := range client.Tasks(ctx, sparkray.ListTasksOptions{State: "succeeded"}) {
	if err != nil {
		return err
	}
	log.Println(task.TaskID, task.Model, task.Cost)
}
```

## Troubleshooting

| Symptom | Cause |
| --- | --- |
| `SPARKRAY_API_KEY is required` | the variable is not set in the process environment |
| `ErrAuthentication` | the key is wrong, revoked or expired |
| `ErrMissingCapability` on balance, usage, history or purge | the key lacks `read_balance`, `read_usage`, `read_tasks` or `purge_tasks` |
| `ErrEmailNotVerified` on an upload or import | the account's email address is not verified |
| `ErrQuoteUnusable` | the quote carried no positive price; nothing was created |
| `ErrPricingUnavailable` | pricing is temporarily unavailable; retry later |
| `*WaitTimeoutError`, `*WaitError` | the task is still running; poll it again with its `TaskID` |
| `ErrNotFound` for a task you know exists | it was created with a different key |

Include `APIError.RequestID` when you contact support.

---

<div align="center">
<sub>

Also available in [TypeScript](https://github.com/sparkray-ai/sparkray-sdk) · [Python](https://github.com/sparkray-ai/sparkray-python) · **Go** · [PHP](https://github.com/sparkray-ai/sparkray-php) · [Java](https://github.com/sparkray-ai/sparkray-java)

</sub>
</div>
