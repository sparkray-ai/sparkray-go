# Changelog

## Unreleased

### Added

- `*WaitError` (`TaskID`, `IdempotencyKey`): `errors.As` finds it when `Run` created the task but the
  wait failed, for example because the context ended or the key may not read tasks.
- `*CreateError` (`IdempotencyKey`, `ExpectedCost`, `TaskID`, `OutcomeUnknown`): `errors.As` finds it on
  every failure of `CreateTask`, `CreateTaskGuarded`, `Run`, `RetryTask` and `RetryTaskWith` after the
  request was sent. `OutcomeUnknown` says the task may exist; resending the identical request under the
  same key returns it instead of paying twice. `EnhancePrompt` failures carry it too, so a rewrite that may
  have been charged can be fetched under its key instead of paid again.
- `IdempotencyKey` on `*WaitTimeoutError` and `*TaskFailedError`, set by `Run`. Composite literals of
  these two types without field names, such as `TaskFailedError{t}`, no longer compile; name the fields.
- `ErrModelUnavailable` (`CodeModelUnavailable`, 40303) and `ErrEmailNotVerified`
  (`CodeEmailNotVerified`, 40310), both refinements of `ErrPermission`.

### Changed

- `EnhancePrompt` gets 50 seconds by default (`DefaultEnhanceTimeout`) instead of 30, because the server
  can work on a rewrite for 40. `Options.RequestTimeout` still applies when set.
- A create or a wait in `Run` that ends without a server answer (the context ended, the network failed)
  returns the `*CreateError` or `*WaitError` wrapping the cause: compare with `errors.Is`, not `==`. A
  refusal is still an `*APIError`, also in a type assertion or type switch.
- The message of these errors says how to recover when a task exists or may exist, and that a failed
  rewrite needs a new key.

### Fixed

- `Run` no longer drops the ID of a paid task when the context ends or a poll is refused.
- An unverified email address and a model that is not available on the account no longer match
  `ErrMissingCapability`, which pointed at the key's permissions.
- `CreateTask` and `RetryTask` read the task ID from `X-SparkRay-Task-Id` when a success body lacks it
  or has only blanks there.

## 0.2.1 — 2026-12-26

### Added

- `Options.StreamIdleTimeout` (default 5 m, negative disables) so long-running reasoning SSE streams are not interrupted by `RequestTimeout`, alongside bounded SSE line-length enforcement.

### Changed

- Hardened `WaitForTerminal` polling: disabled nested `GetTask` retries inside the wait loop, raised default `MaxPollInterval` from 5 s to 20 s with post-clamp ±25% jitter, honored `Retry-After` (delta-seconds and HTTP-date) with +0..25% positive jitter, and supported `X-SparkRay-Poll-After-Ms` hints while preserving caller `WaitOptions.Interval` / `MaxInterval` precedence.
- Shared a package-level pooled default `*http.Transport` (`MaxIdleConnsPerHost=64`, `MaxIdleConns=128`, `IdleConnTimeout=90s`) via `sync.Once`, falling back cleanly when `http.DefaultTransport` is customized.
- `Version` is `0.2.1`.

### Fixed

- Clamped oversized `Retry-After` and `X-SparkRay-Poll-After-Ms` values before scaling to `time.Duration`.

## 0.2.0 — 2026-12-21

Aligns the client with the v2 API contract (`contracts/openapi.yaml`, a copy of the canonical file).
This release changes public signatures; the notes below list every one.

### Added

- `GetAssetsUsage`, `ListAssetEntities`, `GetAssetEntity` and paid `EnhancePrompt`.
- Both response dialects are handled: the unified `/v1/*` surface (bare JSON, `{"error":{…}}`) and the
  job surface `/api/v1/*` (envelope). Every failure is an `*APIError` exposing `Status`, `Code`,
  `Type`, `ErrorCode`, `Message`, `Reason` and `RequestID`.
- Sentinel errors for `errors.Is`: `ErrAuthentication`, `ErrPermission` (`ErrModelNotAllowed`,
  `ErrIPNotAllowed`, `ErrMissingCapability`), `ErrInsufficientBalance`, `ErrSpendCapExceeded`,
  `ErrPriceChanged`, `ErrIdempotencyConflict`, `ErrRateLimited`, `ErrConcurrencyLimit`, `ErrNotFound`,
  `ErrPricingUnavailable`, `ErrQuoteUnusable`, `ErrBudgetExceeded`, `ErrWaitTimeout`, `ErrTaskFailed`,
  `ErrStreamFailed`, `ErrStreamInterrupted`; typed `QuoteUnusableError`, `BudgetExceededError`,
  `TaskFailedError`, `StreamError`.
- Spend guard: `CheckQuote`, `CreateTaskGuarded` (quote → check → create with `expectedCost`) and
  `Run` (guarded create + wait). Fails closed on a missing, zero, negative or malformed amount, checks
  `max(amountUsd, maxAmountUsd)` against `MaxCostUSD`, compares money in integer nano-dollars, and
  never resubmits after a price change.
- `Stream` for text models over `POST /api/v1/jobs/stream`, with typed errors for failures before
  the stream, error events inside it and a missing `[DONE]`. Streams are never retried.
- `ListModelIDs` (`GET /v1/models`), a free read-only connectivity check.
- `ImportFile` (`POST /api/v1/files/import`).
- `RetryTaskWith` with an optional `expectedCost`; `Tasks` iterator over the task list;
  `Task.Err`, `Task.UnderReview`, `TaskOutput.Raw` and `TaskOutput.URLs`.
- `ParseWebhook`, `WebhookSignature`, `WebhookEvent` and the `WebhookHeader*` / `WebhookEvent*` constants.
- `Reason*` constants for the contract's `data.reason` values.
- `examples/quickstart`, a runnable program that is read-only unless run with `-run -max-cost`.
- Tests: every call is checked against the contract's operations; `Example` functions; README Go
  blocks are compiled by the test suite.

### Changed

- Task create, get, list and purge use the unified endpoints: `POST /v1/tasks`,
  `GET /v1/tasks/{taskId}`, `GET /v1/tasks` and `DELETE /v1/tasks/{taskId}/content`.
- `CreateTask(ctx, input, idempotencyKey)` no longer takes `CreateTaskOptions`. An empty key mints a
  UUID v4 that is reused for every automatic retry of that create; `CreateTaskResult.IdempotencyKey`
  reports it. `Input` may be empty (sent as `{}`).
- `RetryTask` mints a key when none is given.
- `NewIdempotencyKey` returns a UUID v4.
- `Quote` carries the real fields (`AmountUSD`, `Amount`, `MaxAmountUSD`, `ExpectedAmountUSD`,
  `Unit`, `Quantity`, `PriceType`, …) and sends only `model` and `input`.
- `APIBaseURL` is the origin `https://api.sparkray.ai`; a `BaseURL` ending in `/api/v1` is still
  accepted.
- `TaskList` is `{Object, Data, HasMore, NextCursor}` of full `Task` records; `ListTasksOptions` gained
  `ID` and `Query`, and `State` / `Model` accept comma-separated values. `EachTask` passes `Task`.
- `WaitForTerminal` ends by default at the task's `deadlineAt` plus a minute, retries transient poll
  failures inside its timeout, and polls from 2 s up to 5 s.
- Retries: two by default, exponential backoff from 0.5 s capped at 8 s, `Retry-After` honoured up to
  a minute. 402, 403, 404, 409 and the active-task limit are never retried.
- `Balance` is `{Balance, Available, Held, Currency}`. `UsageReport` gained `TimeZone`,
  `PendingCalls`, `HeldUSD`, `Origins` and `Keys`; `UsageOptions` gained `Model`, `State`, `Origin`.
- `VerifyWebhook` verifies `X-SparkRay-Signature: v1=<hex>` over `"<timestamp>.<raw body>"`, accepts
  `X-SparkRay-Previous-Signature` during a rotation, and returns the task ID from the body.
- `GetModel` sends the model ID as path segments.
- `CreateUploadURL` no longer restricts the content type; `Upload` restarts the ticket flow once
  after a network failure of the storage PUT.
- Asset library: `LibraryAsset` follows the contract (`URL`, `URLExpiresAt`, `Tags`, `Existing`,
  `WorkspaceID`, `CanRename`, `CanDelete`); `AssetList` carries `Usage` and `Limits` and is not
  paginated; `ListAssetsOptions` is `{Kind, Source, Q, Favorite, Model, Tag, Sort}`;
  `UpdateAssetInput` gained `Tags`; `SaveAsset` sends an `Idempotency-Key` only when given.
  `UpdateAsset` and `DeleteAsset` are no longer retried automatically.
- `Version` is `0.2.0`.

### Removed

- Quote-ID / locked-quote fields and every use of `quoteId`, `estimatedCost`, `maxCharge` and
  `expiresAt` as quote fields.
- `CreateTaskOptions` (`RetentionSeconds`, `WaitSeconds`) and `CreateTaskResult.Task`: the server has
  no such parameters.
- `TaskListItem`; `TaskOutput.Text`, `TaskOutput.Transcript` and the `TaskTranscript*` types;
  `Asset.Layer`, `AssetLayer`, `Asset.DurationSeconds`, `Asset.Bytes`; `UploadedFile.DurationSeconds`,
  `Width`, `Height`.
- `FundingOverview`, `CreditFacility`, `FundingGrant` and `Balance.Total`; `UsageReport.Currency`.
- The `ErrorCode*` constants other than `ErrorCodeReviewPending` and `ErrorCodeSubmissionRejected`;
  `CodeUploadMismatch`, `CodeEmailNotVerified`, `CodeModelUnavailable`, `CodeGenerationRefunded` and
  `APIError.Refunded`.
- Replaced library methods: `GetAssetUsage` (`/api/v1/assets/usage`),
  `ListCharacters`, `EachCharacter`, `GetCharacter` (`/api/v1/assets/entities*`) and their types
  (`AssetCharacter`, `AssetCharacterList`, `AssetUsage`, `AssetPlan`, `AssetScope`).
- `AssetSourceURL`, `SaveAssetInput.Index` and `SaveAssetInput.URL`; `ListAssetsOptions.CollectionID`,
  `EntityID`, `Cursor` and `Limit`; the asset-specific `ReasonAsset*` constants, `AssetErrorReasons`
  and `IsAssetErrorReason`.
- The local list of accepted upload content types.

### Fixed

- `go test ./...` passes offline; the live contract comparison is opt-in
  (`SPARKRAY_CHECK_LIVE_CONTRACT=1`) and fails, rather than skips, when requested.
- README: install from the repository, runnable examples, no invented numbers.

## 0.1.0 - 2026-12-09

- Initial public release of `github.com/sparkray-ai/sparkray-go`.
- Zero-dependency Go client covering model catalog, USD quotes, task lifecycle, uploads, asset library, balance/usage, and HMAC webhook verification.
