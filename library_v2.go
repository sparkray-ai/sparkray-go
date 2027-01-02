package sparkray

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type AssetTier struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	MinTopupUSD  string `json:"minTopupUsd"`
	MaxCount     int    `json:"maxCount"`
	MaxBytes     int64  `json:"maxBytes"`
	MaxFileBytes int64  `json:"maxFileBytes"`
}

type AssetsUsage struct {
	AssetUsageTotals
	Usage              AssetUsageTotals `json:"usage"`
	Limits             AssetLimits      `json:"limits"`
	Tier               AssetTier        `json:"tier"`
	Tiers              []AssetTier      `json:"tiers"`
	NextTier           *AssetTier       `json:"nextTier"`
	MaxBytes           int64            `json:"maxBytes"`
	MaxCount           int              `json:"maxCount"`
	LimitBytes         int64            `json:"limitBytes"`
	Full               bool             `json:"full"`
	LifetimeTopupUSD   string           `json:"lifetimeTopupUsd"`
	TopupToNextTierUSD string           `json:"topupToNextTierUsd,omitempty"`
}

type EntityReference struct {
	LibraryAsset
	PreviewURL          string     `json:"previewUrl"`
	PreviewURLExpiresAt *time.Time `json:"previewUrlExpiresAt,omitempty"`
}

type AssetEntity struct {
	ID              string            `json:"id"`
	URI             string            `json:"uri"`
	Name            string            `json:"name"`
	Kind            string            `json:"kind"`
	Note            string            `json:"note"`
	Description     string            `json:"description"`
	CoverAssetID    string            `json:"coverAssetId"`
	Cover           *EntityReference  `json:"cover"`
	Assets          []EntityReference `json:"assets"`
	Count           int               `json:"count"`
	VoiceAsset      *EntityReference  `json:"voiceAsset,omitempty"`
	VoiceAssetID    string            `json:"voiceAssetId,omitempty"`
	VoicePresetID   string            `json:"voicePresetId,omitempty"`
	VoiceID         string            `json:"voiceId,omitempty"`
	VoiceProvider   string            `json:"voiceProvider,omitempty"`
	VoiceLabel      string            `json:"voiceLabel,omitempty"`
	VoicePreviewURL string            `json:"voicePreviewUrl,omitempty"`
	SortOrder       int               `json:"sortOrder"`
	CreatedAt       time.Time         `json:"createdAt"`
	UpdatedAt       time.Time         `json:"updatedAt"`
}

type AssetEntityList struct {
	Items      []AssetEntity `json:"items"`
	NextCursor string        `json:"nextCursor,omitempty"`
}

type ListAssetEntitiesOptions struct {
	Kind   string
	Cursor string
	Limit  int
}

func (c *Client) GetAssetsUsage(ctx context.Context) (*AssetsUsage, error) {
	out := &AssetsUsage{}
	if err := c.do(ctx, request{method: http.MethodGet, path: "/api/v1/assets/usage", replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) ListAssetEntities(ctx context.Context, opts ListAssetEntitiesOptions) (*AssetEntityList, error) {
	q := url.Values{}
	if opts.Kind != "" {
		q.Set("kind", opts.Kind)
	}
	if opts.Cursor != "" {
		q.Set("cursor", opts.Cursor)
	}
	if opts.Limit != 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	out := &AssetEntityList{}
	if err := c.do(ctx, request{method: http.MethodGet, path: withQuery("/api/v1/assets/entities", q), replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) GetAssetEntity(ctx context.Context, entityID string) (*AssetEntity, error) {
	id := strings.TrimSpace(entityID)
	if id == "" || id == "." || id == ".." {
		return nil, errors.New("sparkray: invalid entityID")
	}
	out := &AssetEntity{}
	if err := c.do(ctx, request{method: http.MethodGet, path: "/api/v1/assets/entities/" + url.PathEscape(id), replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

type EnhancePromptInput struct {
	Prompt         string `json:"prompt"`
	TaskType       string `json:"task,omitempty"`
	Approach       string `json:"approach,omitempty"`
	Look           string `json:"look,omitempty"`
	Model          string `json:"model,omitempty"`
	Locale         string `json:"locale,omitempty"`
	Language       string `json:"language,omitempty"`
	Direction      string `json:"direction,omitempty"`
	IdempotencyKey string `json:"-"`
}

type EnhancedPrompt struct {
	Prompt   string `json:"prompt"`
	CostUSD  string `json:"costUsd"`
	TaskID   string `json:"taskId"`
	Settled  bool   `json:"settled"`
	Replayed bool   `json:"replayed"`
}

// EnhancePrompt performs a billable rewrite and waits for it. It is sent once.
//
// A key that already produced a rewrite returns that one with Replayed set, at no
// extra cost, whatever the new prompt says: use a key for one request only. A
// rewrite that fails is not charged, and its key stays used (409), so try again
// with a new one.
//
// On a call that failed after it was sent, errors.As finds a *CreateError with the
// key that was used. Its OutcomeUnknown tells whether the rewrite may have been
// charged; the identical request under that key then returns it. A 409 means the
// rewrite is still running or failed without a charge. TaskID and ExpectedCost
// stay empty.
func (c *Client) EnhancePrompt(ctx context.Context, input EnhancePromptInput) (*EnhancedPrompt, error) {
	if strings.TrimSpace(input.Prompt) == "" {
		return nil, errors.New("sparkray: prompt is required")
	}
	key, err := resolveIdempotencyKey(input.IdempotencyKey, maxIdempotencyKeyLength)
	if err != nil {
		return nil, err
	}
	out := &EnhancedPrompt{}
	outcome := &createOutcome{rewrite: true}
	if err := c.do(ctx, request{method: http.MethodPost, path: "/api/v1/prompts/enhance", body: input, headers: map[string]string{"Idempotency-Key": key}, out: out, outcome: outcome, timeout: c.enhanceTimeout}); err != nil {
		return nil, createFailure(&CreateError{IdempotencyKey: key, OutcomeUnknown: outcome.unknown, Err: err, rewrite: true})
	}
	return out, nil
}
