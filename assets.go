package sparkray

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// The asset library keeps files until they are deleted, each with a stable
// sparkray://a/<id> reference that works in any media field of model inputs.
// An upload's sparkray://f/ URI is temporary; a saved asset is not. The key
// decides the library: it reaches its own workspace's library.
//
// Nothing here returns a permanent link: LibraryAsset.URL is a short-lived
// signed URL, so store URI, never URL.

// AssetURIPrefix starts a saved asset's stable reference, as in
// sparkray://a/ast_.... Every method that takes an asset ID accepts either the
// bare ID or this reference.
const AssetURIPrefix = "sparkray://a/"

// Sources a saved asset can come from: the output of one of your tasks, or a
// committed upload.
const (
	AssetSourceTaskOutput = "task_output"
	AssetSourceUpload     = "upload"
)

// Orders of an asset listing. AssetSortRecent, newest first, is the server's
// default.
const (
	AssetSortRecent = "recent"
	AssetSortOldest = "oldest"
	AssetSortName   = "name"
	AssetSortSize   = "size"
)

// assetSorts and assetSources are pinned to the contract by
// TestContractHasNotDrifted.
var (
	assetSorts   = []string{AssetSortRecent, AssetSortOldest, AssetSortName, AssetSortSize}
	assetSources = []string{AssetSourceTaskOutput, AssetSourceUpload}
	assetKinds   = []string{"image", "video", "audio"}
)

// assetNameMaxRunes only cuts the default name of an uploaded file; a name
// passed explicitly is the server's to judge.
const assetNameMaxRunes = 80

// LibraryAsset is one saved file of the asset library. It is a different
// record from Asset, which is one output of a task.
type LibraryAsset struct {
	ID string `json:"id"`
	// URI is the stable sparkray://a/ast_... reference for task input. Store
	// this.
	URI string `json:"uri"`
	// URL is a short-lived signed URL, empty when signing failed. Show it;
	// never store, share or log it.
	URL          string     `json:"url"`
	URLExpiresAt *time.Time `json:"urlExpiresAt,omitempty"`
	Name         string     `json:"name"`
	// Kind is image, video or audio.
	Kind        string `json:"kind"`
	ContentType string `json:"contentType"`
	Bytes       int64  `json:"bytes"`
	// Width, Height and DurationSeconds are 0 when they do not apply.
	Width           int     `json:"width,omitempty"`
	Height          int     `json:"height,omitempty"`
	DurationSeconds float64 `json:"durationSeconds,omitempty"`
	// Source is one of the AssetSource* values, and SourceID the task or
	// upload the asset was saved from.
	Source   string   `json:"source"`
	SourceID string   `json:"sourceId"`
	Favorite bool     `json:"favorite"`
	Tags     []string `json:"tags"`
	// Model generated the asset; empty for uploads.
	Model       string    `json:"model"`
	WorkspaceID string    `json:"workspaceId,omitempty"`
	CanRename   bool      `json:"canRename,omitempty"`
	CanDelete   bool      `json:"canDelete,omitempty"`
	CreatedAt   time.Time `json:"createdAt"`
	// Existing is true on a save that found the same source already saved.
	Existing bool `json:"existing,omitempty"`
}

// AssetUsageTotals is what the library holds.
type AssetUsageTotals struct {
	Count int   `json:"count"`
	Bytes int64 `json:"bytes"`
}

// AssetLimits are the library's limits.
type AssetLimits struct {
	MaxCount     int   `json:"maxCount"`
	MaxBytes     int64 `json:"maxBytes"`
	MaxFileBytes int64 `json:"maxFileBytes"`
	NameMaxChars int   `json:"nameMaxChars"`
}

// AssetList is every matching asset of the library, in one response.
type AssetList struct {
	Items  []LibraryAsset   `json:"items"`
	Usage  AssetUsageTotals `json:"usage"`
	Limits AssetLimits      `json:"limits"`
	// NextCursor is always empty: the listing is not paginated.
	NextCursor string `json:"nextCursor,omitempty"`
}

// DeletedAsset confirms a deletion.
type DeletedAsset struct {
	ID      string `json:"id"`
	Deleted bool   `json:"deleted"`
}

// SaveAssetInput names exactly one source to save. Fields that belong to
// another source are refused before anything is sent.
type SaveAssetInput struct {
	// Source is one of the AssetSource* values.
	Source string `json:"source"`
	// TaskID and Key select an output of a task this key created; Key is
	// required when the task has more than one output.
	TaskID string `json:"taskId,omitempty"`
	Key    string `json:"key,omitempty"`
	// FileID is a committed upload, as fil_... or sparkray://f/fil_....
	FileID string `json:"fileId,omitempty"`
	// Name is optional.
	Name string `json:"name,omitempty"`
}

// SaveAsset copies a file into the library and returns the saved asset.
// Saving the same source again returns the asset you already have, with
// Existing set, so a resend is harmless and the call is retried on transient
// failures. idempotencyKey is optional and sent as the Idempotency-Key header
// when it is not empty. Needs the manage_assets capability.
func (c *Client) SaveAsset(ctx context.Context, input SaveAssetInput, idempotencyKey string) (*LibraryAsset, error) {
	body, err := saveAssetBody(input)
	if err != nil {
		return nil, err
	}
	headers := map[string]string{}
	if key := strings.TrimSpace(idempotencyKey); key != "" {
		if key, err = resolveIdempotencyKey(key, maxIdempotencyKeyLength); err != nil {
			return nil, err
		}
		headers["Idempotency-Key"] = key
	}
	out := &LibraryAsset{}
	if err := c.do(ctx, request{
		method: http.MethodPost, path: "/api/v1/assets", body: body, headers: headers, replayable: true, out: out,
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// saveAssetBody checks that input names exactly one source and returns what
// to send.
func saveAssetBody(input SaveAssetInput) (SaveAssetInput, error) {
	out := SaveAssetInput{Source: input.Source, Name: input.Name}
	var err error
	switch input.Source {
	case AssetSourceTaskOutput:
		if input.FileID != "" {
			return input, fmt.Errorf("sparkray: FileID does not apply to Source %q; send exactly one source per save", input.Source)
		}
		if out.TaskID, err = requireID(input.TaskID, "TaskID"); err != nil {
			return input, err
		}
		if input.Key != "" && strings.TrimSpace(input.Key) == "" {
			return input, errors.New("sparkray: Key must not be blank")
		}
		out.Key = input.Key
	case AssetSourceUpload:
		if input.TaskID != "" || input.Key != "" {
			return input, fmt.Errorf("sparkray: TaskID and Key do not apply to Source %q; send exactly one source per save", input.Source)
		}
		if out.FileID, err = requireID(input.FileID, "FileID"); err != nil {
			return input, err
		}
	default:
		return input, fmt.Errorf("sparkray: Source must be one of %s, got %q", strings.Join(assetSources, ", "), input.Source)
	}
	return out, nil
}

// ListAssetsOptions filters and orders an asset listing. A zero field means
// "do not filter".
type ListAssetsOptions struct {
	// Kind is image, video or audio.
	Kind string
	// Source is one of the AssetSource* values.
	Source string
	// Q is a case-insensitive substring of the name, model or tags.
	Q string
	// Favorite, when non-nil, lists only favorites (true) or only the assets
	// that are not favorites (false).
	Favorite *bool
	// Model keeps the assets of any of these models.
	Model []string
	// Tag keeps the assets that carry every one of these tags.
	Tag []string
	// Sort is one of the AssetSort* values; the server defaults to
	// AssetSortRecent. An unknown sort is refused before anything is sent.
	Sort string
}

func (opts ListAssetsOptions) query() (url.Values, error) {
	if opts.Sort != "" && !contains(assetSorts, opts.Sort) {
		return nil, fmt.Errorf("sparkray: Sort must be one of %s, got %q", strings.Join(assetSorts, ", "), opts.Sort)
	}
	if opts.Source != "" && !contains(assetSources, opts.Source) {
		return nil, fmt.Errorf("sparkray: Source must be one of %s, got %q", strings.Join(assetSources, ", "), opts.Source)
	}
	if opts.Kind != "" && !contains(assetKinds, opts.Kind) {
		return nil, fmt.Errorf("sparkray: Kind must be one of %s, got %q", strings.Join(assetKinds, ", "), opts.Kind)
	}
	query := url.Values{}
	for name, value := range map[string]string{"kind": opts.Kind, "source": opts.Source, "q": opts.Q, "sort": opts.Sort} {
		if value != "" {
			query.Set(name, value)
		}
	}
	for name, values := range map[string][]string{"model": opts.Model, "tag": opts.Tag} {
		for _, value := range values {
			// An empty entry is a filter that was computed and came out empty. Dropping it would
			// widen the listing without a word, so it is refused instead.
			if strings.TrimSpace(value) == "" {
				return nil, fmt.Errorf("sparkray: %s filter must not contain an empty value", name)
			}
			query.Add(name, value)
		}
	}
	if opts.Favorite != nil {
		query.Set("favorite", strconv.FormatBool(*opts.Favorite))
	}
	return query, nil
}

// ListAssets returns every matching asset of the key's library in one
// response, with the library's usage and limits. Needs read_assets.
func (c *Client) ListAssets(ctx context.Context, opts ListAssetsOptions) (*AssetList, error) {
	query, err := opts.query()
	if err != nil {
		return nil, err
	}
	out := &AssetList{}
	if err := c.do(ctx, request{method: http.MethodGet, path: withQuery("/api/v1/assets", query), replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// EachAsset calls fn once per matching asset. Return false from fn to stop
// early.
func (c *Client) EachAsset(ctx context.Context, opts ListAssetsOptions, fn func(LibraryAsset) bool) error {
	if fn == nil {
		return errors.New("sparkray: fn is required")
	}
	list, err := c.ListAssets(ctx, opts)
	if err != nil {
		return err
	}
	for _, item := range list.Items {
		if !fn(item) {
			return nil
		}
	}
	return nil
}

// GetAsset reads one asset with a fresh signed URL. assetID may be the bare
// ast_... ID or its sparkray://a/ reference. 404 when the asset is not in the
// key's library; 410 (ReasonAssetUnavailable) when its file is gone.
func (c *Client) GetAsset(ctx context.Context, assetID string) (*LibraryAsset, error) {
	path, err := assetPath(assetID)
	if err != nil {
		return nil, err
	}
	out := &LibraryAsset{}
	if err := c.do(ctx, request{method: http.MethodGet, path: path, replayable: true, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateAssetInput changes an asset's name, favorite mark or tags. Only what
// is set is sent.
type UpdateAssetInput struct {
	// Name renames the asset when it is not empty.
	Name string `json:"name,omitempty"`
	// Favorite marks (true) or unmarks (false) the asset when it is non-nil.
	Favorite *bool `json:"favorite,omitempty"`
	// Tags, when non-nil, replaces all tags; point at an empty slice to clear
	// them.
	Tags *[]string `json:"tags,omitempty"`
}

// UpdateAsset renames an asset, marks or unmarks it as a favorite, replaces
// its tags, or any combination, and returns the updated asset. The URI stays
// the same. Needs manage_assets.
func (c *Client) UpdateAsset(ctx context.Context, assetID string, input UpdateAssetInput) (*LibraryAsset, error) {
	path, err := assetPath(assetID)
	if err != nil {
		return nil, err
	}
	if input.Name == "" && input.Favorite == nil && input.Tags == nil {
		return nil, errors.New("sparkray: UpdateAsset needs a Name, a Favorite or Tags")
	}
	out := &LibraryAsset{}
	if err := c.do(ctx, request{method: http.MethodPatch, path: path, body: input, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// DeleteAsset deletes an asset; its URI stops working in new requests. An
// unknown or already deleted asset is ErrNotFound. Needs manage_assets.
func (c *Client) DeleteAsset(ctx context.Context, assetID string) (*DeletedAsset, error) {
	path, err := assetPath(assetID)
	if err != nil {
		return nil, err
	}
	out := &DeletedAsset{}
	if err := c.do(ctx, request{method: http.MethodDelete, path: path, out: out}); err != nil {
		return nil, err
	}
	return out, nil
}

// UploadAssetOptions tunes UploadAssetFile. Every zero field takes its
// default.
type UploadAssetOptions struct {
	// Name defaults to the file's base name, cut to 80 characters.
	Name string
	// ContentType is inferred from the extension when empty, as in UploadFile.
	ContentType string
}

// UploadAssetFile uploads a local file with UploadFile and saves it to the
// library in one call, returning the saved asset. Nothing is saved when the
// upload fails.
func (c *Client) UploadAssetFile(ctx context.Context, path string, opts UploadAssetOptions) (*LibraryAsset, error) {
	uploaded, err := c.UploadFile(ctx, path, opts.ContentType)
	if err != nil {
		return nil, err
	}
	name := opts.Name
	if name == "" {
		name = strings.TrimSpace(filepath.Base(path))
		if runes := []rune(name); len(runes) > assetNameMaxRunes {
			// Cut by character, not by byte, or a multi-byte name would be split mid-character.
			name = string(runes[:assetNameMaxRunes])
		}
	}
	return c.SaveAsset(ctx, SaveAssetInput{Source: AssetSourceUpload, FileID: uploaded.FileID, Name: name}, "")
}

// eachPage follows a cursor until the last page. fetch reads the page at
// cursor and returns the next cursor and whether to go on.
func eachPage(cursor, what string, fetch func(cursor string) (string, bool, error)) error {
	seen := map[string]bool{}
	for {
		next, more, err := fetch(cursor)
		if err != nil || !more || next == "" {
			return err
		}
		// A cursor that comes back twice would loop forever and spend the rate limit on nothing.
		if seen[next] {
			return fmt.Errorf("sparkray: the %s returned a cursor it had already returned", what)
		}
		seen[next] = true
		cursor = next
	}
}

// requireID trims an identifier and refuses values that cannot be sent as
// they are: an empty ID would address the collection instead of one item, and
// a line break has no business in a URL.
func requireID(value, label string) (string, error) {
	id := strings.TrimSpace(value)
	if id == "" {
		return "", fmt.Errorf("sparkray: %s is required", label)
	}
	if strings.ContainsAny(id, "\r\n") {
		return "", fmt.Errorf("sparkray: %s must not contain line breaks", label)
	}
	return id, nil
}

// bareAssetID accepts the bare ID (ast_...) or the reference used in model
// inputs (sparkray://a/ast_...), so a value copied from either place works.
func bareAssetID(value, label string) (string, error) {
	id, err := requireID(value, label)
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(id, AssetURIPrefix) {
		return requireID(strings.TrimPrefix(id, AssetURIPrefix), label)
	}
	return id, nil
}

func assetPath(assetID string) (string, error) {
	id, err := bareAssetID(assetID, "assetID")
	if err != nil {
		return "", err
	}
	return "/api/v1/assets/" + url.PathEscape(id), nil
}

func withQuery(path string, query url.Values) string {
	if len(query) == 0 {
		return path
	}
	return path + "?" + query.Encode()
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}
