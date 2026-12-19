package sparkray

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

const assetJSON = `{"id":"ast_1","uri":"sparkray://a/ast_1","url":"https://preview.example/ast_1?sig=x",
	"urlExpiresAt":"2026-12-12T10:20:00Z","name":"Hero portrait","kind":"image","contentType":"image/png",
	"bytes":2048,"width":1024,"height":768,"source":"task_output","sourceId":"sr_1","favorite":false,
	"tags":["hero"],"model":"example/image-model/text-to-image","workspaceId":"ws_1","canRename":true,
	"canDelete":true,"createdAt":"2026-12-12T10:00:00Z"}`

func TestSaveAssetPostsOneSourceAndDecodesTheAsset(t *testing.T) {
	api := newScriptedAPI(t, okData(strings.Replace(assetJSON, `"createdAt"`, `"existing":true,"createdAt"`, 1)))
	asset, err := api.client(t).SaveAsset(context.Background(), SaveAssetInput{
		Source: AssetSourceTaskOutput, TaskID: " sr_1 ", Key: "out_0", Name: "Hero portrait",
	}, "")
	if err != nil {
		t.Fatalf("SaveAsset: %v", err)
	}
	seen := api.only(t)
	if seen.method != http.MethodPost || seen.path() != "/api/v1/assets" {
		t.Errorf("request = %s %s", seen.method, seen.uri)
	}
	if fmt.Sprint(seen.json(t)) != "map[key:out_0 name:Hero portrait source:task_output taskId:sr_1]" {
		t.Errorf("body = %s", seen.body)
	}
	if seen.header.Get("Idempotency-Key") != "" {
		t.Errorf("an Idempotency-Key was invented: %q", seen.header.Get("Idempotency-Key"))
	}
	if asset.URI != "sparkray://a/ast_1" || !asset.Existing || asset.Tags[0] != "hero" || !asset.CanDelete || asset.URLExpiresAt == nil {
		t.Errorf("asset = %+v", asset)
	}
}

func TestSaveAssetIsRetriedBecauseASecondSaveReturnsTheFirst(t *testing.T) {
	api := newScriptedAPI(t, failed(503, 503, "", nil), okData(assetJSON))
	if _, err := api.client(t).SaveAsset(context.Background(), SaveAssetInput{Source: AssetSourceUpload, FileID: "fil_1"}, "my-key"); err != nil {
		t.Fatalf("SaveAsset: %v", err)
	}
	seen := api.requests()
	if len(seen) != 2 || seen[0].header.Get("Idempotency-Key") != "my-key" || seen[1].header.Get("Idempotency-Key") != "my-key" {
		t.Errorf("requests = %v", seen)
	}
}

func TestMalformedSavesAreRefusedBeforeAnyRequest(t *testing.T) {
	api := newScriptedAPI(t)
	client := api.client(t)
	for name, input := range map[string]SaveAssetInput{
		"no source":           {TaskID: "sr_1"},
		"url source":          {Source: "url"},
		"task without id":     {Source: AssetSourceTaskOutput},
		"task with a file":    {Source: AssetSourceTaskOutput, TaskID: "sr_1", FileID: "fil_1"},
		"blank key":           {Source: AssetSourceTaskOutput, TaskID: "sr_1", Key: "  "},
		"upload without file": {Source: AssetSourceUpload},
		"upload with a task":  {Source: AssetSourceUpload, FileID: "fil_1", TaskID: "sr_1"},
	} {
		if _, err := client.SaveAsset(context.Background(), input, ""); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := client.SaveAsset(context.Background(), SaveAssetInput{Source: AssetSourceUpload, FileID: "fil_1"}, "a\nb"); err == nil {
		t.Error("a key with a line break was accepted")
	}
	if len(api.requests()) != 0 {
		t.Errorf("requests were sent: %v", api.requests())
	}
}

func TestAFullLibraryIsReturnedWithItsReason(t *testing.T) {
	api := newScriptedAPI(t, failed(409, 409, `{"reason":"LIBRARY_FULL"}`, nil))
	_, err := api.client(t).SaveAsset(context.Background(), SaveAssetInput{Source: AssetSourceUpload, FileID: "fil_1"}, "")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Reason != ReasonLibraryFull || len(api.requests()) != 1 {
		t.Fatalf("err = %v after %d requests", err, len(api.requests()))
	}
}

func TestListAssetsEncodesEveryFilter(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"items":[`+assetJSON+`],"usage":{"count":1,"bytes":2048},
		"limits":{"maxCount":100,"maxBytes":1000000,"maxFileBytes":100000,"nameMaxChars":120},"nextCursor":null}`))
	list, err := api.client(t).ListAssets(context.Background(), ListAssetsOptions{
		Kind: "image", Source: AssetSourceUpload, Q: "hero", Favorite: boolPtr(false),
		Model: []string{"m1", "m2"}, Tag: []string{"a", "b"}, Sort: AssetSortName,
	})
	if err != nil {
		t.Fatalf("ListAssets: %v", err)
	}
	seen := api.only(t)
	want := "favorite=false&kind=image&model=m1&model=m2&q=hero&sort=name&source=upload&tag=a&tag=b"
	if seen.path() != "/api/v1/assets" || seen.query().Encode() != want {
		t.Errorf("request = %s", seen.uri)
	}
	if len(list.Items) != 1 || list.Usage.Count != 1 || list.Limits.NameMaxChars != 120 || list.NextCursor != "" {
		t.Errorf("list = %+v", list)
	}
}

func TestInvalidListFiltersSendNothing(t *testing.T) {
	api := newScriptedAPI(t)
	client := api.client(t)
	for name, opts := range map[string]ListAssetsOptions{
		"sort":   {Sort: "popular"},
		"source": {Source: "url"},
		"kind":   {Kind: "document"},
		"model":  {Model: []string{"m", " "}},
		"tag":    {Tag: []string{""}},
	} {
		if _, err := client.ListAssets(context.Background(), opts); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if err := client.EachAsset(context.Background(), ListAssetsOptions{}, nil); err == nil {
		t.Error("a nil callback was accepted")
	}
	if len(api.requests()) != 0 {
		t.Errorf("requests were sent: %v", api.requests())
	}
}

func TestEachAssetVisitsTheListAndStopsWhenAsked(t *testing.T) {
	second := strings.Replace(assetJSON, "ast_1", "ast_2", -1)
	api := newScriptedAPI(t,
		okData(`{"items":[`+assetJSON+`,`+second+`],"usage":{"count":2,"bytes":0},"limits":{"maxCount":0,"maxBytes":0,"maxFileBytes":0,"nameMaxChars":0}}`),
		okData(`{"items":[`+assetJSON+`,`+second+`],"usage":{"count":2,"bytes":0},"limits":{"maxCount":0,"maxBytes":0,"maxFileBytes":0,"nameMaxChars":0}}`),
		failed(403, 403, "", nil),
	)
	client := api.client(t)
	var ids []string
	if err := client.EachAsset(context.Background(), ListAssetsOptions{}, func(a LibraryAsset) bool { ids = append(ids, a.ID); return true }); err != nil {
		t.Fatal(err)
	}
	visits := 0
	if err := client.EachAsset(context.Background(), ListAssetsOptions{}, func(LibraryAsset) bool { visits++; return false }); err != nil {
		t.Fatal(err)
	}
	if strings.Join(ids, ",") != "ast_1,ast_2" || visits != 1 {
		t.Errorf("ids %v, visits %d", ids, visits)
	}
	if err := client.EachAsset(context.Background(), ListAssetsOptions{}, func(LibraryAsset) bool { return true }); !errors.Is(err, ErrPermission) {
		t.Errorf("err = %v", err)
	}
}

func TestOneAssetIsAddressedByIDOrReference(t *testing.T) {
	api := newScriptedAPI(t,
		okData(assetJSON),
		okData(assetJSON),
		okData(`{"id":"ast_1","deleted":true}`),
	)
	client := api.client(t)
	ctx := context.Background()
	if _, err := client.GetAsset(ctx, "ast_1"); err != nil {
		t.Fatal(err)
	}
	tags := []string{}
	if _, err := client.UpdateAsset(ctx, "sparkray://a/ast_1", UpdateAssetInput{Favorite: boolPtr(true), Tags: &tags}); err != nil {
		t.Fatal(err)
	}
	deleted, err := client.DeleteAsset(ctx, "sparkray://a/ast_1")
	if err != nil || !deleted.Deleted {
		t.Fatalf("DeleteAsset: %+v, %v", deleted, err)
	}
	seen := api.requests()
	for i, want := range []string{"GET /api/v1/assets/ast_1", "PATCH /api/v1/assets/ast_1", "DELETE /api/v1/assets/ast_1"} {
		if got := seen[i].method + " " + seen[i].path(); got != want {
			t.Errorf("request %d = %s, want %s", i, got, want)
		}
	}
	if seen[1].body != `{"favorite":true,"tags":[]}` {
		t.Errorf("update body = %s", seen[1].body)
	}
}

func TestEmptyIDsAndEmptyUpdatesSendNothing(t *testing.T) {
	api := newScriptedAPI(t)
	client := api.client(t)
	ctx := context.Background()
	if _, err := client.GetAsset(ctx, ""); err == nil {
		t.Error("GetAsset with an empty ID")
	}
	if _, err := client.GetAsset(ctx, AssetURIPrefix); err == nil {
		t.Error("GetAsset with a bare prefix")
	}
	if _, err := client.UpdateAsset(ctx, "ast_1", UpdateAssetInput{}); err == nil {
		t.Error("an empty update was sent")
	}
	if _, err := client.UpdateAsset(ctx, "", UpdateAssetInput{Name: "x"}); err == nil {
		t.Error("UpdateAsset with an empty ID")
	}
	if _, err := client.DeleteAsset(ctx, "a\nb"); err == nil {
		t.Error("DeleteAsset with a line break")
	}
	if len(api.requests()) != 0 {
		t.Errorf("requests were sent: %v", api.requests())
	}
}

// Deleting and renaming are not resent automatically: a resend after an unseen success would
// answer 404 and hide the success.
func TestDeleteAndUpdateAreNotRetried(t *testing.T) {
	api := newScriptedAPI(t, failed(503, 503, "", nil), failed(503, 503, "", nil))
	client := api.client(t)
	if _, err := client.DeleteAsset(context.Background(), "ast_1"); err == nil {
		t.Error("no error")
	}
	if _, err := client.UpdateAsset(context.Background(), "ast_1", UpdateAssetInput{Name: "n"}); err == nil {
		t.Error("no error")
	}
	if len(api.requests()) != 2 {
		t.Errorf("%d requests, want 2", len(api.requests()))
	}
}

func TestAnAssetIDIsPathEscaped(t *testing.T) {
	api := newScriptedAPI(t, okData(assetJSON))
	if _, err := api.client(t).GetAsset(context.Background(), "ast_1/../x"); err != nil {
		t.Fatal(err)
	}
	if uri := api.only(t).uri; uri != "/api/v1/assets/ast_1%2F..%2Fx" {
		t.Errorf("uri = %s", uri)
	}
}

func TestUploadAssetFileUploadsCommitsAndSavesUnderTheFileName(t *testing.T) {
	api := newUploadAPI(t, false)
	asset, err := api.client(t).UploadAssetFile(context.Background(), writeTemp(t, "portrait.png", "bytes"), UploadAssetOptions{})
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if asset.URI != "sparkray://a/ast_1" {
		t.Errorf("asset = %+v", asset)
	}
	want := "POST /api/v1/common/upload-url,PUT /storage/fil_9,POST /api/v1/files/fil_9/commit,POST /api/v1/assets"
	if got := strings.Join(api.routes, ","); got != want {
		t.Errorf("routes = %s", got)
	}
	if fmt.Sprint(api.saved) != "map[fileId:fil_9 name:portrait.png source:upload]" {
		t.Errorf("save body = %v", api.saved)
	}
}

func TestUploadAssetFileHonoursAnExplicitNameAndSavesNothingWhenTheUploadFails(t *testing.T) {
	named := newUploadAPI(t, false)
	path := writeTemp(t, "portrait.png", "bytes")
	if _, err := named.client(t).UploadAssetFile(context.Background(), path, UploadAssetOptions{Name: "Hero"}); err != nil {
		t.Fatalf("upload: %v", err)
	}
	if named.saved["name"] != "Hero" {
		t.Errorf("save body = %v", named.saved)
	}
	refused := newUploadAPI(t, true)
	if _, err := refused.client(t).UploadAssetFile(context.Background(), path, UploadAssetOptions{}); err == nil {
		t.Fatal("a refused upload reported success")
	}
	if refused.saved != nil {
		t.Error("an asset was saved although its upload failed")
	}
}

// The default name is cut by character, not by byte.
func TestTheDefaultNameIsCutToEightyCharacters(t *testing.T) {
	api := newUploadAPI(t, false)
	stem := strings.Repeat("éα", 50)
	if _, err := api.client(t).UploadAssetFile(context.Background(), writeTemp(t, stem+".png", "bytes"), UploadAssetOptions{}); err != nil {
		t.Fatalf("upload: %v", err)
	}
	if name, _ := api.saved["name"].(string); name != string([]rune(stem)[:80]) {
		t.Errorf("name = %q", name)
	}
}

func TestLibraryV2(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"tier":{"name":"Starter"},"usage":{"bytes":17}}`), okData(`{"items":[{"id":"ent_1"}],"nextCursor":"b"}`), okData(`{"assets":[{"uri":"sparkray://a/ast_1"}]}`))
	client := api.client(t)
	ctx := context.Background()
	usage, err := client.GetAssetsUsage(ctx)
	if err != nil || usage.Tier.Name != "Starter" || usage.Usage.Bytes != 17 {
		t.Fatalf("usage: %v %v", usage, err)
	}
	page, err := client.ListAssetEntities(ctx, ListAssetEntitiesOptions{Kind: "character", Cursor: "a+b", Limit: 2})
	if err != nil || page.NextCursor != "b" || page.Items[0].ID != "ent_1" {
		t.Fatalf("list: %v %v", page, err)
	}
	entity, err := client.GetAssetEntity(ctx, "a/b")
	if err != nil || entity.Assets[0].URI != "sparkray://a/ast_1" {
		t.Fatalf("entity: %v %v", entity, err)
	}
	calls := api.requests()
	if calls[0].uri != "/api/v1/assets/usage" || calls[1].uri != "/api/v1/assets/entities?cursor=a%2Bb&kind=character&limit=2" || calls[2].uri != "/api/v1/assets/entities/a%2Fb" {
		t.Errorf("calls: %v", calls)
	}
	if _, err := client.GetAssetEntity(ctx, " "); err == nil {
		t.Error("empty ID accepted")
	}
}

func TestEnhancePrompt(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"prompt":"sunset","costUsd":"0.001","settled":true}`))
	result, err := api.client(t).EnhancePrompt(context.Background(), EnhancePromptInput{Prompt: "sun", TaskType: "text-to-image", Approach: "expand", Look: "anime", IdempotencyKey: "key1"})
	if err != nil || result.CostUSD != "0.001" || !result.Settled {
		t.Fatalf("result: %v %v", result, err)
	}
	call := api.only(t)
	if call.header.Get("Idempotency-Key") != "key1" || call.uri != "/api/v1/prompts/enhance" || fmt.Sprint(call.json(t)) != "map[approach:expand look:anime prompt:sun task:text-to-image]" {
		t.Errorf("request: %v", call)
	}
}
