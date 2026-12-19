package sparkray

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// The contract pinned in contracts/openapi.yaml is a byte-for-byte copy of the canonical file. These
// tests run offline against that copy. The comparison with the published copy is opt-in:
//
//	SPARKRAY_CHECK_LIVE_CONTRACT=1 go test -run TestContractHasNotDrifted ./...
//
// and when it is requested it genuinely fails on drift, on a non-200 answer and on an unreachable
// host — a check that was asked for never turns into a skip.
const defaultLiveContractURL = "https://sparkray.ai/docs/openapi.yaml"

func readContract(t *testing.T) string {
	t.Helper()
	local, err := os.ReadFile("contracts/openapi.yaml")
	if err != nil {
		t.Fatalf("read the pinned contract: %v", err)
	}
	return string(local)
}

// TestContractHasNotDrifted pins the enums this package hard-codes to the contract: a value missing
// here is refused locally before the server ever sees it, and that failure emits no other signal.
func TestContractHasNotDrifted(t *testing.T) {
	text := readContract(t)

	if os.Getenv("SPARKRAY_CHECK_LIVE_CONTRACT") == "1" {
		source := os.Getenv("SPARKRAY_CONTRACT_URL")
		if source == "" {
			source = defaultLiveContractURL
		}
		if live := fetchLiveContract(t, source); live != text {
			t.Fatalf("contracts/openapi.yaml differs from %s; refresh the copy and re-check every constant "+
				"this package hard-codes against the diff", source)
		}
	}

	assertEnum(t, text, "    TaskRecord:", "state:", []string{
		StateQueued, StateRunning, StateSucceeded, StateFailed, StateCanceled, StateExpired,
	})
	assertEnum(t, text, "    TaskRecord:", "contentState:", []string{ContentPresent, ContentExpired, ContentPurged})
	assertEnum(t, text, "    ErrorEnvelope:", "reason:", errorReasons)
	assertEnum(t, text, "      operationId: listAssets", "name: sort,", assetSorts)
	assertEnum(t, text, "      operationId: listAssets", "name: kind,", assetKinds)
	assertEnum(t, text, "    AssetCreateRequest:", "source:", assetSources)
	assertEnum(t, text, "    WebhookTaskEvent:", "event:", []string{WebhookEventTaskSucceeded, WebhookEventTaskFailed})
}

func fetchLiveContract(t *testing.T, source string) string {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, source, nil)
	if err != nil {
		t.Fatalf("build the contract request: %v", err)
	}
	// The docs host refuses requests without a User-Agent.
	request.Header.Set("User-Agent", "sparkray-contract-check")
	response, err := (&http.Client{Timeout: 30 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("the live contract check was requested but %s is unreachable: %v", source, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("the live contract check was requested but %s answered %d", source, response.StatusCode)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read %s: %v", source, err)
	}
	return string(body)
}

func TestTheLiveContractCheckFailsWhenRequestedAndDrifted(t *testing.T) {
	drifted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte("openapi: 3.1.0\n"))
	}))
	defer drifted.Close()
	if got := fetchLiveContract(t, drifted.URL); got == readContract(t) {
		t.Fatal("the stub contract should differ from the pinned copy")
	}
	// The drift branch itself is exercised by running TestContractHasNotDrifted with
	// SPARKRAY_CHECK_LIVE_CONTRACT=1 and SPARKRAY_CONTRACT_URL pointing at a drifted copy; it ends
	// in t.Fatalf, which cannot be observed from inside the same test binary without a subprocess.
}

var enumPattern = regexp.MustCompile(`enum:\s*\[([^\]]+)\]`)

func assertEnum(t *testing.T, contract, anchor, field string, ours []string) {
	t.Helper()
	start := strings.Index(contract, anchor)
	if start < 0 {
		t.Fatalf("the contract has no %s", anchor)
	}
	window := contract[start:min(start+4000, len(contract))]
	at := strings.Index(window, field)
	if at < 0 {
		t.Fatalf("%s has no %s", anchor, field)
	}
	match := enumPattern.FindStringSubmatch(window[at:min(at+600, len(window))])
	if match == nil {
		t.Fatalf("%s %s has no enum", anchor, field)
	}
	var theirs []string
	for _, value := range strings.Split(match[1], ",") {
		theirs = append(theirs, strings.Trim(strings.TrimSpace(value), `'"`))
	}
	flat := append([]string(nil), ours...)
	sort.Strings(flat)
	sort.Strings(theirs)
	if strings.Join(flat, ",") != strings.Join(theirs, ",") {
		t.Errorf("%s %s drifted:\n  package:  %v\n  contract: %v", anchor, field, flat, theirs)
	}
}

// routeTemplates turns the concrete paths this test sends into the contract's path templates.
var routeTemplates = []struct {
	pattern  *regexp.Regexp
	template string
}{
	{regexp.MustCompile(`^/v1/tasks/[^/]+/content$`), "/v1/tasks/{taskId}/content"},
	{regexp.MustCompile(`^/v1/tasks/[^/]+$`), "/v1/tasks/{taskId}"},
	{regexp.MustCompile(`^/api/v1/models/.+$`), "/api/v1/models/{model}"},
	{regexp.MustCompile(`^/api/v1/files/[^/]+/commit$`), "/api/v1/files/{fileId}/commit"},
	{regexp.MustCompile(`^/api/v1/assets/entities/[^/]+$`), "/api/v1/assets/entities/{id}"},
	{regexp.MustCompile(`^/api/v1/assets/entities$`), "/api/v1/assets/entities"},
	{regexp.MustCompile(`^/api/v1/assets/usage$`), "/api/v1/assets/usage"},
	{regexp.MustCompile(`^/api/v1/assets/[^/]+$`), "/api/v1/assets/{assetId}"},
}

func routeTemplate(path string) string {
	for _, route := range routeTemplates {
		if route.pattern.MatchString(path) {
			return route.template
		}
	}
	return path
}

// contractHasOperation reports whether the contract declares method on path.
func contractHasOperation(contract, method, path string) bool {
	start := strings.Index(contract, "\n  "+path+":\n")
	if start < 0 {
		return false
	}
	block := contract[start+1:]
	if end := regexp.MustCompile(`\n  [/A-Za-z]`).FindStringIndex(block[1:]); end != nil {
		block = block[:end[0]+1]
	}
	return strings.Contains(block, "\n    "+strings.ToLower(method)+":")
}

// TestEveryCallTargetsARouteInTheContract calls every public method against a permissive stub and
// checks that each request it sent is an operation of the contract — so a method for a route the
// server does not have cannot come back unnoticed.
func TestEveryCallTargetsARouteInTheContract(t *testing.T) {
	contract := readContract(t)
	var mu sync.Mutex
	var calls []string
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		mu.Unlock()
		switch {
		case r.URL.Path == "/storage":
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/api/v1/jobs/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
		case strings.HasPrefix(r.URL.Path, "/v1/"):
			w.Header().Set("Content-Type", "application/json")
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusAccepted)
			}
			_, _ = w.Write([]byte(`{"taskId":"sr_x","id":"sr_x","state":"succeeded","object":"list","data":[],"has_more":false,"next_cursor":""}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"code":200,"msg":"success","data":{"fileId":"fil_x","uploadUrl":"%s/storage","method":"PUT",
				"maxBytes":100,"amountUsd":"0.05","amount":"0.05","items":[]}}`, server.URL)
		}
	}))
	defer server.Close()
	client, err := New(Options{APIKey: testKey, BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	must := func(name string, err error) {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	input := CreateTaskInput{Model: "pub/model/text-to-image", Input: map[string]any{"prompt": "p"}}
	_, err = client.ListModels(ctx, ListModelsOptions{})
	must("ListModels", err)
	_, err = client.GetModel(ctx, "pub/model/text-to-image")
	must("GetModel", err)
	_, err = client.ListModelIDs(ctx)
	must("ListModelIDs", err)
	_, err = client.Quote(ctx, input)
	must("Quote", err)
	_, err = client.CreateTask(ctx, input, "")
	must("CreateTask", err)
	_, _, err = client.CreateTaskGuarded(ctx, input, GuardOptions{MaxCostUSD: "1"})
	must("CreateTaskGuarded", err)
	_, err = client.GetTask(ctx, "sr_x")
	must("GetTask", err)
	_, err = client.ListTasks(ctx, ListTasksOptions{})
	must("ListTasks", err)
	_, err = client.PurgeTask(ctx, "sr_x")
	must("PurgeTask", err)
	_, err = client.RetryTask(ctx, "sr_x", "")
	must("RetryTask", err)
	stream, err := client.Stream(ctx, StreamInput{Model: "pub/text-model/chat"})
	must("Stream", err)
	if stream != nil {
		for stream.Next() {
		}
		must("Stream.Err", stream.Err())
		_ = stream.Close()
	}
	_, err = client.GetBalance(ctx)
	must("GetBalance", err)
	_, err = client.GetUsage(ctx, UsageOptions{})
	must("GetUsage", err)
	_, err = client.Upload(ctx, []byte("x"), "image/png")
	must("Upload", err)
	_, err = client.ImportFile(ctx, "https://example.com/w.safetensors", "")
	must("ImportFile", err)
	_, err = client.CreateDownloadURL(ctx, "sr_x", "")
	must("CreateDownloadURL", err)
	_, err = client.ListAssets(ctx, ListAssetsOptions{})
	must("ListAssets", err)
	_, err = client.SaveAsset(ctx, SaveAssetInput{Source: AssetSourceUpload, FileID: "fil_x"}, "")
	must("SaveAsset", err)
	_, err = client.GetAsset(ctx, "ast_x")
	must("GetAsset", err)
	_, err = client.UpdateAsset(ctx, "ast_x", UpdateAssetInput{Name: "n"})
	must("UpdateAsset", err)
	_, err = client.DeleteAsset(ctx, "ast_x")
	must("DeleteAsset", err)

	_, err = client.GetAssetsUsage(ctx)
	must("GetAssetsUsage", err)
	_, err = client.ListAssetEntities(ctx, ListAssetEntitiesOptions{})
	must("ListAssetEntities", err)
	_, err = client.GetAssetEntity(ctx, "ent_1")
	must("GetAssetEntity", err)
	_, err = client.EnhancePrompt(ctx, EnhancePromptInput{Prompt: "sun"})
	must("EnhancePrompt", err)

	seen := map[string]bool{}
	for _, call := range calls {
		method, path, _ := strings.Cut(call, " ")
		if path == "/storage" {
			continue
		}
		template := routeTemplate(path)
		seen[method+" "+template] = true
		if !contractHasOperation(contract, method, template) {
			t.Errorf("%s %s (%s) is not an operation of the contract", method, template, path)
		}
	}
	if len(seen) < 24 {
		t.Errorf("only %d distinct operations were exercised: %v", len(seen), seen)
	}
	for _, removed := range []string{"/v1beta", "cancel", "/jobs/createTask", "/jobs/recordInfo"} {
		for operation := range seen {
			if strings.Contains(operation, removed) {
				t.Errorf("%s is called although it is not a default route of this package", operation)
			}
		}
	}
}

func TestContractOperationLookup(t *testing.T) {
	contract := readContract(t)
	if !contractHasOperation(contract, "DELETE", "/v1/tasks/{taskId}/content") ||
		contractHasOperation(contract, "GET", "/v1/tasks/{taskId}/content") ||
		!contractHasOperation(contract, "GET", "/api/v1/assets/usage") {
		t.Error("contractHasOperation does not read the contract correctly")
	}
}
