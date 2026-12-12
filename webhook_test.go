package sparkray

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

const webhookSecret = "whsec_test_0000"

var webhookNow = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

const webhookBody = `{"event":"task.succeeded","taskId":"sr_1","model":"m","state":"succeeded","settled":true,` +
	`"cost":"0.04","createdAt":"2026-12-12T09:59:00Z","completedAt":"2026-12-12T09:59:40Z","output":{"images":["https://media.example/1.png"]}}`

func webhookHeaders(timestamp time.Time, body string, signature, previous string) http.Header {
	header := http.Header{}
	ts := strconv.FormatInt(timestamp.Unix(), 10)
	if signature == "" {
		signature = WebhookSignature(webhookSecret, ts, []byte(body))
	}
	header.Set(WebhookHeaderTimestamp, ts)
	header.Set(WebhookHeaderSignature, signature)
	if previous != "" {
		header.Set(WebhookHeaderPreviousSignature, previous)
	}
	header.Set(WebhookHeaderEvent, "task.succeeded")
	header.Set(WebhookHeaderDelivery, "whd_1")
	return header
}

func TestWebhookSignatureIsHexHMACOverTimestampDotBody(t *testing.T) {
	// Fixed vector: HMAC-SHA256("whsec_test_0000", "1765533600.{}").
	got := WebhookSignature(webhookSecret, "1765533600", []byte("{}"))
	if !strings.HasPrefix(got, "v1=") || len(got) != 3+64 || strings.ToLower(got) != got {
		t.Fatalf("signature = %q", got)
	}
	if got == WebhookSignature(webhookSecret, "1765533601", []byte("{}")) || got == WebhookSignature("other", "1765533600", []byte("{}")) {
		t.Error("the signature does not cover the timestamp and the secret")
	}
}

func TestAFreshAuthenticDeliveryIsAcceptedAndParsed(t *testing.T) {
	event, err := verifyWebhookAt(webhookSecret, webhookHeaders(webhookNow, webhookBody, "", ""), []byte(webhookBody), 0, webhookNow)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if event.Event != WebhookEventTaskSucceeded || event.TaskID != "sr_1" || event.DeliveryID != "whd_1" || !event.Settled ||
		event.Cost != "0.04" || event.CompletedAt == nil || !strings.Contains(string(event.Output), "1.png") {
		t.Errorf("event = %+v", event)
	}

	// The exported entry points use the real clock.
	now := time.Now()
	header := webhookHeaders(now, webhookBody, "", "")
	if taskID, err := VerifyWebhook(webhookSecret, header, []byte(webhookBody), 0); err != nil || taskID != "sr_1" {
		t.Errorf("VerifyWebhook = %q, %v", taskID, err)
	}
	if event, err := ParseWebhook(webhookSecret, header, []byte(webhookBody), time.Minute); err != nil || event.State != "succeeded" {
		t.Errorf("ParseWebhook = %+v, %v", event, err)
	}
}

func TestTheTestEventVerifies(t *testing.T) {
	body := `{"event":"webhook.test","test":true,"version":1}`
	event, err := verifyWebhookAt(webhookSecret, webhookHeaders(webhookNow, body, "", ""), []byte(body), 0, webhookNow)
	if err != nil || event.Event != WebhookEventTest || !event.Test || event.Version != 1 || event.TaskID != "" {
		t.Fatalf("event %+v, err %v", event, err)
	}
}

// During a rotation the previous secret's signature arrives in its own header; either one verifies.
func TestThePreviousSignatureIsAcceptedDuringARotation(t *testing.T) {
	ts := strconv.FormatInt(webhookNow.Unix(), 10)
	oldSignature := WebhookSignature(webhookSecret, ts, []byte(webhookBody))
	newSignature := WebhookSignature("whsec_new_0000", ts, []byte(webhookBody))
	header := webhookHeaders(webhookNow, webhookBody, newSignature, oldSignature)
	if _, err := verifyWebhookAt(webhookSecret, header, []byte(webhookBody), 0, webhookNow); err != nil {
		t.Errorf("the old secret no longer verifies during a rotation: %v", err)
	}
	if _, err := verifyWebhookAt("whsec_new_0000", header, []byte(webhookBody), 0, webhookNow); err != nil {
		t.Errorf("the new secret does not verify: %v", err)
	}
	if _, err := verifyWebhookAt("whsec_other_0000", header, []byte(webhookBody), 0, webhookNow); !errors.Is(err, ErrWebhookSignature) {
		t.Errorf("an unrelated secret verified: %v", err)
	}
}

func TestATamperedBodyFailsTheSignature(t *testing.T) {
	header := webhookHeaders(webhookNow, webhookBody, "", "")
	// Re-encoding the JSON (here: one extra space) is enough to break it, which is why the raw
	// bytes must be verified.
	tampered := strings.Replace(webhookBody, `"cost":"0.04"`, `"cost": "0.04"`, 1)
	if _, err := verifyWebhookAt(webhookSecret, header, []byte(tampered), 0, webhookNow); !errors.Is(err, ErrWebhookSignature) {
		t.Errorf("err = %v", err)
	}
}

// A forged and stale delivery is reported as forged: "stale" is the alert that makes an operator
// widen the tolerance, which is the one knob that would let a replay through.
func TestASignatureFailureIsReportedBeforeStaleness(t *testing.T) {
	old := webhookNow.Add(-2 * time.Hour)
	forged := webhookHeaders(old, webhookBody, "v1="+strings.Repeat("0", 64), "")
	_, err := verifyWebhookAt(webhookSecret, forged, []byte(webhookBody), 0, webhookNow)
	if !errors.Is(err, ErrWebhookSignature) || errors.Is(err, ErrWebhookStale) {
		t.Errorf("err = %v", err)
	}
	authentic := webhookHeaders(old, webhookBody, "", "")
	if _, err := verifyWebhookAt(webhookSecret, authentic, []byte(webhookBody), 0, webhookNow); !errors.Is(err, ErrWebhookStale) {
		t.Errorf("an authentic but stale delivery: %v", err)
	}
	future := webhookHeaders(webhookNow.Add(10*time.Minute), webhookBody, "", "")
	if _, err := verifyWebhookAt(webhookSecret, future, []byte(webhookBody), 0, webhookNow); !errors.Is(err, ErrWebhookStale) {
		t.Errorf("a delivery from the future: %v", err)
	}
	if _, err := verifyWebhookAt(webhookSecret, future, []byte(webhookBody), 15*time.Minute, webhookNow); err != nil {
		t.Errorf("a custom tolerance was ignored: %v", err)
	}
}

func TestMalformedDeliveriesAreRejected(t *testing.T) {
	good := webhookHeaders(webhookNow, webhookBody, "", "")
	cases := map[string]func() (string, http.Header, string){
		"no secret": func() (string, http.Header, string) { return "", good, webhookBody },
		"no timestamp": func() (string, http.Header, string) {
			h := good.Clone()
			h.Del(WebhookHeaderTimestamp)
			return webhookSecret, h, webhookBody
		},
		"no signature": func() (string, http.Header, string) {
			h := good.Clone()
			h.Del(WebhookHeaderSignature)
			return webhookSecret, h, webhookBody
		},
		"another scheme": func() (string, http.Header, string) {
			h := good.Clone()
			h.Set(WebhookHeaderSignature, "v0="+strings.Repeat("a", 64))
			return webhookSecret, h, webhookBody
		},
		"timestamp not a number": func() (string, http.Header, string) {
			h := good.Clone()
			h.Set(WebhookHeaderTimestamp, "yesterday")
			return webhookSecret, h, webhookBody
		},
		"signed but not JSON": func() (string, http.Header, string) {
			return webhookSecret, webhookHeaders(webhookNow, "not json", "", ""), "not json"
		},
	}
	for name, build := range cases {
		secret, header, body := build()
		if _, err := verifyWebhookAt(secret, header, []byte(body), 0, webhookNow); !errors.Is(err, ErrWebhookRejected) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestSeveralSignaturesInOneHeaderAreTried(t *testing.T) {
	ts := strconv.FormatInt(webhookNow.Unix(), 10)
	valid := WebhookSignature(webhookSecret, ts, []byte(webhookBody))
	header := webhookHeaders(webhookNow, webhookBody, "v1="+strings.Repeat("0", 64)+", "+strings.ToUpper(valid[3:]), "")
	header.Set(WebhookHeaderSignature, "v1="+strings.Repeat("0", 64)+", v1="+strings.ToUpper(valid[3:]))
	if _, err := verifyWebhookAt(webhookSecret, header, []byte(webhookBody), 0, webhookNow); err != nil {
		t.Errorf("err = %v", err)
	}
}
