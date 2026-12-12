package sparkray

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Webhook events. task.failed covers failed, expired and canceled; read State.
const (
	WebhookEventTaskSucceeded = "task.succeeded"
	WebhookEventTaskFailed    = "task.failed"
	WebhookEventTest          = "webhook.test"
)

// Webhook headers.
const (
	WebhookHeaderEvent             = "X-SparkRay-Event"
	WebhookHeaderDelivery          = "X-SparkRay-Delivery"
	WebhookHeaderTimestamp         = "X-SparkRay-Timestamp"
	WebhookHeaderSignature         = "X-SparkRay-Signature"
	WebhookHeaderPreviousSignature = "X-SparkRay-Previous-Signature"
)

// Webhook rejection reasons. Every one of them wraps ErrWebhookRejected, so a
// handler that only wants to answer 401 can test for that alone.
var (
	ErrWebhookRejected  = errors.New("sparkray: webhook rejected")
	ErrWebhookStale     = fmt.Errorf("%w: timestamp outside the tolerance window", ErrWebhookRejected)
	ErrWebhookSignature = fmt.Errorf("%w: signature mismatch", ErrWebhookRejected)
)

// WebhookEvent is a verified webhook delivery.
//
// Treat it as a hint: answer 2xx fast, dedupe on DeliveryID, and re-read
// GetTask for the authoritative record. A redelivery never re-runs or
// re-bills a task.
type WebhookEvent struct {
	// DeliveryID is the X-SparkRay-Delivery header; dedupe on it.
	DeliveryID string `json:"-"`

	Event   string `json:"event"`
	TaskID  string `json:"taskId,omitempty"`
	Model   string `json:"model,omitempty"`
	State   string `json:"state,omitempty"`
	Settled bool   `json:"settled,omitempty"`
	// Cost is the final charge once Settled is true, and the reservation
	// before that.
	Cost        string          `json:"cost,omitempty"`
	CreatedAt   *time.Time      `json:"createdAt,omitempty"`
	CompletedAt *time.Time      `json:"completedAt,omitempty"`
	Output      json.RawMessage `json:"output,omitempty"`
	// ErrorCode and ErrorMessage are set on task.failed.
	ErrorCode    string `json:"errorCode,omitempty"`
	ErrorMessage string `json:"errorMessage,omitempty"`
	// Test and Version are set on webhook.test.
	Test    bool `json:"test,omitempty"`
	Version int  `json:"version,omitempty"`
}

// VerifyWebhook authenticates one webhook delivery and returns the task ID it
// names ("" for a webhook.test delivery).
//
// The signature is
//
//	"v1=" + hex( HMAC-SHA256( secret, "<X-SparkRay-Timestamp>" + "." + <raw body> ) )
//
// in X-SparkRay-Signature, and during a secret rotation also in
// X-SparkRay-Previous-Signature; the delivery is accepted when either one
// matches secret. The comparison is constant-time.
//
// rawBody must be the exact bytes that arrived, read before any JSON parsing:
// decoding and re-encoding changes key order, spacing and escaping, and the
// signature then fails for a reason that looks like a wrong secret.
//
// The signature is checked before the timestamp, so a forged delivery is
// reported as ErrWebhookSignature rather than as merely stale. tolerance
// bounds the accepted clock skew; pass 0 for WebhookTolerance.
//
// secret is the account webhook signing key for a per-task webhookUrl, or the
// endpoint's own secret for a registered endpoint.
func VerifyWebhook(secret string, header http.Header, rawBody []byte, tolerance time.Duration) (string, error) {
	event, err := verifyWebhookAt(secret, header, rawBody, tolerance, time.Now())
	if err != nil {
		return "", err
	}
	return event.TaskID, nil
}

// ParseWebhook verifies a delivery exactly like VerifyWebhook and then decodes
// it.
func ParseWebhook(secret string, header http.Header, rawBody []byte, tolerance time.Duration) (*WebhookEvent, error) {
	return verifyWebhookAt(secret, header, rawBody, tolerance, time.Now())
}

func verifyWebhookAt(secret string, header http.Header, rawBody []byte, tolerance time.Duration, now time.Time) (*WebhookEvent, error) {
	if secret == "" {
		return nil, fmt.Errorf("%w: no signing secret configured", ErrWebhookRejected)
	}
	timestamp := strings.TrimSpace(header.Get(WebhookHeaderTimestamp))
	signatures := append(signatureValues(header.Values(WebhookHeaderSignature)),
		signatureValues(header.Values(WebhookHeaderPreviousSignature))...)
	if timestamp == "" || len(signatures) == 0 {
		return nil, fmt.Errorf("%w: missing %s or %s header", ErrWebhookRejected, WebhookHeaderTimestamp, WebhookHeaderSignature)
	}
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%w: timestamp %q is not unix seconds", ErrWebhookRejected, timestamp)
	}

	expected := WebhookSignature(secret, timestamp, rawBody)
	matched := false
	for _, candidate := range signatures {
		// hmac.Equal is constant-time: an ordinary comparison returns at the first differing byte,
		// and that timing difference is enough to recover a signature byte by byte. Keep looping
		// after a match so the time taken does not depend on which header matched.
		if hmac.Equal([]byte(candidate), []byte(expected)) {
			matched = true
		}
	}
	if !matched {
		return nil, ErrWebhookSignature
	}

	// Freshness comes after the signature on purpose. A forger writes their own timestamp; checked
	// first, an old one would be reported as stale, and the natural reaction to a screen of stale
	// deliveries is to widen the tolerance - the one knob that would let a replay through.
	if tolerance <= 0 {
		tolerance = WebhookTolerance
	}
	if skew := now.Sub(time.Unix(seconds, 0)); skew > tolerance || skew < -tolerance {
		return nil, fmt.Errorf("%w: %s off", ErrWebhookStale, skew.Round(time.Second))
	}

	event := &WebhookEvent{}
	if err := json.Unmarshal(rawBody, event); err != nil {
		return nil, fmt.Errorf("%w: body is not a webhook event: %v", ErrWebhookRejected, err)
	}
	event.DeliveryID = header.Get(WebhookHeaderDelivery)
	return event, nil
}

// WebhookSignature computes the X-SparkRay-Signature value for a delivery:
// "v1=" + hex(HMAC-SHA256(secret, timestamp + "." + rawBody)). It is what
// VerifyWebhook compares against, exposed for testing your own receiver.
func WebhookSignature(secret, timestamp string, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

// signatureValues collects the v1= entries of a signature header. A value may
// list several, separated by commas or spaces; entries of another scheme are
// ignored.
func signatureValues(values []string) []string {
	var out []string
	for _, value := range values {
		for _, entry := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' }) {
			if strings.HasPrefix(entry, "v1=") {
				out = append(out, strings.ToLower(entry))
			}
		}
	}
	return out
}
