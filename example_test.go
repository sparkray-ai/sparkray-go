package sparkray_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"time"

	sparkray "github.com/sparkray-ai/sparkray-go"
)

// fakeAPI stands in for the service so the examples run offline.
func fakeAPI() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/models":
			_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"example/image-model/text-to-image","object":"model","created":0,"owned_by":"example","modality":"image"}]}`))
		case "/api/v1/jobs/quote":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success","data":{"model":"example/image-model/text-to-image",
				"amountUsd":"0.040000000","amount":"0.040000000","currency":"USD","unit":"per_image","quantity":"1","priceType":"estimate"}}`))
		default:
			w.WriteHeader(http.StatusTeapot)
		}
	}))
}

func ExampleClient_ListModelIDs() {
	server := fakeAPI()
	defer server.Close()
	client, err := sparkray.New(sparkray.Options{APIKey: "sk-sr-test_0000", BaseURL: server.URL})
	if err != nil {
		fmt.Println(err)
		return
	}
	models, err := client.ListModelIDs(context.Background())
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, model := range models.Data {
		fmt.Println(model.ID, model.Modality)
	}
	// Output: example/image-model/text-to-image image
}

func ExampleClient_Quote() {
	server := fakeAPI()
	defer server.Close()
	client, _ := sparkray.New(sparkray.Options{APIKey: "sk-sr-test_0000", BaseURL: server.URL})

	quote, err := client.Quote(context.Background(), sparkray.CreateTaskInput{
		Model: "example/image-model/text-to-image",
		Input: map[string]any{"prompt": "a lighthouse at dawn"},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	expectedCost, err := sparkray.CheckQuote(quote, "0.10")
	fmt.Println(quote.AmountUSD, quote.Currency, quote.PriceType)
	fmt.Println("send as expectedCost:", expectedCost, err)
	// Output:
	// 0.040000000 USD estimate
	// send as expectedCost: 0.040000000 <nil>
}

func ExampleCheckQuote() {
	quote := &sparkray.Quote{Model: "m", AmountUSD: "0.05", MaxAmountUSD: "0.30"}

	_, err := sparkray.CheckQuote(quote, "0.25")
	var over *sparkray.BudgetExceededError
	if errors.As(err, &over) {
		fmt.Println("refused, worst case", over.WorstCaseUSD)
	}

	_, err = sparkray.CheckQuote(&sparkray.Quote{Model: "m", AmountUSD: "0"}, "")
	fmt.Println(errors.Is(err, sparkray.ErrQuoteUnusable))
	// Output:
	// refused, worst case 0.30
	// true
}

func ExampleParseWebhook() {
	const secret = "whsec_test_0000"
	body := []byte(`{"event":"task.succeeded","taskId":"sr_1","model":"m","state":"succeeded","settled":true,"cost":"0.04","createdAt":"2026-12-12T10:00:00Z"}`)
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)

	header := http.Header{}
	header.Set(sparkray.WebhookHeaderTimestamp, timestamp)
	header.Set(sparkray.WebhookHeaderSignature, sparkray.WebhookSignature(secret, timestamp, body))
	header.Set(sparkray.WebhookHeaderDelivery, "whd_1")

	event, err := sparkray.ParseWebhook(secret, header, body, 0)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(event.DeliveryID, event.Event, event.TaskID, event.Cost)

	_, err = sparkray.ParseWebhook("wrong-secret", header, body, 0)
	fmt.Println(errors.Is(err, sparkray.ErrWebhookSignature))
	// Output:
	// whd_1 task.succeeded sr_1 0.04
	// true
}
