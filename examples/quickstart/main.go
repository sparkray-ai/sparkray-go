// Command quickstart walks the SparkRay task flow: a free connectivity check, a
// free quote, and — only when you ask for it with -run and a -max-cost — one
// paid run.
//
//	export SPARKRAY_API_KEY=sk-sr-...
//	go run ./examples/quickstart -model <model-id> -prompt "a lighthouse at dawn"
//	go run ./examples/quickstart -model <model-id> -prompt "a lighthouse at dawn" -max-cost 0.10 -run
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	sparkray "github.com/sparkray-ai/sparkray-go"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		var apiErr *sparkray.APIError
		if errors.As(err, &apiErr) && apiErr.RequestID != "" {
			fmt.Fprintln(os.Stderr, "request id:", apiErr.RequestID)
		}
		os.Exit(1)
	}
}

func run() error {
	model := flag.String("model", "", "model ID to quote (see the list printed without it)")
	prompt := flag.String("prompt", "a lighthouse at dawn", "prompt sent as input.prompt")
	maxCost := flag.String("max-cost", "", "ceiling in USD for the paid run, for example 0.10")
	paid := flag.Bool("run", false, "create the task (paid); requires -max-cost")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	client, err := sparkray.New(sparkray.Options{}) // reads SPARKRAY_API_KEY
	if err != nil {
		return err
	}

	// 1. Free, read-only: which models can this key call?
	models, err := client.ListModelIDs(ctx)
	if err != nil {
		return fmt.Errorf("connectivity check: %w", err)
	}
	fmt.Printf("connected: this key can call %d models\n", len(models.Data))
	if *model == "" {
		for _, m := range models.Data {
			fmt.Printf("  %s (%s)\n", m.ID, m.Modality)
		}
		fmt.Println("pass -model <id> to quote one of them")
		return nil
	}

	// 2. Free, read-only: what would this exact request reserve?
	request := sparkray.CreateTaskInput{Model: *model, Input: map[string]any{"prompt": *prompt}}
	quote, err := client.Quote(ctx, request)
	if err != nil {
		return fmt.Errorf("quote: %w", err)
	}
	fmt.Printf("quote: %s %s per %s %s (an estimate; nothing was reserved)\n",
		quote.AmountUSD, quote.Currency, quote.Quantity, quote.Unit)
	if _, err := sparkray.CheckQuote(quote, *maxCost); err != nil {
		return err
	}

	if !*paid {
		fmt.Println("not running: pass -run together with -max-cost to create the task (paid)")
		return nil
	}
	if *maxCost == "" {
		return errors.New("-run needs -max-cost, the most you are willing to spend")
	}

	// 3. Paid: quote again, check, create with expectedCost, wait.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	task, err := client.Run(ctx, request, sparkray.RunOptions{MaxCostUSD: *maxCost})
	var timeout *sparkray.WaitTimeoutError
	if errors.As(err, &timeout) {
		return fmt.Errorf("task %s is still running; poll it later instead of running again: %w", timeout.TaskID, err)
	}
	if err != nil {
		return err
	}
	fmt.Printf("task %s %s; charged %s USD\n", task.TaskID, task.State, task.Cost)
	if task.Output != nil {
		fmt.Printf("%d output link(s); they are short-lived, download them now\n", len(task.Output.URLs()))
	}
	return nil
}
