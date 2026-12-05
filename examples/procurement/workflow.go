// Package procurement is an example workflow that buys laptops: it gets quotes,
// lets a language model pick a vendor, waits for a manager's approval, and
// creates a purchase order.
package procurement

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/srivarshini-rent678/replay/sdk/workflow"
)

// New returns the workflow. url is where the quotes service and the ERP are.
func New(url string) workflow.Func {
	return func(ctx *workflow.Context, _ json.RawMessage) (any, error) {
		quotes, err := workflow.Step(ctx, "get_quotes", func(ctx context.Context) ([]Quote, error) {
			return call[[]Quote](ctx, "GET", url+"/quotes", nil)
		})
		if err != nil {
			return nil, err
		}

		// An invalid reply fails the step, so it is never saved, and the step
		// is retried.
		reply, err := workflow.LLM(ctx, "llm_pick_vendor", prompt(quotes), func(reply string) error {
			_, err := picked(quotes, reply)
			return err
		})
		if err != nil {
			return nil, err
		}
		quote, _ := picked(quotes, reply)

		// The run waits here, without a worker, until the "approval" signal.
		// Its payload is not used.
		if _, err := workflow.WaitForSignal[json.RawMessage](ctx, "approval"); err != nil {
			return nil, err
		}

		return workflow.Step(ctx, "create_po", func(ctx context.Context) (Order, error) {
			return call[Order](ctx, "POST", url+"/orders", quote)
		})
	}
}

const quotesPrefix = "Quotes: "

func prompt(quotes []Quote) string {
	list, _ := json.Marshal(quotes) // cannot fail
	return "Pick the vendor with the best offer for 10 laptops. Prices are in cents.\n" +
		"Reply with JSON of the form {\"vendor\": \"<name>\"}, using a vendor name from the quotes.\n" +
		quotesPrefix + string(list)
}

// MockLLM stands in for a language model in tests and demos. It picks the
// lowest-priced quote in the prompt, whatever their order, and counts words as
// tokens.
func MockLLM(_ context.Context, prompt string) (workflow.LLMReply, error) {
	var quotes []Quote
	for _, line := range strings.Split(prompt, "\n") {
		if list, ok := strings.CutPrefix(line, quotesPrefix); ok {
			if err := json.Unmarshal([]byte(list), &quotes); err != nil {
				return workflow.LLMReply{}, fmt.Errorf("mock LLM: %w", err)
			}
		}
	}
	if len(quotes) == 0 {
		return workflow.LLMReply{}, errors.New("mock LLM: no quotes in the prompt")
	}
	best := slices.MinFunc(quotes, func(a, b Quote) int {
		return cmp.Or(cmp.Compare(a.PriceCents, b.PriceCents), strings.Compare(a.Vendor, b.Vendor))
	})
	reply, _ := json.Marshal(map[string]string{"vendor": best.Vendor}) // cannot fail
	return workflow.LLMReply{
		Text:   string(reply),
		Tokens: len(strings.Fields(prompt)) + len(strings.Fields(string(reply))),
	}, nil
}

// picked returns the quote of the vendor that the reply names. The reply must
// be {"vendor": "<name>"}.
func picked(quotes []Quote, reply string) (Quote, error) {
	var choice struct{ Vendor string }
	if err := json.Unmarshal([]byte(reply), &choice); err != nil {
		return Quote{}, fmt.Errorf("the LLM's reply is not a JSON object: %q", reply)
	}
	for _, q := range quotes {
		if strings.EqualFold(strings.TrimSpace(choice.Vendor), q.Vendor) {
			return q, nil
		}
	}
	return Quote{}, fmt.Errorf("the LLM's reply names no vendor from the quotes: %q", reply)
}

var client = http.Client{Timeout: 10 * time.Second}

// call sends a JSON request with the step's idempotency key and decodes the
// response.
func call[T any](ctx context.Context, method, url string, in any) (out T, err error) {
	body, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", workflow.IdempotencyKey(ctx))
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))
		return out, fmt.Errorf("%s %s: %s: %s", method, url, resp.Status, msg)
	}
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}
