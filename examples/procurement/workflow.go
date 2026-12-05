// Package procurement is an example workflow that buys laptops: it gets quotes,
// lets a language model pick a vendor, and creates a purchase order.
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

		reply, err := workflow.LLM(ctx, "llm_pick_vendor", prompt(quotes))
		if err != nil {
			return nil, err
		}
		quote, err := picked(quotes, reply)
		if err != nil {
			return nil, err
		}

		// TODO(milestone 4): wait for a manager's approval.

		return workflow.Step(ctx, "create_po", func(ctx context.Context) (Order, error) {
			return call[Order](ctx, "POST", url+"/orders", quote)
		})
	}
}

const quotesPrefix = "Quotes: "

func prompt(quotes []Quote) string {
	list, _ := json.Marshal(quotes) // cannot fail
	return "Pick the vendor with the best offer for 10 laptops. Prices are in cents.\n" +
		"Reply with the vendor's name and nothing else.\n" +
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
	return workflow.LLMReply{
		Text:   best.Vendor,
		Tokens: len(strings.Fields(prompt)) + 1,
	}, nil
}

// picked returns the quote of the vendor that the reply names.
func picked(quotes []Quote, reply string) (Quote, error) {
	var found []Quote
	for _, q := range quotes {
		if strings.Contains(strings.ToLower(reply), strings.ToLower(q.Vendor)) {
			found = append(found, q)
		}
	}
	if len(found) != 1 {
		return Quote{}, fmt.Errorf("the LLM's reply must name one vendor, got %q", reply)
	}
	return found[0], nil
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
