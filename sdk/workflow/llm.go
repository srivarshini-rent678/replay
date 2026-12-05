package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// LLMConfig is set by the worker.
type LLMConfig struct {
	Backend     LLMBackend
	TokenBudget int // per run
}

// LLMBackend sends a prompt to a language model.
type LLMBackend func(ctx context.Context, prompt string) (LLMReply, error)

type LLMReply struct {
	Text   string `json:"text"`
	Tokens int    `json:"tokens"` // in the prompt and the reply
}

// ErrTokenBudget fails a step, and with it the run, without a retry.
var ErrTokenBudget = errors.New("token budget exceeded")

// LLM is a Step that asks a language model. If check is not nil, it validates
// the reply: an error from it fails the step, which is retried with a new call.
//
// A run that needs more tokens than its budget fails. The budget counts every
// reply the run has had, including those that check rejected, from the
// run's history.
func LLM(ctx *Context, name, prompt string, check func(reply string) error) (string, error) {
	reply, err := Step(ctx, name, func(stepCtx context.Context) (LLMReply, error) {
		budget := ctx.llm.TokenBudget
		used, err := ctx.journal.TokensUsed(stepCtx)
		if err != nil {
			return LLMReply{}, fmt.Errorf("read tokens used: %w", err)
		}
		if used >= budget {
			return LLMReply{}, fmt.Errorf("%w: all %d tokens used", ErrTokenBudget, budget)
		}
		if err := ctx.journal.LLMCalled(stepCtx, ctx.stepID); err != nil {
			return LLMReply{}, fmt.Errorf("record LLM call: %w", err)
		}
		reply, err := ctx.llm.Backend(stepCtx, prompt)
		if err != nil {
			return LLMReply{}, err
		}
		if used, err = ctx.journal.LLMReplied(stepCtx, ctx.stepID, reply.Tokens); err != nil {
			return LLMReply{}, fmt.Errorf("record LLM reply: %w", err)
		}
		if used > budget {
			return LLMReply{}, fmt.Errorf("%w: %d used, budget is %d", ErrTokenBudget, used, budget)
		}
		if check != nil {
			if err := check(reply.Text); err != nil {
				return LLMReply{}, err
			}
		}
		return reply, nil
	})
	return reply.Text, err
}

// Ollama asks a model served by Ollama at the given URL, and makes it reply
// with a JSON value.
func Ollama(url, model string) LLMBackend {
	client := http.Client{Timeout: 5 * time.Minute} // the first call loads the model
	return func(ctx context.Context, prompt string) (LLMReply, error) {
		body, err := json.Marshal(map[string]any{"model": model, "prompt": prompt, "format": "json", "stream": false})
		if err != nil {
			return LLMReply{}, err
		}
		req, err := http.NewRequestWithContext(ctx, "POST", url+"/api/generate", bytes.NewReader(body))
		if err != nil {
			return LLMReply{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return LLMReply{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1000))
			return LLMReply{}, fmt.Errorf("ollama: %s: %s", resp.Status, msg)
		}
		var out struct {
			Response        string `json:"response"`
			PromptEvalCount int    `json:"prompt_eval_count"`
			EvalCount       int    `json:"eval_count"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return LLMReply{}, fmt.Errorf("ollama: %w", err)
		}
		return LLMReply{Text: out.Response, Tokens: out.PromptEvalCount + out.EvalCount}, nil
	}
}
