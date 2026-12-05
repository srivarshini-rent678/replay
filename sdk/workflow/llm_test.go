package workflow

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOllama(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if want := `{"format":"json","model":"m","prompt":"hi","stream":false}`; r.URL.Path != "/api/generate" || string(body) != want {
			t.Errorf("got %s %s, want /api/generate %s", r.URL.Path, body, want)
		}
		io.WriteString(w, `{"response":"hello","prompt_eval_count":3,"eval_count":4}`)
	}))
	defer srv.Close()
	got, err := Ollama(srv.URL, "m")(context.Background(), "hi")
	if want := (LLMReply{"hello", 7}); got != want || err != nil {
		t.Errorf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestLLMCheckRejectsReply(t *testing.T) {
	saved := memJournal{}
	llm := LLMConfig{TokenBudget: 100, Backend: func(context.Context, string) (LLMReply, error) {
		return LLMReply{"nonsense", 1}, nil
	}}
	ctx := NewContext(context.Background(), "run", saved, nil, llm)
	invalid := errors.New("invalid")
	_, err := LLM(ctx, "ask", "hi", func(string) error { return invalid })
	var stepErr *StepError
	if !errors.As(err, &stepErr) || !errors.Is(err, invalid) || errors.Is(err, ErrTokenBudget) {
		t.Errorf("got %v, want a step error that can be retried", err)
	}
	if _, ok := saved["ask#1"]; ok {
		t.Errorf("rejected reply was saved: %s", saved["ask#1"])
	}
}
