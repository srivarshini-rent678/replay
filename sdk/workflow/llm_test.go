package workflow

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOllama(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if want := `{"model":"m","prompt":"hi","stream":false}`; r.URL.Path != "/api/generate" || string(body) != want {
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
