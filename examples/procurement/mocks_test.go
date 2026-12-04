package procurement

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMockERPDropsDuplicates(t *testing.T) {
	mocks := Mocks()
	request := func(method, path, key string) (int, string) {
		r := httptest.NewRequest(method, path, strings.NewReader(`{"vendor":"Acme","price_cents":100}`))
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		mocks.ServeHTTP(w, r)
		return w.Code, strings.TrimSpace(w.Body.String())
	}

	if code, _ := request("POST", "/orders", ""); code != http.StatusBadRequest {
		t.Errorf("order without a key: got status %d, want %d", code, http.StatusBadRequest)
	}
	_, first := request("POST", "/orders", "a")
	_, again := request("POST", "/orders", "a")
	if first != `{"id":1,"vendor":"Acme","price_cents":100}` || again != first {
		t.Errorf("same key: got %s, then %s; want the same order", first, again)
	}
	request("POST", "/orders", "b")
	if _, count := request("GET", "/orders/count", ""); count != `{"count":2}` {
		t.Errorf("got %s after two keys, want a count of 2", count)
	}
}
