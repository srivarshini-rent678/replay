package procurement

import (
	"context"
	"testing"
)

func TestMockLLMPicksLowestPrice(t *testing.T) {
	quotes := []Quote{{"Acme", 920_000}, {"Initech", 990_000}, {"Globex", 875_000}}
	for range quotes {
		quotes = append(quotes[1:], quotes[0]) // every rotation
		reply, err := MockLLM(context.Background(), prompt(quotes))
		if err != nil {
			t.Fatal(err)
		}
		if q, err := picked(quotes, reply.Text); err != nil || q.Vendor != "Globex" {
			t.Errorf("quotes %v: got %q, %v; want Globex", quotes, reply.Text, err)
		}
	}
}

func TestPickedRejectsInvalidReplies(t *testing.T) {
	quotes := []Quote{{"Acme", 1}, {"Globex", 2}}
	for _, reply := range []string{`Acme`, `{"vendor": "Nobody"}`, `{}`, `{"vendor": "Acme or Globex"}`, `["Acme"]`} {
		if q, err := picked(quotes, reply); err == nil {
			t.Errorf("reply %s: got %v, want an error", reply, q)
		}
	}
	if q, err := picked(quotes, `{"vendor": " globex "}`); err != nil || q.Vendor != "Globex" {
		t.Errorf("got %v, %v; want Globex", q, err)
	}
}
