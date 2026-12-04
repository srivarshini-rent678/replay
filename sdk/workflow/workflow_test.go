package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type memJournal map[string]json.RawMessage

func (j memJournal) SaveStep(_ context.Context, id string, result json.RawMessage) error {
	j[id] = result
	return nil
}

func (memJournal) StepReplayed(context.Context, string) error { return nil }
func (memJournal) LLMCalled(context.Context, string) error    { return nil }

func value(v int) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return v, nil }
}

func TestStepReturnsSavedResult(t *testing.T) {
	saved := memJournal{}
	first := NewContext(context.Background(), "run", saved, nil, LLMConfig{})
	// The same name twice: the call number keeps the results apart.
	for _, want := range []int{1, 2} {
		if got, err := Step(first, "n", value(want)); got != want || err != nil {
			t.Fatalf("first execution: got %d, %v; want %d", got, err, want)
		}
	}

	replay := NewContext(context.Background(), "run", saved, saved, LLMConfig{})
	for _, want := range []int{1, 2} {
		if got, err := Step(replay, "n", value(99)); got != want || err != nil {
			t.Fatalf("replay: got %d, %v; want %d", got, err, want)
		}
	}
}

func TestStepRejectsChangedOrder(t *testing.T) {
	history := map[string]json.RawMessage{"a#1": json.RawMessage("1")}
	ctx := NewContext(context.Background(), "run", memJournal{}, history, LLMConfig{})
	_, err := Step(ctx, "b", value(2))
	var stepErr *StepError
	if err == nil || errors.As(err, &stepErr) {
		t.Fatalf("got %v, want a determinism error", err)
	}
}

// Every attempt at a step must send the same key.
func TestIdempotencyKey(t *testing.T) {
	for range 2 {
		ctx := NewContext(context.Background(), "run", memJournal{}, nil, LLMConfig{})
		for _, want := range []string{"run:order#1", "run:order#2"} {
			got, err := Step(ctx, "order", func(ctx context.Context) (string, error) { return IdempotencyKey(ctx), nil })
			if got != want || err != nil {
				t.Errorf("got key %q, %v; want %q", got, err, want)
			}
		}
	}
}

func TestStepErrorStopsRun(t *testing.T) {
	ctx := NewContext(context.Background(), "run", memJournal{}, nil, LLMConfig{})
	boom := errors.New("boom")
	Step(ctx, "bad", func(context.Context) (int, error) { return 0, boom })
	if _, err := Step(ctx, "next", value(1)); !errors.Is(err, boom) {
		t.Fatalf("got %v, want the first step's error", err)
	}
}
