package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
)

type memJournal map[string]json.RawMessage

func (j memJournal) SaveStep(_ context.Context, id string, result json.RawMessage) error {
	j[id] = result
	return nil
}

func (memJournal) StepReplayed(context.Context, string) error { return nil }
func (memJournal) LLMCalled(context.Context, string) error    { return nil }

func (memJournal) StartStep(ctx context.Context, _ string, _ bool) (context.Context, func(error)) {
	return ctx, func(error) {}
}

// LLMReplied and TokensUsed count tokens under the key "tokens".
func (j memJournal) LLMReplied(_ context.Context, _ string, tokens int) (int, error) {
	used, _ := j.TokensUsed(context.Background())
	j["tokens"] = json.RawMessage(fmt.Sprint(used + tokens))
	return used + tokens, nil
}

func (j memJournal) TokensUsed(context.Context) (int, error) {
	var used int
	json.Unmarshal(j["tokens"], &used)
	return used, nil
}

// ReceiveSignal takes a payload saved under "signal:<name>".
func (j memJournal) ReceiveSignal(_ context.Context, id, name string) (json.RawMessage, bool, error) {
	payload, ok := j["signal:"+name]
	if ok {
		delete(j, "signal:"+name)
		j[id] = payload
	}
	return payload, ok, nil
}

// Sleep fires timers of zero length at once, and no others.
func (j memJournal) Sleep(_ context.Context, id string, d time.Duration) (time.Time, bool, error) {
	if d > 0 {
		return time.Now().Add(d), false, nil
	}
	j[id] = json.RawMessage("null")
	return time.Now(), true, nil
}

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

func TestSleep(t *testing.T) {
	saved := memJournal{}
	ctx := NewContext(context.Background(), "run", saved, nil, LLMConfig{})
	if err := Sleep(ctx, 0); err != nil {
		t.Fatalf("zero sleep: %v", err)
	}
	err := Sleep(ctx, time.Hour)
	var waiting *Waiting
	if !errors.As(err, &waiting) || waiting.StepID != "sleep#2" {
		t.Fatalf("got %v, want the run to wait for sleep#2", err)
	}
	if _, err := Step(ctx, "next", value(1)); err != waiting {
		t.Errorf("step after a sleep: got %v, want %v", err, waiting)
	}

	// Once the timer has fired, replay passes it without asking the journal.
	saved["sleep#2"] = json.RawMessage("null")
	replay := NewContext(context.Background(), "run", noSleep{saved}, saved, LLMConfig{})
	for range 2 {
		if err := Sleep(replay, time.Hour); err != nil {
			t.Fatalf("replay: %v", err)
		}
	}
}

type noSleep struct{ memJournal }

func (noSleep) Sleep(context.Context, string, time.Duration) (time.Time, bool, error) {
	panic("timer started again")
}

func TestWaitForSignal(t *testing.T) {
	saved := memJournal{}
	ctx := NewContext(context.Background(), "run", saved, nil, LLMConfig{})
	_, err := WaitForSignal[int](ctx, "go")
	var waiting *Waiting
	if !errors.As(err, &waiting) || waiting.StepID != "wait_for_go#1" || waiting.Signal != "go" {
		t.Fatalf("got %v, want the run to wait for signal go", err)
	}

	saved["signal:go"] = json.RawMessage("7")
	for _, history := range []map[string]json.RawMessage{nil, saved} { // then replay
		ctx := NewContext(context.Background(), "run", saved, history, LLMConfig{})
		if got, err := WaitForSignal[int](ctx, "go"); got != 7 || err != nil {
			t.Errorf("got %d, %v; want 7", got, err)
		}
	}
}
