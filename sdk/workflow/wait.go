package workflow

import (
	"encoding/json"
	"fmt"
	"time"
)

// Waiting is the error that stops a run until its timer is due or a signal
// arrives. The worker then releases the run, and the run is replayed when the
// time comes or the signal arrives.
type Waiting struct {
	StepID string
	Until  time.Time // when the timer is due
	Signal string    // the signal's name, if the run waits for one
}

func (w *Waiting) Error() string {
	if w.Signal != "" {
		return fmt.Sprintf("step %s waits for signal %s", w.StepID, w.Signal)
	}
	return fmt.Sprintf("step %s sleeps until %s", w.StepID, w.Until.Format(time.RFC3339))
}

// Sleep pauses the run for d. The first time it runs, it saves when the sleep
// ends. Until then the run holds no worker. Once that time has passed, Sleep
// returns at once, also on replay.
//
// While the run sleeps, Sleep returns a *Waiting error. Return it from the
// workflow, as you would any step's error.
func Sleep(ctx *Context, d time.Duration) error {
	s, err := ctx.begin("sleep")
	if err != nil || s.replayed {
		return err
	}
	defer func() { s.end(ctx.err) }()
	due, fired, err := ctx.journal.Sleep(s.ctx, s.id, d)
	if err != nil {
		ctx.err = fmt.Errorf("start timer %s: %w", s.id, err)
		return ctx.err
	}
	if !fired {
		ctx.err = &Waiting{StepID: s.id, Until: due}
		return ctx.err
	}
	return nil
}

// WaitForSignal waits for a signal with the given name, such as an approval,
// and returns its payload decoded into T. The step is named wait_for_<name>.
// Until the signal arrives, the run holds no worker, and WaitForSignal returns
// a *Waiting error: return it from the workflow, as you would any step's error.
//
// Signals sent before the run gets here are kept. Each one is received once,
// oldest first, and saved in the run's history, so replay returns it again.
func WaitForSignal[T any](ctx *Context, name string) (T, error) {
	var payload T
	s, err := ctx.begin("wait_for_" + name)
	if err != nil {
		return payload, err
	}
	saved := s.saved
	if !s.replayed {
		var ok bool
		saved, ok, err = ctx.journal.ReceiveSignal(s.ctx, s.id, name)
		if err != nil {
			ctx.err = fmt.Errorf("receive signal %s: %w", name, err)
		} else if !ok {
			ctx.err = &Waiting{StepID: s.id, Signal: name}
		}
		s.end(ctx.err)
		if ctx.err != nil {
			return payload, ctx.err
		}
	}
	// The signal is saved even if it does not decode, so this error does not
	// stop the run: the workflow decides what to do.
	if err := json.Unmarshal(saved, &payload); err != nil {
		return payload, fmt.Errorf("decode signal %s: %w", name, err)
	}
	return payload, nil
}
