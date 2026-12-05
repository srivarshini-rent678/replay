package workflow

import (
	"fmt"
	"time"
)

// Waiting is the error that stops a run until its timer is due. The worker
// then releases the run, and the run is replayed when the time comes.
type Waiting struct {
	StepID string
	Until  time.Time
}

func (w *Waiting) Error() string {
	return fmt.Sprintf("step %s sleeps until %s", w.StepID, w.Until.Format(time.RFC3339))
}

// Sleep pauses the run for d. The first time it runs, it saves when the sleep
// ends. Until then the run holds no worker. Once that time has passed, Sleep
// returns at once, also on replay.
//
// While the run sleeps, Sleep returns a *Waiting error. Return it from the
// workflow, as you would any step's error.
func Sleep(ctx *Context, d time.Duration) error {
	id, _, replayed, err := ctx.begin("sleep")
	if err != nil || replayed {
		return err
	}
	due, fired, err := ctx.journal.Sleep(ctx.Context, id, d)
	if err != nil {
		ctx.err = fmt.Errorf("start timer %s: %w", id, err)
		return ctx.err
	}
	if !fired {
		ctx.err = &Waiting{StepID: id, Until: due}
		return ctx.err
	}
	return nil
}
