package queue

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	for attempts, limit := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 7: time.Minute, 100: time.Minute,
	} {
		var longest time.Duration
		for range 1000 {
			longest = max(longest, backoff(time.Second, attempts))
		}
		if longest > limit || longest < limit/2 {
			t.Errorf("after %d attempts the longest delay was %v, want close to %v", attempts, longest, limit)
		}
	}
}
