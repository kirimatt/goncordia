package goncordia

import (
	"testing"
	"time"

	"github.com/kirimatt/goncordia/v2/clock"
	"github.com/kirimatt/goncordia/v2/core"
	"github.com/kirimatt/goncordia/v2/driver/memory"
)

type calendarJob struct{}

func (calendarJob) Kind() string { return "calendar" }

func TestCronDoesNotRepeatWithoutANextOccurrence(t *testing.T) {
	manual := clock.NewManual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	d := memory.New(memory.WithClock(manual))
	schedule, err := core.Cron("0 9 31 2 *", time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	cs := NewCronScheduler(d, []PeriodicJob{{Schedule: schedule, Args: calendarJob{}}}, CronConfig{Clock: manual})
	for range 3 {
		manual.Advance(time.Second)
		cs.tick(t.Context())
		if got := len(d.AllJobs()); got != 1 {
			t.Fatalf("got %d jobs, want only the initial run", got)
		}
	}
}
