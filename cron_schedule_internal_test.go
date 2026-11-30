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
	schedule := core.ScheduleFunc(func(time.Time) time.Time { return time.Time{} })
	var reported []error
	cs := NewCronScheduler(d, []PeriodicJob{{Schedule: schedule, Args: calendarJob{}}}, CronConfig{
		Clock:        manual,
		ErrorHandler: func(err error) { reported = append(reported, err) },
	})
	for range 3 {
		manual.Advance(time.Second)
		cs.tick(t.Context())
		if got := len(d.AllJobs()); got != 1 {
			t.Fatalf("got %d jobs, want only the initial run", got)
		}
	}
	if len(reported) != 1 {
		t.Fatalf("got %d reports %v, want the missing next occurrence reported once", len(reported), reported)
	}
}
