package ultralimit

import (
	"errors"
	"fmt"
	"log"
	"log/slog"
	"time"
)

var (
	ErrLimitExhausted   = errors.New("requests limit exhausted")
	ErrRaceCondition    = errors.New("race condition detected")
	ErrMaxInt64Excedeed = errors.New("counter exceeds max int64")
)

type Logger interface {
	Log(msg string, v ...any)
}

type slogAdapter struct {
	l *slog.Logger
}

func NewSlogLogger(l *slog.Logger) *slogAdapter {
	if l == nil {
		l = slog.Default()
	}
	return &slogAdapter{l: l}
}

func (a *slogAdapter) Log(msg string, v ...any) {
	a.l.Info(msg, v...)
}

type StdLogger struct{}

func NewStdLogger() *StdLogger {
	return &StdLogger{}
}

func (l *StdLogger) Log(msg string, v ...any) {
	log.Println(msg, fmt.Sprint(v...))
}

type Clock interface {
	Now() time.Time
}

type SystemClock struct{}

func NewSystemClock() *SystemClock {
	return &SystemClock{}
}

func (c *SystemClock) Now() time.Time {
	return time.Now()
}

func (c *SystemClock) Sleep(d time.Duration) {
	time.Sleep(d)
}
