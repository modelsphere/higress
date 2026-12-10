// Package timeout holds the timed detectors: first_token_timeout fires when
// no SSE data event has arrived some time after the stream's clock started
// (the framework decides when: see TimedState.Start), and stall_timeout fires
// when the gap since the last data event grows too long.
//
// Progress is any complete SSE event that has a data field, text or not
// (role-only, tool calls, usage, [DONE]). Comments such as ": keep-alive"
// are not progress, so an engine sending keep-alives while stuck still trips
// stall_timeout.
package timeout

import (
	"fmt"
	"time"

	"github.com/alibaba/higress/plugins/wasm-go/extensions/ai-stream-guard/detector"
)

// Kind tells the two detectors apart.
type Kind uint8

const (
	// FirstToken measures from Start to the first data event.
	FirstToken Kind = iota + 1
	// Stall measures the gap between data events, once the first has arrived.
	Stall
)

const (
	MinTimeout = time.Second
	MaxTimeout = time.Hour

	DefaultFirstTokenTimeout = 300 * time.Second
	DefaultStallTimeout      = 600 * time.Second
)

// Validate checks a timeout against the accepted range.
func Validate(timeout time.Duration) error {
	if timeout < MinTimeout || timeout > MaxTimeout {
		return fmt.Errorf("timeout_ms must be in %d..%d, got %d",
			MinTimeout.Milliseconds(), MaxTimeout.Milliseconds(), timeout.Milliseconds())
	}
	return nil
}

// Detector is one timed detector. It is immutable and shared by streams.
type Detector struct {
	name    string
	action  detector.Action
	kind    Kind
	timeout time.Duration
}

func New(name string, action detector.Action, kind Kind, timeout time.Duration) (*Detector, error) {
	if kind != FirstToken && kind != Stall {
		return nil, fmt.Errorf("unknown timeout kind %d", kind)
	}
	if err := Validate(timeout); err != nil {
		return nil, err
	}
	return &Detector{name: name, action: action, kind: kind, timeout: timeout}, nil
}

func (d *Detector) Name() string            { return d.name }
func (d *Detector) Action() detector.Action { return d.action }
func (d *Detector) Kind() Kind              { return d.kind }
func (d *Detector) Timeout() time.Duration  { return d.timeout }

func (d *Detector) NewStream() detector.StreamState { return &state{d: d} }

type state struct {
	d          *Detector
	started    bool
	last       time.Time // Start, then the last data event
	dataEvents int
	fired      bool
}

// OnEvent: timed detectors do not look at text.
func (s *state) OnEvent(*detector.Event) *detector.Verdict { return nil }

func (s *state) Start(now time.Time) {
	s.started, s.last = true, now
}

func (s *state) OnData(now time.Time) {
	s.dataEvents++
	s.last = now
}

func (s *state) OnTick(now time.Time) *detector.Verdict {
	if !s.started || s.fired {
		return nil
	}
	switch s.d.kind {
	case FirstToken:
		if s.dataEvents > 0 {
			return nil
		}
	case Stall:
		if s.dataEvents == 0 {
			return nil
		}
	}
	gap := now.Sub(s.last)
	if gap < s.d.timeout {
		return nil
	}
	s.fired = true
	reason := fmt.Sprintf("no data event for %dms", gap.Milliseconds())
	if s.d.kind == FirstToken {
		reason = fmt.Sprintf("no first data event for %dms", gap.Milliseconds())
	}
	return &detector.Verdict{
		Detector: s.d.name,
		Action:   s.d.action,
		Choice:   -1,
		Reason:   reason,
		Attrs: []detector.Attr{
			{Key: "gap_ms", Value: gap.Milliseconds()},
			{Key: "timeout_ms", Value: s.d.timeout.Milliseconds()},
			{Key: "data_events", Value: s.dataEvents},
		},
	}
}
