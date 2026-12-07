package timeout

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/alibaba/higress/plugins/wasm-go/extensions/ai-stream-guard/detector"
)

var t0 = time.Unix(1_000_000, 0)

func newState(t *testing.T, kind Kind, timeout time.Duration) detector.TimedState {
	t.Helper()
	d, err := New("d", detector.ActionCut, kind, timeout)
	require.NoError(t, err)
	st, ok := d.NewStream().(detector.TimedState)
	require.True(t, ok, "timeout states must be TimedState")
	return st
}

func attr(v *detector.Verdict, key string) any {
	for _, a := range v.Attrs {
		if a.Key == key {
			return a.Value
		}
	}
	return nil
}

func TestFirstTokenFiresAfterTimeoutWithoutData(t *testing.T) {
	st := newState(t, FirstToken, 3*time.Second)
	st.Start(t0)
	require.Nil(t, st.OnTick(t0.Add(2999*time.Millisecond)))
	v := st.OnTick(t0.Add(3 * time.Second))
	require.NotNil(t, v)
	require.Equal(t, "d", v.Detector)
	require.Equal(t, -1, v.Choice, "a timeout is about the stream, not a choice")
	require.EqualValues(t, 3000, attr(v, "gap_ms"))
	require.EqualValues(t, 3000, attr(v, "timeout_ms"))
	require.EqualValues(t, 0, attr(v, "data_events"))
	require.Nil(t, st.OnTick(t0.Add(10*time.Second)), "fires once")
}

func TestFirstTokenDisarmedByFirstData(t *testing.T) {
	st := newState(t, FirstToken, 3*time.Second)
	st.Start(t0)
	st.OnData(t0.Add(2 * time.Second))
	require.Nil(t, st.OnTick(t0.Add(time.Hour)), "after the first data event the stall detector's job")
}

func TestStallWaitsForFirstData(t *testing.T) {
	st := newState(t, Stall, 2*time.Second)
	st.Start(t0)
	require.Nil(t, st.OnTick(t0.Add(time.Hour)), "the gap before the first data event is first_token_timeout's")
}

func TestStallMeasuresFromLastData(t *testing.T) {
	st := newState(t, Stall, 2*time.Second)
	st.Start(t0)
	st.OnData(t0.Add(1 * time.Second))
	st.OnData(t0.Add(2500 * time.Millisecond))
	require.Nil(t, st.OnTick(t0.Add(4499*time.Millisecond)))
	v := st.OnTick(t0.Add(4500 * time.Millisecond))
	require.NotNil(t, v)
	require.EqualValues(t, 2000, attr(v, "gap_ms"))
	require.EqualValues(t, 2, attr(v, "data_events"))
	require.Nil(t, st.OnTick(t0.Add(time.Hour)), "fires once")
}

func TestNotStartedNeverFires(t *testing.T) {
	for _, k := range []Kind{FirstToken, Stall} {
		st := newState(t, k, time.Second)
		st.OnData(t0)
		require.Nil(t, st.OnTick(t0.Add(time.Hour)))
	}
}

func TestOnEventIgnoresText(t *testing.T) {
	st := newState(t, Stall, time.Second)
	st.Start(t0)
	require.Nil(t, st.OnEvent(&detector.Event{Text: "x"}))
	// Text events alone are not progress: progress comes through OnData.
	require.Nil(t, st.OnTick(t0.Add(time.Hour)))
}

func TestValidate(t *testing.T) {
	require.NoError(t, Validate(time.Second))
	require.NoError(t, Validate(time.Hour))
	require.Error(t, Validate(999*time.Millisecond))
	require.Error(t, Validate(time.Hour+time.Millisecond))
	_, err := New("d", detector.ActionCut, Kind(9), time.Second)
	require.Error(t, err)
}
