package main

// Timed detectors through the plugin: the watch table, the tick and the cut
// from outside any callback. These run in Go mode only (not test.RunTest):
// time comes from the framework's clock, which the tests drive.

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/test"
	"github.com/stretchr/testify/require"
)

const timeoutConfig = `{"detectors":[{"type":"repetition"},` +
	`{"type":"first_token_timeout","timeout_ms":3000},{"type":"stall_timeout","timeout_ms":2000}]}`

type fakeClock struct{ now time.Time }

func (c *fakeClock) advance(d time.Duration) { c.now = c.now.Add(d) }

// timedSetup gives the test a fresh watch table and a clock it drives.
func timedSetup(t *testing.T) *fakeClock {
	t.Helper()
	fc := &fakeClock{now: time.Unix(1_000_000, 0)}
	oldClock, oldInject := clock, injectEncoded
	clock = func() time.Time { return fc.now }
	watched = map[uint32]*watchEntry{}
	t.Cleanup(func() {
		clock, injectEncoded = oldClock, oldInject
		watched = map[uint32]*watchEntry{}
	})
	return fc
}

func startTimed(t *testing.T, config, path string, respHeaders [][2]string) test.TestHost {
	t.Helper()
	host, status := test.NewTestHost(json.RawMessage(config))
	require.Equal(t, types.OnPluginStartStatusOK, status)
	t.Cleanup(host.Reset)
	require.NoError(t, host.SetRouteName("r1"))
	require.NoError(t, host.SetClusterName("c1"))
	host.CallOnHttpRequestHeaders([][2]string{{":authority", "example.com"}, {":path", path}, {":method", "POST"}})
	host.CallOnHttpResponseHeaders(respHeaders)
	return host
}

const chatPath = "/v1/chat/completions"

var errInjectTest = errors.New("inject refused (test)")

func roleChunk() string {
	return `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1763520000,"model":"qwen3","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n"
}

func TestStallCutFromTick(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	in := content("a") + content("b")
	require.Equal(t, in, body(t, host, in, false))
	require.Len(t, watched, 1)

	fc.advance(1999 * time.Millisecond)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"], "not yet")

	fc.advance(time.Millisecond)
	watchTick()
	require.Equal(t, terminalContentFilter, string(host.GetResponseBody()),
		"terminal chunk with the envelope of the last upstream chunk, then [DONE]")
	log := aiLog(t, host)
	require.Equal(t, "stall_timeout", log["stream_guard_detector"])
	require.Equal(t, "cut", log["stream_guard_action"])
	require.EqualValues(t, 2000, log["stream_guard_gap_ms"])
	require.EqualValues(t, 2000, log["stream_guard_timeout_ms"])
	require.EqualValues(t, 2, log["stream_guard_data_events"])
	require.Equal(t, true, log["stream_guard_usage_missing"])
	require.NotContains(t, log, "stream_guard_choice", "a timeout is about the stream, not a choice")
	v, err := host.GetCounterMetric("route.r1.upstream.c1.model.qwen3.detector.stall_timeout.metric.stream_guard_cutoff")
	require.NoError(t, err)
	require.EqualValues(t, 1, v)
	require.Empty(t, watched, "a cut stream leaves the table")

	// Whatever the upstream still sends is dropped, and the tick does not cut twice.
	host.CallOnHttpStreamingResponseBody([]byte(content("late")), false)
	fc.advance(time.Hour)
	watchTick()
	require.Equal(t, terminalContentFilter, string(host.GetResponseBody()))
	v, _ = host.GetCounterMetric("route.r1.upstream.c1.model.qwen3.detector.stall_timeout.metric.stream_guard_cutoff")
	require.EqualValues(t, 1, v)
}

// Every data event is progress, text or not; SSE comments are not.
func TestProgressIsDataEventsOnly(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	body(t, host, roleChunk(), false) // first data event, no text
	fc.advance(1500 * time.Millisecond)
	keepAlive := ": keep-alive\n\n"
	require.Equal(t, keepAlive, body(t, host, keepAlive, false), "comments pass through")
	fc.advance(499 * time.Millisecond)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])
	fc.advance(time.Millisecond)
	watchTick()
	require.Equal(t, "stall_timeout", aiLog(t, host)["stream_guard_detector"],
		"keep-alive comments must not hide a stall")
}

func TestHealthySlowStreamNotCut(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	for i := 0; i < 10; i++ {
		body(t, host, content("t"), false)
		fc.advance(1900 * time.Millisecond)
		watchTick()
	}
	// A usage-only chunk is progress too.
	body(t, host, `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","model":"qwen3","choices":[],"usage":{"total_tokens":3}}`+"\n\n", false)
	fc.advance(1900 * time.Millisecond)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])
	require.Len(t, watched, 1)
}

func TestFirstTokenCutFromTick(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	fc.advance(2999 * time.Millisecond)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])

	fc.advance(time.Millisecond)
	watchTick()
	want := `data: {"id":"","object":"chat.completion.chunk","created":0,"model":"","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n" +
		`data: {"id":"","object":"chat.completion.chunk","created":0,"model":"","choices":[{"index":0,"delta":{},"finish_reason":"content_filter"}]}` + "\n\n" +
		"data: [DONE]\n\n"
	require.Equal(t, want, string(host.GetResponseBody()))
	log := aiLog(t, host)
	require.Equal(t, "first_token_timeout", log["stream_guard_detector"])
	require.EqualValues(t, 0, log["stream_guard_data_events"])
	v, err := host.GetCounterMetric("route.r1.upstream.c1.model.-.detector.first_token_timeout.metric.stream_guard_cutoff")
	require.NoError(t, err)
	require.EqualValues(t, 1, v)
}

func TestFirstTokenCutCompletions(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, "/v1/completions?x=1", sseHeaders)
	fc.advance(3 * time.Second)
	watchTick()
	want := `data: {"id":"","object":"text_completion","created":0,"model":"","choices":[{"index":0,"text":"","finish_reason":"content_filter"}]}` + "\n\n" +
		"data: [DONE]\n\n"
	require.Equal(t, want, string(host.GetResponseBody()), "no role chunk for completions")
}

// Once the first data event is in, the time to first token is settled: only
// the stall detector can fire from then on.
func TestFirstTokenSettledByFirstData(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, `{"detectors":[{"type":"first_token_timeout","timeout_ms":3000}]}`, chatPath, sseHeaders)
	fc.advance(2 * time.Second)
	body(t, host, content("a"), false)
	fc.advance(time.Hour)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])
}

// Non-streaming answers are never timed: they are not text/event-stream, and
// their headers come with the finished body.
func TestNotWatchedUnlessInspected(t *testing.T) {
	cases := map[string][][2]string{
		"non-stream JSON": {{":status", "200"}, {"content-type", "application/json"}},
		"SSE but 503":     {{":status", "503"}, {"content-type", "text/event-stream"}},
		"SSE but encoded": append(append([][2]string{}, sseHeaders...), [2]string{"content-encoding", "gzip"}),
	}
	for name, headers := range cases {
		t.Run(name, func(t *testing.T) {
			fc := timedSetup(t)
			host := startTimed(t, timeoutConfig, chatPath, headers)
			require.Empty(t, watched)
			fc.advance(time.Hour)
			watchTick()
			require.Empty(t, aiLog(t, host)["stream_guard_detector"])
		})
	}
}

func TestNoTimedDetectorNotWatched(t *testing.T) {
	timedSetup(t)
	startTimed(t, loopConfig, chatPath, sseHeaders)
	require.Empty(t, watched)
}

// Every way a stream ends takes it out of the table.
func TestStreamLeavesTable(t *testing.T) {
	ends := map[string]func(host test.TestHost){
		"stream done (disconnect)": func(host test.TestHost) { host.CompleteHttp() },
		"end of upstream body":     func(host test.TestHost) { body(t, host, content("a")+"data: [DONE]\n\n", true) },
		"oversize event (bypass)": func(host test.TestHost) {
			host.CallOnHttpStreamingResponseBody([]byte("data: "+string(make([]byte, 1<<20+1))), false)
		},
		"repetition cut": func(host test.TestHost) {
			host.CallOnHttpStreamingResponseBody([]byte(repeatChunks(512, "a")), false)
		},
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			fc := timedSetup(t)
			host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
			require.Len(t, watched, 1)
			end(host)
			require.Empty(t, watched)
			fc.advance(time.Hour)
			watchTick()
			detector := aiLog(t, host)["stream_guard_detector"]
			require.NotEqual(t, "stall_timeout", detector)
			require.NotEqual(t, "first_token_timeout", detector)
		})
	}
}

// Envoy completes the stream inside the inject: stream done and the access log
// run before it returns. So the cut must report first and leave the table
// before injecting.
func TestTickCutReportsBeforeInject(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	body(t, host, content("a"), false)
	var atInject map[string]any
	var watchedAtInject int
	injectEncoded = func(data []byte, endStream bool) error {
		atInject = aiLog(t, host)
		watchedAtInject = len(watched)
		require.True(t, endStream)
		host.CompleteHttp() // what Envoy does inside the call
		return nil
	}
	fc.advance(2 * time.Second)
	watchTick()
	require.Equal(t, "stall_timeout", atInject["stream_guard_detector"], "ai_log written before the inject")
	require.Zero(t, watchedAtInject, "table entry removed before the inject")
}

// Envoy reuses context ids. A stream that ends must not remove the entry of a
// newer stream that took over its id.
func TestUnwatchKeepsNewerStreamWithSameID(t *testing.T) {
	timedSetup(t)
	older := &guardStream{id: 7, watched: true}
	newer := &guardStream{id: 7, watched: true}
	watched[7] = &watchEntry{g: newer}
	unwatch(older)
	require.Same(t, newer, watched[7].g)
	unwatch(newer)
	require.Empty(t, watched)
}

// The tick is registered by whichever config has a timed detector, global or
// rule, on every plugin start.
func TestTickRegisteredOnEveryStart(t *testing.T) {
	configs := map[string]string{
		"global":    timeoutConfig,
		"rule only": `{"_rules_":[{"_match_route_":["r1"],"detectors":[{"type":"stall_timeout","timeout_ms":2000}]}]}`,
	}
	for name, config := range configs {
		t.Run(name, func(t *testing.T) {
			// Twice: a second start must register the tick again.
			for _, start := range []string{"first start", "second start"} {
				t.Run(start, func(t *testing.T) {
					fc := timedSetup(t)
					host := startTimed(t, config, chatPath, sseHeaders)
					body(t, host, content("a"), false)
					fc.advance(2 * time.Second)
					host.Tick()
					require.Equal(t, "stall_timeout", aiLog(t, host)["stream_guard_detector"])
				})
			}
		})
	}
}

// If the inject from the tick fails, the ending is not lost: the next body
// callback delivers it, and everything after that is dropped.
func TestTickInjectFailureDefersTerminal(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	body(t, host, content("a"), false)
	injectEncoded = func([]byte, bool) error { return errInjectTest }
	fc.advance(2 * time.Second)
	watchTick()
	require.Equal(t, "stall_timeout", aiLog(t, host)["stream_guard_detector"])
	require.Empty(t, watched)
	require.Equal(t, terminalContentFilter, body(t, host, content("late"), false), "deferred ending delivered")
	require.Equal(t, "", body(t, host, content("later"), false), "then the rest is dropped")
}
