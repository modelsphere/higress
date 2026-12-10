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
	require.Equal(t, true, aiLog(t, host)["stream_guard_inject_failed"])
	v, err := host.GetCounterMetric("route.r1.upstream.c1.model.qwen3.detector.stall_timeout.metric.stream_guard_inject_failed")
	require.NoError(t, err)
	require.EqualValues(t, 1, v)
	require.Equal(t, terminalContentFilter, body(t, host, content("late"), false), "deferred ending delivered")
	require.Equal(t, "", body(t, host, content("later"), false), "then the rest is dropped")
}

// Inside a body callback, a failed inject returns the ending inline; it is
// counted too, since the stream then stays open until the upstream ends.
func TestInlineInjectFailureCounted(t *testing.T) {
	timedSetup(t)
	host := startTimed(t, loopConfig, chatPath, sseHeaders)
	injectEncoded = func([]byte, bool) error { return errInjectTest }
	out := body(t, host, repeatChunks(512, "a"), false)
	require.Contains(t, out, `"finish_reason":"content_filter"`, "ending returned inline")
	log := aiLog(t, host)
	require.Equal(t, "repetition", log["stream_guard_detector"])
	require.Equal(t, true, log["stream_guard_inject_failed"])
	v, err := host.GetCounterMetric("route.r1.upstream.c1.model.qwen3.detector.repetition.metric.stream_guard_inject_failed")
	require.NoError(t, err)
	require.EqualValues(t, 1, v)
}

// A successful cut records no inject failure.
func TestInjectSuccessNotCounted(t *testing.T) {
	fc := timedSetup(t)
	host := startTimed(t, timeoutConfig, chatPath, sseHeaders)
	body(t, host, content("a"), false)
	fc.advance(2 * time.Second)
	watchTick()
	require.Equal(t, "stall_timeout", aiLog(t, host)["stream_guard_detector"])
	require.NotContains(t, aiLog(t, host), "stream_guard_inject_failed")
	_, err := host.GetCounterMetric("route.r1.upstream.c1.model.qwen3.detector.stall_timeout.metric.stream_guard_inject_failed")
	require.Error(t, err, "counter never defined")
}

// --- Streaming requests: the first-token clock starts when the request goes
// upstream, so engines that hold their headers until the first token (SGLang
// >= 0.5.10) are timed too.

const (
	streamReq    = `{"model":"qwen3","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	firstTokenOK = `{"detectors":[{"type":"first_token_timeout","timeout_ms":3000}]}`
)

// startRequest sends request headers and body, but no response yet.
func startRequest(t *testing.T, config, path, reqBody string) test.TestHost {
	t.Helper()
	host, status := test.NewTestHost(json.RawMessage(config))
	require.Equal(t, types.OnPluginStartStatusOK, status)
	t.Cleanup(host.Reset)
	require.NoError(t, host.SetRouteName("r1"))
	require.NoError(t, host.SetClusterName("c1"))
	host.CallOnHttpRequestHeaders([][2]string{{":authority", "example.com"}, {":path", path}, {":method", "POST"},
		{"content-type", "application/json"}})
	require.Equal(t, types.ActionContinue, host.CallOnHttpRequestBody([]byte(reqBody)))
	return host
}

func TestFirstTokenBeforeHeadersRepliesTimeout(t *testing.T) {
	fc := timedSetup(t)
	host := startRequest(t, timeoutConfig, chatPath, streamReq)
	require.Len(t, watched, 1, "a streaming request is watched before any response")
	fc.advance(2999 * time.Millisecond)
	watchTick()
	require.Nil(t, host.GetLocalResponse(), "not yet")

	fc.advance(time.Millisecond)
	watchTick()
	r := host.GetLocalResponse()
	require.NotNil(t, r, "no response headers yet: a local reply, not a cut")
	require.EqualValues(t, 504, r.StatusCode)
	require.Equal(t, "ai_stream_guard.first_token_timeout", r.StatusCodeDetail)
	require.Contains(t, r.Headers, [2]string{"content-type", "application/json"})
	var errBody struct {
		Error struct{ Message, Type, Code string }
	}
	require.NoError(t, json.Unmarshal(r.Data, &errBody), string(r.Data))
	require.Equal(t, "first_token_timeout", errBody.Error.Code)
	require.Equal(t, "server_error", errBody.Error.Type)
	require.Contains(t, errBody.Error.Message, "3000ms")

	log := aiLog(t, host)
	require.Equal(t, "first_token_timeout", log["stream_guard_detector"])
	require.EqualValues(t, 504, log["stream_guard_status"])
	require.EqualValues(t, 3000, log["stream_guard_gap_ms"])
	require.EqualValues(t, 0, log["stream_guard_data_events"])
	v, err := host.GetCounterMetric("route.r1.upstream.c1.model.-.detector.first_token_timeout.metric.stream_guard_cutoff")
	require.NoError(t, err)
	require.EqualValues(t, 1, v, "same counter as a cut, so one alert covers both")
	require.Empty(t, watched)

	// The reply passes back through the plugin; nothing fires again.
	host.CallOnHttpResponseHeaders([][2]string{{":status", "504"}, {"content-type", "application/json"}})
	fc.advance(time.Hour)
	watchTick()
	v, _ = host.GetCounterMetric("route.r1.upstream.c1.model.-.detector.first_token_timeout.metric.stream_guard_cutoff")
	require.EqualValues(t, 1, v)
	require.Empty(t, host.GetResponseBody(), "no stream bytes injected")
}

// Headers before the deadline: the existing path takes over, and its clock
// is still the one started at the request.
func TestHeadersBeforeDeadlineSwitchToCut(t *testing.T) {
	fc := timedSetup(t)
	host := startRequest(t, timeoutConfig, chatPath, streamReq)
	fc.advance(2 * time.Second)
	host.CallOnHttpResponseHeaders(sseHeaders)
	require.Len(t, watched, 1)
	fc.advance(999 * time.Millisecond)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])

	fc.advance(time.Millisecond)
	watchTick()
	require.Nil(t, host.GetLocalResponse(), "headers are out: cut the stream, no local reply")
	require.Contains(t, string(host.GetResponseBody()), `"finish_reason":"content_filter"`)
	log := aiLog(t, host)
	require.Equal(t, "first_token_timeout", log["stream_guard_detector"])
	require.EqualValues(t, 3000, log["stream_guard_gap_ms"], "measured from the request, not the headers")
	require.NotContains(t, log, "stream_guard_status")
}

// After the headers, a streaming request armed at the request behaves like
// any inspected stream: first data settles the first token, then stall runs.
func TestArmedAtRequestThenStall(t *testing.T) {
	fc := timedSetup(t)
	host := startRequest(t, timeoutConfig, chatPath, streamReq)
	fc.advance(time.Second)
	host.CallOnHttpResponseHeaders(sseHeaders)
	require.Equal(t, content("a"), body(t, host, content("a"), false))
	fc.advance(1999 * time.Millisecond)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])
	fc.advance(time.Millisecond)
	watchTick()
	require.Equal(t, "stall_timeout", aiLog(t, host)["stream_guard_detector"])
	require.Equal(t, terminalContentFilter, string(host.GetResponseBody()))
}

// An armed request whose response is not an inspected stream is no longer
// timed: the headers are out, there is nothing left to cut.
func TestArmedThenNotInspectedUnwatches(t *testing.T) {
	cases := map[string][][2]string{
		"error status":    {{":status", "503"}, {"content-type", "application/json"}},
		"JSON 200":        {{":status", "200"}, {"content-type", "application/json"}},
		"SSE but encoded": append(append([][2]string{}, sseHeaders...), [2]string{"content-encoding", "gzip"}),
	}
	for name, headers := range cases {
		t.Run(name, func(t *testing.T) {
			fc := timedSetup(t)
			host := startRequest(t, timeoutConfig, chatPath, streamReq)
			require.Len(t, watched, 1)
			host.CallOnHttpResponseHeaders(headers)
			require.Empty(t, watched)
			fc.advance(time.Hour)
			watchTick()
			require.Nil(t, host.GetLocalResponse())
			require.Empty(t, aiLog(t, host)["stream_guard_detector"])
		})
	}
}

// Non-streaming requests are never armed at the request, however long the
// answer takes.
func TestNonStreamRequestNeverArmed(t *testing.T) {
	bodies := map[string]string{
		"stream false":  `{"model":"qwen3","stream":false,"messages":[]}`,
		"no stream key": `{"model":"qwen3","messages":[]}`,
		"stream string": `{"model":"qwen3","stream":"yes"}`,
		"not JSON":      `stream=true`,
		"empty":         ``,
	}
	for name, reqBody := range bodies {
		t.Run(name, func(t *testing.T) {
			fc := timedSetup(t)
			host := startRequest(t, timeoutConfig, chatPath, reqBody)
			require.Empty(t, watched)
			fc.advance(time.Hour)
			watchTick()
			require.Nil(t, host.GetLocalResponse())
			host.CallOnHttpResponseHeaders([][2]string{{":status", "200"}, {"content-type", "application/json"}})
			require.Empty(t, watched)
		})
	}
}

// The request body is read only when first_token_timeout is configured.
func TestRequestBodyReadOnlyForFirstToken(t *testing.T) {
	cases := map[string]struct {
		config string
		want   types.Action
	}{
		"first_token_timeout": {firstTokenOK, types.HeaderStopIteration},
		"stall only":          {`{"detectors":[{"type":"stall_timeout","timeout_ms":2000}]}`, types.ActionContinue},
		"repetition only":     {loopConfig, types.ActionContinue},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			fc := timedSetup(t)
			host, status := test.NewTestHost(json.RawMessage(c.config))
			require.Equal(t, types.OnPluginStartStatusOK, status)
			t.Cleanup(host.Reset)
			got := host.CallOnHttpRequestHeaders([][2]string{{":authority", "example.com"}, {":path", chatPath},
				{":method", "POST"}, {"content-type", "application/json"}})
			require.Equal(t, c.want, got)
			host.CallOnHttpRequestBody([]byte(streamReq))
			if c.want == types.ActionContinue {
				require.Empty(t, watched, "stall alone does not arm at the request")
			}
			fc.advance(time.Hour)
			watchTick()
			if c.want == types.ActionContinue {
				require.Nil(t, host.GetLocalResponse())
			}
		})
	}
}

// A client that leaves before any response takes its request out of the table.
func TestStreamDoneBeforeHeadersUnwatches(t *testing.T) {
	fc := timedSetup(t)
	host := startRequest(t, timeoutConfig, chatPath, streamReq)
	require.Len(t, watched, 1)
	host.CompleteHttp()
	require.Empty(t, watched)
	fc.advance(time.Hour)
	watchTick()
	require.Empty(t, aiLog(t, host)["stream_guard_detector"])
}

// The completions endpoint is armed the same way.
func TestFirstTokenBeforeHeadersCompletions(t *testing.T) {
	fc := timedSetup(t)
	host := startRequest(t, firstTokenOK, "/v1/completions", `{"model":"m","prompt":"x","stream":true}`)
	fc.advance(3 * time.Second)
	watchTick()
	r := host.GetLocalResponse()
	require.NotNil(t, r)
	require.EqualValues(t, 504, r.StatusCode)
}
