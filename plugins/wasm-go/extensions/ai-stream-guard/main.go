// ai-stream-guard inspects streamed (SSE) OpenAI-format LLM responses and cuts
// the stream when a configured detector fires. See README.md.
package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/log"
	"github.com/higress-group/wasm-go/pkg/wrapper"

	"github.com/alibaba/higress/plugins/wasm-go/extensions/ai-stream-guard/detector"
	"github.com/alibaba/higress/plugins/wasm-go/extensions/ai-stream-guard/stream"
)

const (
	pluginName = "ai-stream-guard"
	ctxGuard   = "ai-stream-guard.stream"

	// maxChoices bounds per-stream detector state; choices with a higher
	// index are not inspected.
	maxChoices = 16

	attrPrefix = "stream_guard_"
)

// Bypass reasons (log attribute stream_guard_bypass, metric label).
const (
	bypassEncoded        = "encoded"
	bypassOversizeEvent  = "oversize_event"
	bypassTooManyChoices = "too_many_choices"
	bypassParseError     = "parse_error"
	// The HTTP context does not expose its id (wasm-go without ContextID):
	// the timed detectors cannot run for this stream.
	bypassNoContextID = "no_context_id"
)

func main() {}

func init() {
	wrapper.SetCtx(
		pluginName,
		wrapper.ParseOverrideConfig(parseGlobalConfig, parseRuleConfig),
		wrapper.PrePluginStartOrReload[pluginConfig](beforePluginStart),
		wrapper.ProcessResponseHeaders(onHttpResponseHeaders),
		wrapper.ProcessStreamingResponseBody(onHttpStreamingResponseBody),
		wrapper.ProcessStreamDone(onHttpStreamDone),
	)
}

type mode uint8

const (
	modeInspecting mode = iota
	modeCut
	modeBypass
)

// guardStream is the per-response state.
type guardStream struct {
	framer   *stream.Framer
	meta     stream.Meta
	states   []detector.StreamState
	timed    []detector.TimedState // the subset of states that also run on the tick
	mode     mode
	bypassed map[string]bool
	// id and watched: the stream's entry in the watch table (watch.go).
	id      uint32
	watched bool
	// pending: terminal bytes a cut from the tick could not inject; the next
	// body callback delivers them instead.
	pending []byte
}

func newGuardStream(cfg pluginConfig) *guardStream {
	g := &guardStream{framer: stream.NewFramer(), bypassed: map[string]bool{}}
	for _, d := range cfg.detectors {
		st := d.NewStream()
		g.states = append(g.states, st)
		if ts, ok := st.(detector.TimedState); ok {
			g.timed = append(g.timed, ts)
		}
	}
	return g
}

// onData records progress: a complete SSE event with a data field.
func (g *guardStream) onData(now time.Time) {
	for _, ts := range g.timed {
		ts.OnData(now)
	}
}

// onTick runs the timed detectors; the first verdict wins.
func (g *guardStream) onTick(now time.Time) *detector.Verdict {
	if g.mode != modeInspecting {
		return nil
	}
	for _, ts := range g.timed {
		if v := ts.OnTick(now); v != nil {
			return v
		}
	}
	return nil
}

func onHttpResponseHeaders(ctx wrapper.HttpContext, cfg pluginConfig) types.Action {
	status, _ := proxywasm.GetHttpResponseHeader(":status")
	contentType, _ := proxywasm.GetHttpResponseHeader("content-type")
	if status != "200" || !isEventStream(contentType) {
		ctx.DontReadResponseBody()
		return types.ActionContinue
	}
	// Any content-encoding (even identity): the wrapper treats such bodies as
	// binary and never calls the body callback, so record why we stand aside.
	if enc, _ := proxywasm.GetHttpResponseHeader("content-encoding"); enc != "" {
		recordBypass(ctx, cfg, &stream.Meta{}, nil, bypassEncoded)
		ctx.DontReadResponseBody()
		return types.ActionContinue
	}
	// The guard may end the body early; a stale length would corrupt it.
	_ = proxywasm.RemoveHttpResponseHeader("content-length")
	g := newGuardStream(cfg)
	g.meta.DefaultObject = objectForPath(ctx.Path())
	ctx.SetContext(ctxGuard, g)
	if len(g.timed) > 0 {
		// The clocks start here, at the response headers: a non-streaming
		// answer never gets this far (it is not text/event-stream), and time
		// before any response headers is not the guard's to judge.
		now := clock()
		for _, ts := range g.timed {
			ts.Start(now)
		}
		if !watch(ctx, cfg, g) {
			g.timed = nil
			recordBypass(ctx, cfg, &g.meta, g.bypassed, bypassNoContextID)
		}
	}
	return types.ActionContinue
}

// objectForPath picks the object type for a cut before any chunk arrived.
func objectForPath(path string) string {
	if i := strings.IndexByte(path, '?'); i >= 0 {
		path = path[:i]
	}
	if strings.HasSuffix(path, "/completions") && !strings.HasSuffix(path, "/chat/completions") {
		return stream.ObjectTextCompletion
	}
	return stream.ObjectChatChunk
}

func onHttpStreamDone(ctx wrapper.HttpContext, _ pluginConfig) {
	g, _ := ctx.GetContext(ctxGuard).(*guardStream)
	unwatch(g)
}

func isEventStream(contentType string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(contentType)), "text/event-stream")
}

func onHttpStreamingResponseBody(ctx wrapper.HttpContext, cfg pluginConfig, chunk []byte, endOfStream bool) []byte {
	g, _ := ctx.GetContext(ctxGuard).(*guardStream)
	if g == nil {
		return chunk
	}
	switch g.mode {
	case modeCut:
		if p := g.pending; p != nil {
			g.pending = nil
			return p
		}
		return []byte{}
	case modeBypass:
		return chunk
	}

	events, overflow := g.framer.Feed(chunk)
	out := make([]byte, 0, len(chunk))
	var now time.Time
	if len(g.timed) > 0 {
		now = clock()
	}
	for _, raw := range events {
		out = append(out, raw...)
		if len(g.timed) > 0 && stream.HasData(raw) {
			g.onData(now)
		}
		if v := g.inspect(ctx, cfg, raw); v != nil {
			return g.cut(ctx, cfg, v, out)
		}
	}
	if overflow {
		g.mode = modeBypass
		// Unframed bytes from here on: progress can no longer be seen, so
		// the timed detectors must stop rather than fire on a live stream.
		unwatch(g)
		recordBypass(ctx, cfg, &g.meta, g.bypassed, bypassOversizeEvent)
		out = append(out, g.framer.Take()...)
	}
	if endOfStream {
		// The upstream is done; whatever the client takes to drain is not a stall.
		unwatch(g)
		out = append(out, g.framer.Take()...)
	}
	return out
}

// inspect parses one raw event and runs it through the detectors.
func (g *guardStream) inspect(ctx wrapper.HttpContext, cfg pluginConfig, raw []byte) *detector.Verdict {
	res := stream.ParseEvent(raw, &g.meta)
	if res.ParseError {
		recordBypass(ctx, cfg, &g.meta, g.bypassed, bypassParseError)
	}
	for i := range res.Events {
		ev := &res.Events[i]
		if ev.Choice >= maxChoices {
			recordBypass(ctx, cfg, &g.meta, g.bypassed, bypassTooManyChoices)
			continue
		}
		for _, st := range g.states {
			if v := st.OnEvent(ev); v != nil {
				return v
			}
		}
	}
	return nil
}

// cut ends the stream. Inside a body callback, forwarded holds every event up
// to and including the one that fired; they are injected together with the
// terminal bytes in ONE call and the callback returns empty: mixing a
// returned prefix with an injected suffix could reorder bytes. From the tick
// (timed detectors) forwarded is nil: everything complete was already sent,
// and an incomplete event held by the framer is dropped, because half an
// event followed by the terminal chunk would be malformed.
//
// Reporting comes first: Envoy completes the stream inside the inject (stream
// done, then the access log), so ai_log attributes written after it are lost.
func (g *guardStream) cut(ctx wrapper.HttpContext, cfg pluginConfig, v *detector.Verdict, forwarded []byte) []byte {
	g.mode = modeCut
	unwatch(g)
	g.framer.Take()
	payload := append(forwarded, stream.TerminalBytes(&g.meta, cfg.cutoff)...)
	reportCut(ctx, cfg, &g.meta, v)
	if err := injectEncoded(payload, true); err != nil {
		if forwarded == nil {
			// From the tick there is no chunk to replace, and the SDK offers
			// no HTTP stream reset (CloseDownstream/CloseUpstream act on TCP
			// connections only). Deliver the ending with whatever the
			// upstream sends next; until then the gateway's idle timeout is
			// the bound.
			log.Warnf("%s: inject from tick failed, terminal chunk deferred to the next body callback: %v", pluginName, err)
			g.pending = payload
			return nil
		}
		// Inside a callback, fall back to replacing this chunk: the client
		// still gets a clean ending, but the stream stays open until upstream
		// finishes.
		log.Warnf("%s: inject failed, returning terminal chunk inline: %v", pluginName, err)
		return payload
	}
	return []byte{}
}

func reportCut(ctx wrapper.HttpContext, cfg pluginConfig, meta *stream.Meta, v *detector.Verdict) {
	ctx.SetUserAttribute(attrPrefix+"detector", v.Detector)
	ctx.SetUserAttribute(attrPrefix+"action", string(v.Action))
	if v.Choice >= 0 {
		ctx.SetUserAttribute(attrPrefix+"choice", v.Choice)
	}
	var details strings.Builder
	for _, a := range v.Attrs {
		ctx.SetUserAttribute(attrPrefix+a.Key, a.Value)
		if s, ok := a.Value.(string); ok {
			fmt.Fprintf(&details, " %s=%q", a.Key, s)
		} else {
			fmt.Fprintf(&details, " %s=%v", a.Key, a.Value)
		}
	}
	ctx.SetUserAttribute(attrPrefix+"usage_missing", true)
	_ = ctx.WriteUserAttributeToLogWithKey(wrapper.AILogKey)

	route, cluster := routeAndCluster()
	incrementCounter(cfg, fmt.Sprintf("route.%s.upstream.%s.model.%s.detector.%s.metric.stream_guard_cutoff",
		route, cluster, modelLabel(meta), v.Detector))
	choice := ""
	if v.Choice >= 0 {
		choice = fmt.Sprintf(" choice=%d", v.Choice)
	}
	log.Warnf("%s: cut stream detector=%s reason=%s%s model=%s%s",
		pluginName, v.Detector, v.Reason, choice, meta.Model, details.String())
}

// recordBypass counts a bypass reason once per stream (seen may be nil when
// there is no stream state yet) and records the first reason in ai_log.
func recordBypass(ctx wrapper.HttpContext, cfg pluginConfig, meta *stream.Meta, seen map[string]bool, reason string) {
	first := true
	if seen != nil {
		if seen[reason] {
			return
		}
		seen[reason] = true
		first = len(seen) == 1
	}
	if first {
		ctx.SetUserAttribute(attrPrefix+"bypass", reason)
		_ = ctx.WriteUserAttributeToLogWithKey(wrapper.AILogKey)
	}
	route, cluster := routeAndCluster()
	incrementCounter(cfg, fmt.Sprintf("route.%s.upstream.%s.model.%s.reason.%s.metric.stream_guard_bypass",
		route, cluster, modelLabel(meta), reason))
}

func routeAndCluster() (string, string) {
	route, cluster := "-", "-"
	if raw, err := proxywasm.GetProperty([]string{"route_name"}); err == nil && len(raw) > 0 {
		route = string(raw)
	}
	if raw, err := proxywasm.GetProperty([]string{"cluster_name"}); err == nil && len(raw) > 0 {
		cluster = string(raw)
	}
	return route, cluster
}

func modelLabel(meta *stream.Meta) string {
	if meta == nil || meta.Model == "" {
		return "-"
	}
	return meta.Model
}

func incrementCounter(cfg pluginConfig, name string) {
	c, ok := cfg.counters[name]
	if !ok {
		c = proxywasm.DefineCounterMetric(name)
		cfg.counters[name] = c
	}
	c.Increment(1)
}

// beforePluginStart runs before every plugin start or reload, ahead of config
// parsing.
func beforePluginStart(ctx wrapper.PluginContext) error {
	// An invalid rule is skipped (or keeps its last good copy) instead of
	// failing the whole plugin and with it every route of a starting gateway.
	ctx.EnableRuleLevelConfigIsolation()
	// wasm-go drops registered ticks on every start; parsing registers ours
	// again if any config has a timed detector.
	resetWatchTick()
	return nil
}
