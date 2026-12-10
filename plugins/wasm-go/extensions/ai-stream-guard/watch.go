package main

// The watch table: streams with a timed detector, checked on a tick so the
// guard can act when nothing arrives. See README "Timeouts".
//
// Envoy runs one VM per worker and calls a VM from one thread, so the body
// callbacks, stream done and the tick never run concurrently: no locking.

import (
	"time"

	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm"
	"github.com/higress-group/wasm-go/pkg/log"
	"github.com/higress-group/wasm-go/pkg/wrapper"
)

// watchTickPeriod is the detection resolution of the timed detectors.
const watchTickPeriod = 500 * time.Millisecond

// clock is the framework's only time source; detectors are told the time.
var clock = time.Now

// injectEncoded ends a stream. A variable so tests can stand in for Envoy,
// which completes the stream (stream done, access log) inside this call.
var injectEncoded = proxywasm.InjectEncodedDataToFilterChain

// sendLocalReply answers a stream that has no response headers yet. A
// variable so tests can see the call.
var sendLocalReply = proxywasm.SendHttpResponseWithDetail

type watchEntry struct {
	ctx wrapper.HttpContext
	cfg pluginConfig
	g   *guardStream
}

// watched is per VM, not per plugin config: wasm-go rebuilds its tick list
// on every plugin start, so a stream admitted under the previous config is
// still watched by the tick the new config registers.
var watched = map[uint32]*watchEntry{}

// tickRegistered keeps one tick per plugin start, whichever config (global or
// a rule) first asks for it; resetWatchTick clears it before each start.
var tickRegistered bool

func resetWatchTick() { tickRegistered = false }

func registerWatchTick() {
	if tickRegistered {
		return
	}
	tickRegistered = true
	wrapper.RegisterTickFunc(watchTickPeriod.Milliseconds(), watchTick)
}

// contextIDer is implemented by wasm-go's HTTP context from
// v1.2.1-modelsphere.1 (higress-group/wasm-go: ContextID).
type contextIDer interface{ ContextID() uint32 }

// watch admits g to the table. It reports false if the stream's id cannot be
// had, in which case the timed detectors do not run for it.
func watch(ctx wrapper.HttpContext, cfg pluginConfig, g *guardStream) bool {
	c, ok := ctx.(contextIDer)
	if !ok {
		return false
	}
	g.id, g.watched = c.ContextID(), true
	// Envoy reuses context ids: a new stream always replaces whatever the
	// table holds under its id, so a lost stream-done cannot point the tick
	// at the wrong stream.
	watched[g.id] = &watchEntry{ctx: ctx, cfg: cfg, g: g}
	return true
}

// unwatch removes g, and only g: an entry under the same id may already
// belong to a newer stream.
func unwatch(g *guardStream) {
	if g == nil || !g.watched {
		return
	}
	g.watched = false
	if e := watched[g.id]; e != nil && e.g == g {
		delete(watched, g.id)
	}
}

func watchTick() {
	now := clock()
	for id, e := range watched {
		v := e.g.onTick(now)
		if v == nil {
			continue
		}
		// Out of the table before anything else: the cut re-enters the
		// plugin (stream done) from inside the inject.
		unwatch(e.g)
		if err := proxywasm.SetEffectiveContext(id); err != nil {
			log.Warnf("%s: stream %d gone before its %s cut: %v", pluginName, id, v.Detector, err)
			continue
		}
		if e.g.awaitingHeaders {
			e.g.reject(e.ctx, e.cfg, v)
			continue
		}
		e.g.cut(e.ctx, e.cfg, v, nil)
	}
}
