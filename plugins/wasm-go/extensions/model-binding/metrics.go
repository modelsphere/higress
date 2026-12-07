package main

import "github.com/higress-group/proxy-wasm-go-sdk/proxywasm"

const (
	resultResolved   = "resolved"
	resultNotBound   = "not_bound"
	resultNoConsumer = "no_consumer"
	resultFailed     = "failed"
)

// pluginMetrics counts outcomes. Names are fixed strings: no consumer name or
// model name (both outside the plugin's control) ever becomes part of one.
type pluginMetrics struct {
	counters map[string]proxywasm.MetricCounter
}

func newPluginMetrics() *pluginMetrics {
	return &pluginMetrics{counters: map[string]proxywasm.MetricCounter{}}
}

func (m *pluginMetrics) result(result string) {
	name := "model_binding.result." + result + ".requests_total"
	counter, ok := m.counters[name]
	if !ok {
		counter = proxywasm.DefineCounterMetric(name)
		m.counters[name] = counter
	}
	counter.Increment(1)
}
