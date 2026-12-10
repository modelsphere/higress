package main

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/test"
	"github.com/stretchr/testify/require"
)

const nameRoute = "llm-route/llm-name-qwen"

// ruleConfig is what the gateway delivers: the no-op global config plus one
// rule for the name route.
var ruleConfig = json.RawMessage(`{"bindings":{},"_rules_":[{"_match_route_":["` + nameRoute + `"],
	"bindings":{"tenant-a":"llm-route/qwen-fast","tenant-b":"llm-route/qwen-slow"}}]}`)

func newHost(t *testing.T, config json.RawMessage) test.TestHost {
	t.Helper()
	host, status := test.NewTestHost(config)
	if status != types.OnPluginStartStatusOK {
		// Release the host before failing: it holds a process-wide lock, and a host that
		// is never reset blocks every later test instead of letting this one fail.
		host.Reset()
		t.Fatalf("plugin start = %v, want OK", status)
	}
	return host
}

// withHost runs fn with a fresh host and always releases it: the test host
// holds a process-wide lock, so a failed assertion that skipped Reset would
// block every later test.
func withHost(t *testing.T, config json.RawMessage, fn func(host test.TestHost)) {
	t.Helper()
	host := newHost(t, config)
	defer host.Reset()
	fn(host)
}

// request runs the request headers of one pass as they arrive after key-auth.
func request(host test.TestHost, extra ...[2]string) types.Action {
	headers := [][2]string{
		{":authority", "gw.example.com"}, {":method", "POST"}, {":path", "/v1/chat/completions"},
		{"content-type", "application/json"},
	}
	return host.CallOnHttpRequestHeaders(append(headers, extra...))
}

func header(headers [][2]string, name string) (string, bool) {
	for _, h := range headers {
		if h[0] == name {
			return h[1], true
		}
	}
	return "", false
}

func counter(t *testing.T, host test.TestHost, result string) uint64 {
	t.Helper()
	value, err := host.GetCounterMetric("model_binding.result." + result + ".requests_total")
	if err != nil {
		return 0
	}
	return value
}

func TestBoundConsumerGetsItsTarget(t *testing.T) {
	test.RunTest(t, func(t *testing.T) {
		for consumer, target := range map[string]string{"tenant-a": "llm-route/qwen-fast", "tenant-b": "llm-route/qwen-slow"} {
			withHost(t, ruleConfig, func(host test.TestHost) {
				require.NoError(t, host.SetRouteName(nameRoute))
				action := request(host, [2]string{consumerHeader, consumer}, [2]string{modelHeader, "qwen"})
				require.Equal(t, types.ActionContinue, action)
				require.Nil(t, host.GetLocalResponse())

				headers := host.GetRequestHeaders()
				got, ok := header(headers, targetHeader)
				require.True(t, ok, "the target header is what the target route matches on")
				require.Equal(t, target, got, "each consumer gets its own target, never another's")
				_, ok = header(headers, modelHeader)
				require.False(t, ok, "the model header must go, or the name route keeps matching")
				requested, _ := header(headers, requestedHeader)
				require.Equal(t, "qwen", requested)
				require.Equal(t, uint64(1), counter(t, host, resultResolved))
				// The route is selected again only if the route cache is cleared:
				// the plugin must never turn that off (wrapper DisableReroute).
				off, _ := host.GetProperty([]string{"clear_route_cache"})
				require.NotEqual(t, "off", string(off), "re-routing is the mechanism; it must stay on")

				raw, err := host.GetProperty([]string{"ai_log"})
				require.NoError(t, err)
				var logged map[string]any
				require.NoError(t, json.Unmarshal([]byte(unquote(string(raw))), &logged))
				require.Equal(t, "qwen", logged[logName])
				require.Equal(t, target, logged[logTarget])
			})
		}
	})
}

// unquote undoes wrapper's escaping of the ai_log property ({\"k\":\"v\"}).
func unquote(s string) string {
	var out string
	if err := json.Unmarshal([]byte(`"`+s+`"`), &out); err != nil {
		return s
	}
	return out
}

func TestUnboundConsumerIsRefused(t *testing.T) {
	test.RunTest(t, func(t *testing.T) {
		host := newHost(t, ruleConfig)
		defer host.Reset()
		require.NoError(t, host.SetRouteName(nameRoute))
		action := request(host, [2]string{consumerHeader, "tenant-c"}, [2]string{modelHeader, "qwen"})
		require.Equal(t, types.ActionPause, action)
		local := host.GetLocalResponse()
		require.NotNil(t, local)
		require.Equal(t, uint32(403), local.StatusCode)
		code, _ := header(local.Headers, errorHeader)
		require.Equal(t, "model_not_bound", code)
		_, ok := header(host.GetRequestHeaders(), targetHeader)
		require.False(t, ok, "no fallback target for an unbound consumer")
		require.Equal(t, uint64(1), counter(t, host, resultNotBound))
	})
}

func TestMissingConsumerIsRefused(t *testing.T) {
	test.RunTest(t, func(t *testing.T) {
		host := newHost(t, ruleConfig)
		defer host.Reset()
		require.NoError(t, host.SetRouteName(nameRoute))
		action := request(host, [2]string{modelHeader, "qwen"})
		require.Equal(t, types.ActionPause, action)
		local := host.GetLocalResponse()
		require.NotNil(t, local)
		require.Equal(t, uint32(401), local.StatusCode)
		_, ok := header(host.GetRequestHeaders(), targetHeader)
		require.False(t, ok)
		require.Equal(t, uint64(1), counter(t, host, resultNoConsumer))
	})
}

// A client-sent copy of the requested-model header never survives a binding.
func TestRequestedHeaderComesFromTheModelHeaderOnly(t *testing.T) {
	test.RunTest(t, func(t *testing.T) {
		withHost(t, ruleConfig, func(host test.TestHost) {
			require.NoError(t, host.SetRouteName(nameRoute))
			request(host, [2]string{consumerHeader, "tenant-a"}, [2]string{modelHeader, "qwen"}, [2]string{requestedHeader, "forged"})
			got, _ := header(host.GetRequestHeaders(), requestedHeader)
			require.Equal(t, "qwen", got)
		})
		withHost(t, ruleConfig, func(host test.TestHost) {
			require.NoError(t, host.SetRouteName(nameRoute))
			request(host, [2]string{consumerHeader, "tenant-a"}, [2]string{requestedHeader, "forged"})
			_, ok := header(host.GetRequestHeaders(), requestedHeader)
			require.False(t, ok)
		})
	})
}

// The global config binds nothing: on every route without a rule the plugin
// leaves the request alone, whatever headers it carries.
func TestEmptyBindingsAreANoOp(t *testing.T) {
	test.RunTest(t, func(t *testing.T) {
		host := newHost(t, ruleConfig)
		defer host.Reset()
		require.NoError(t, host.SetRouteName("llm-route/llm-fleet-qwen-fast"))
		action := request(host, [2]string{modelHeader, "qwen-fast"})
		require.Equal(t, types.ActionContinue, action)
		require.Nil(t, host.GetLocalResponse(), "no consumer is required where nothing is bound")
		got, _ := header(host.GetRequestHeaders(), modelHeader)
		require.Equal(t, "qwen-fast", got)
		_, ok := header(host.GetRequestHeaders(), targetHeader)
		require.False(t, ok)
		require.Equal(t, uint64(0), counter(t, host, resultResolved))
	})
}

func TestConfigValidation(t *testing.T) {
	valid := []string{
		`{"bindings":{}}`,
		`{"bindings":{"tenant-a":"llm-route/qwen-fast"}}`,
		`{"_rules_":[{"_match_route_":["r"],"bindings":{"a":"t"}}]}`,
	}
	invalid := map[string]string{
		"not an object":       `[]`,
		"no bindings":         `{}`,
		"bindings not object": `{"bindings":["a"]}`,
		"unknown field":       `{"bindings":{},"fallback":"x"}`,
		"target not string":   `{"bindings":{"a":1}}`,
		"empty target":        `{"bindings":{"a":""}}`,
		"target with space":   `{"bindings":{"a":"llm route"}}`,
		"target with newline": `{"bindings":{"a":"x\ny"}}`,
		"empty consumer":      `{"bindings":{"":"t"}}`,
		"consumer with space": `{"bindings":{"a b":"t"}}`,
		"duplicate consumer":  `{"bindings":{"a":"t1","a":"t2"}}`,
		"non-ascii target":    `{"bindings":{"a":"llm-route/qwén"}}`,
		"too long target":     `{"bindings":{"a":"` + longToken(maxNameLength+1) + `"}}`,
	}
	test.RunGoTest(t, func(t *testing.T) {
		start := func(config string) types.OnPluginStartStatus {
			host, status := test.NewTestHost(json.RawMessage(config))
			defer host.Reset()
			return status
		}
		for _, config := range valid {
			require.Equal(t, types.OnPluginStartStatusOK, start(config), config)
		}
		for name, config := range invalid {
			require.Equal(t, types.OnPluginStartStatusFailed, start(config), name)
		}
	})
}

func longToken(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a'
	}
	return string(b)
}

// One invalid rule must not take the plugin, and with it every route, down.
func TestInvalidRuleIsIsolated(t *testing.T) {
	test.RunTest(t, func(t *testing.T) {
		config := json.RawMessage(`{"bindings":{},"_rules_":[
			{"_match_route_":["good"],"bindings":{"tenant-a":"t-good"}},
			{"_match_route_":["bad"],"bindings":{"tenant-a":"has space"}}]}`)
		host := newHost(t, config)
		defer host.Reset()

		require.NoError(t, host.SetRouteName("good"))
		request(host, [2]string{consumerHeader, "tenant-a"}, [2]string{modelHeader, "m"})
		got, _ := header(host.GetRequestHeaders(), targetHeader)
		require.Equal(t, "t-good", got)
		host.CompleteHttp()

		require.NoError(t, host.SetRouteName("bad"))
		action := request(host, [2]string{consumerHeader, "tenant-a"}, [2]string{modelHeader, "m"})
		require.Equal(t, types.ActionContinue, action, "the invalid rule is skipped on its own route")
		_, ok := header(host.GetRequestHeaders(), targetHeader)
		require.False(t, ok)
	})
}

// A header change that fails after the consumer resolved refuses the request
// (500 binding_failed, counted as failed), never counts it as resolved. Go
// mode only: the failures are injected through the hostcall variables.
func TestHeaderFailureRefuses(t *testing.T) {
	errHost := errors.New("refused (test)")
	cases := map[string]struct {
		op, name string
		model    bool
	}{
		"set target":             {"replace", targetHeader, true},
		"remove model header":    {"remove", modelHeader, true},
		"set requested model":    {"replace", requestedHeader, true},
		"remove requested model": {"remove", requestedHeader, false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			oldReplace, oldRemove := replaceHeader, removeHeader
			t.Cleanup(func() { replaceHeader, removeHeader = oldReplace, oldRemove })
			if c.op == "replace" {
				replaceHeader = func(k, v string) error {
					if k == c.name {
						return errHost
					}
					return oldReplace(k, v)
				}
			} else {
				removeHeader = func(k string) error {
					if k == c.name {
						return errHost
					}
					return oldRemove(k)
				}
			}
			withHost(t, ruleConfig, func(host test.TestHost) {
				require.NoError(t, host.SetRouteName(nameRoute))
				extra := [][2]string{{consumerHeader, "tenant-a"}}
				if c.model {
					extra = append(extra, [2]string{modelHeader, "qwen"})
				}
				require.Equal(t, types.ActionPause, request(host, extra...))
				local := host.GetLocalResponse()
				require.NotNil(t, local)
				require.Equal(t, uint32(500), local.StatusCode)
				code, _ := header(local.Headers, errorHeader)
				require.Equal(t, "binding_failed", code)
				require.Equal(t, uint64(1), counter(t, host, resultFailed))
				require.Zero(t, counter(t, host, resultResolved), "a half-rewritten request is not resolved")
			})
		})
	}
}
