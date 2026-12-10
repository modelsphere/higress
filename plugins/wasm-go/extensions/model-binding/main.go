// model-binding resolves, per caller, which target a model name means.
//
// It runs on a "name route": a route matched by the model name alone, whose
// key-auth rule already decided who may use that name. The rule maps each
// allowed consumer (X-Mse-Consumer, written by key-auth) to a target. The
// plugin puts the target into x-higress-llm-fleet and moves the model-name
// header aside. Changing request headers clears Envoy's route cache, so the
// request is routed again, this time onto the target's own route, and every
// later filter runs with that route's rules.
//
// It never falls back: a consumer missing from the table is refused.
package main

import (
	"encoding/json"
	"net/http"

	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm"
	"github.com/higress-group/proxy-wasm-go-sdk/proxywasm/types"
	"github.com/higress-group/wasm-go/pkg/log"
	"github.com/higress-group/wasm-go/pkg/wrapper"
)

const (
	pluginName = "model-binding"

	// consumerHeader is written by key-auth after a successful check. The
	// gateway must strip any client copy ahead of the wasm chain.
	consumerHeader = "x-mse-consumer"
	// modelHeader is where model-router copies body.model; the name route
	// matches on it. It is removed so that route stops matching.
	modelHeader = "x-higress-llm-model"
	// targetHeader is what the target routes match on. The gateway must strip
	// any client copy ahead of the wasm chain.
	targetHeader = "x-higress-llm-fleet"
	// requestedHeader keeps the name the caller asked for, for logs and the
	// upstream.
	requestedHeader = "x-higress-requested-model"
	// errorHeader tags local replies from this plugin.
	errorHeader = "x-higress-model-binding"

	logName   = "model_binding_name"
	logTarget = "model_binding_target"
)

func main() {}

// The header hostcalls, as variables so tests can make one fail.
var (
	replaceHeader = proxywasm.ReplaceHttpRequestHeader
	removeHeader  = proxywasm.RemoveHttpRequestHeader
)

func init() {
	wrapper.SetCtx(
		pluginName,
		wrapper.ParseConfig(parseConfig),
		// An invalid rule is skipped instead of failing the whole plugin and
		// with it every route of the gateway.
		wrapper.PrePluginStartOrReload[Config](isolateRules),
		wrapper.ProcessRequestHeaders(onHttpRequestHeaders),
	)
}

func isolateRules(ctx wrapper.PluginContext) error {
	ctx.EnableRuleLevelConfigIsolation()
	return nil
}

func onHttpRequestHeaders(ctx wrapper.HttpContext, config Config) types.Action {
	// Deliberately no ctx.DisableReroute(): the header change below must clear
	// the route cache, that is how the request reaches its target route.
	if len(config.bindings) == 0 {
		return types.ActionContinue
	}
	consumer, _ := proxywasm.GetHttpRequestHeader(consumerHeader)
	if consumer == "" {
		// Only possible when the route has no key-auth rule: a configuration
		// error, never a reason to guess.
		config.metrics.result(resultNoConsumer)
		log.Errorf("[%s] no %s on a route with bindings; is key-auth configured for it?", pluginName, consumerHeader)
		replyError(http.StatusUnauthorized, "no_consumer", "the request is not authenticated")
		return types.ActionPause
	}
	target, ok := config.bindings[consumer]
	if !ok {
		config.metrics.result(resultNotBound)
		replyError(http.StatusForbidden, "model_not_bound", "this model name is not available to the caller")
		return types.ActionPause
	}
	// Every header change must succeed, or the request is refused: a request
	// that kept its model header next to the target header, or a client copy
	// of the requested-model header, must not be counted or routed as
	// resolved.
	name, _ := proxywasm.GetHttpRequestHeader(modelHeader)
	if err := replaceHeader(targetHeader, target); err != nil {
		return bindingFailed(config, "set "+targetHeader, err)
	}
	if err := removeHeader(modelHeader); err != nil {
		return bindingFailed(config, "remove "+modelHeader, err)
	}
	if name != "" {
		if err := replaceHeader(requestedHeader, name); err != nil {
			return bindingFailed(config, "set "+requestedHeader, err)
		}
	} else if err := removeHeader(requestedHeader); err != nil {
		return bindingFailed(config, "remove "+requestedHeader, err)
	}
	ctx.SetUserAttribute(logName, name)
	ctx.SetUserAttribute(logTarget, target)
	if err := ctx.WriteUserAttributeToLogWithKey(wrapper.AILogKey); err != nil {
		log.Warnf("[%s] cannot write %s: %v", pluginName, wrapper.AILogKey, err)
	}
	config.metrics.result(resultResolved)
	return types.ActionContinue
}

// bindingFailed refuses a request whose headers could not be rewritten.
func bindingFailed(config Config, op string, err error) types.Action {
	config.metrics.result(resultFailed)
	log.Errorf("[%s] cannot %s: %v", pluginName, op, err)
	replyError(http.StatusInternalServerError, "binding_failed", "the request could not be routed")
	return types.ActionPause
}

func replyError(status int, code, message string) {
	body, _ := json.Marshal(map[string]any{"error": map[string]string{
		"message": message,
		"type":    pluginName,
		"code":    code,
	}})
	headers := [][2]string{{"content-type", "application/json"}, {errorHeader, code}}
	if err := proxywasm.SendHttpResponseWithDetail(uint32(status), "model_binding."+code, headers, body, -1); err != nil {
		log.Errorf("[%s] cannot send local reply %d %s: %v", pluginName, status, code, err)
	}
}
