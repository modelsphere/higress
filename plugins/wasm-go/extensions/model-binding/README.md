---
title: Model Binding
keywords: [ AI Gateway, model alias, per-consumer routing ]
description: Resolves, per caller, which target a model name means, and sends the request to that target's route
---

## Function Description

`model-binding` lets the same model name mean different things to different callers:

- **a name per caller:** tenant-a calls a service `qwen3.5-35b`, tenant-b calls the same service `qwen-3.5-35b-a3b`;
- **a target per caller under one name:** tenant-a's `qwen` goes to a fast deployment, tenant-b's `qwen` to a slower one.

It runs on a **name route**: a route matched by the model name alone. That route's `key-auth` rule has already decided who may use the name and written the caller into `X-Mse-Consumer`. The plugin's rule for the route maps each consumer to a **target**:

1. it looks the consumer up in the rule's `bindings`;
2. it puts the target into `x-higress-llm-fleet`;
3. it moves `x-higress-llm-model` to `x-higress-requested-model`, so the name route no longer matches.

Changing request headers clears Envoy's route cache, so the request is routed again, onto the **target route**: a route that matches `x-higress-llm-fleet: <target>`. Every later filter (`ai-statistics`, `ai-proxy`, `ai-backend-router`, …) then runs with the target route's rules, exactly as for a request that matched that route directly.

There is no fallback. A consumer missing from the table gets `403 model_not_bound`, and a request without `X-Mse-Consumer` gets `401 no_consumer`.

```
model-router (900)   body.model → x-higress-llm-model           → name route "qwen"
key-auth     (310)   may this key use "qwen"? → X-Mse-Consumer
model-binding(300)   tenant-a → llm-route/qwen-fast              → target route
ai-proxy, ai-backend-router, … run with the target route's rules
```

## Running Attributes

Plugin execution phase: `AUTHN`
Plugin execution priority: `300`. It must run **after** `key-auth` (310), whose consumer it reads, and before every plugin whose rules should come from the target route.

## Configuration

| Name | Type | Required | Description |
|---|---|---|---|
| `bindings` | object | yes | Consumer name (as key-auth writes it into `X-Mse-Consumer`) → target (the value put into `x-higress-llm-fleet`). `{}` binds nothing: the plugin then leaves every request alone. |

Consumer names and targets are 1–256 visible ASCII characters without spaces. Unknown fields and a consumer listed twice are rejected. An invalid rule is skipped on its own routes; the rest of the plugin keeps working.

**Global config: always `{"bindings": {}}`.** The plugin binds only in per-route rules. It still needs a global config it can load: with no global config and no rules, the plugin fails to start, and on a gateway a plugin that fails to load stalls config updates for every plugin.

Example (as a `WasmPlugin`):

```yaml
spec:
  phase: AUTHN
  priority: 300
  failStrategy: FAIL_CLOSE
  defaultConfig:
    bindings: {}
  matchRules:
  - ingress: [llm-route/llm-name-qwen]
    config:
      bindings:
        tenant-a: llm-route/qwen-fast
        tenant-b: llm-route/qwen-slow
```

## Gateway setup

The plugin only chooses among targets the caller was already allowed to reach under that name. Its safety rests on five things outside it:

1. **Strip client copies of `x-mse-consumer` and `x-higress-llm-fleet` ahead of the wasm chain**, on every request (for example an `envoy.filters.http.header_mutation` filter inserted first). Without the strip, a client can send the target header and match a target route directly.
2. **Each target route has its own `key-auth` rule** allowing the consumers bound to it. With the strip in place this is a second gate; without it, it's the only one.
3. **Don't put a name route in the gateway's own namespace.** Higress names the routes of Ingresses in its system namespace without the namespace, so a `matchRules` entry `higress-system/<name>` never matches them: the route would run with neither key-auth's rule nor this plugin's.
4. **The name route must not lead anywhere useful.** Point it at a backend with no endpoints. A request that stays there was never resolved and has no target rules, so `ai-proxy` doesn't swap the caller's key: sent on to an engine, it would arrive with the caller's own credential.
5. **`failStrategy: FAIL_CLOSE`**, for the same reason.

The target routes need `ai-proxy`'s `modelMapping` (for example `{"*": "<served model>"}`) when the name the caller sends isn't the name the engine serves. `ai-backend-router` looks the request up by the mapped name.

## Observability

- `ai_log` attributes: `model_binding_name` (the name the caller sent) and `model_binding_target`.
- The request header `x-higress-requested-model` carries the caller's name to the upstream and the access log. Any client copy is replaced or removed.
- Metrics, with no consumer or model name in them: `model_binding.result.<resolved|not_bound|no_consumer|failed>.requests_total`.
- Local replies carry `x-higress-model-binding: <code>` and an OpenAI-style error body.
- Local replies: `401 no_consumer`, `403 model_not_bound`, and `500 binding_failed` when a header change fails after the consumer resolved (setting the target, removing the model header, or setting or removing `x-higress-requested-model`). A half-rewritten request is never passed on, and it counts as `failed`, not `resolved`.

## Things to know

- A spilled request (`ai-backend-router` + `custom_response`) runs the whole chain again: it is authenticated and bound again, and lands on the same target.
- `model-mapper` reads `x-higress-llm-model`. On a name route the plugin removes it, so `model-mapper` must not rely on it after this plugin.
