---
title: AI Stream Guard
keywords: [ AI Gateway, streaming, repetition, loop detection, timeout, stall ]
description: Detects anomalous streamed LLM output, such as degenerate repetition loops or a stalled engine, and cuts the stream
---

## Function Description

`ai-stream-guard` inspects streamed (SSE) OpenAI-format LLM responses as they pass through the gateway. When a configured detector fires, the plugin **cuts** the stream: the client receives the events up to the trigger, then a terminal chunk with a configurable `finish_reason` and `data: [DONE]`. The rest of the upstream response is dropped and the event is logged and counted.

Every detection cuts the stream; there is no observe-only mode. Enabling the plugin on a route is the switch.

Detectors in this version:

- **repetition**: the model keeps emitting the same group of up to `max_period` SSE chunks. With the defaults (`max_period: 1`) this is LiteLLM's "same chunk N times in a row" check (`REPEATED_STREAMING_CHUNK_LIMIT`), generalized to periods up to 128.
- **first_token_timeout**: no SSE data event has arrived `timeout_ms` after a streaming request went upstream (queue + prefill). Engines that hold their response headers until the first token exists (SGLang >= 0.5.10) are covered too: if no headers have come by the deadline, the client gets a `504`.
- **stall_timeout**: after the first data event, no further data event for `timeout_ms`: the engine stopped mid-answer.

The timeouts fire even though nothing arrives: the plugin checks open streams on a 500 ms tick. See [Timeouts](#timeouts).

## Running Attributes

Plugin execution phase: `Default Phase`
Plugin execution priority: `50`. Set both in the `WasmPlugin` resource; the plugin cannot enforce them. The priority must stay below `ai-proxy`'s `100`: on the response path the guard then sees the raw OpenAI stream from the upstream before `ai-proxy` converts it, and `/v1/messages` clients get the terminal chunk converted by `ai-proxy`.

## What Is Inspected

- Only responses with status `200`, `content-type: text/event-stream` and **no** `content-encoding` header. Everything else passes through untouched.
- Chat Completions chunks (`object: chat.completion.chunk`): `delta.content`, and `delta.reasoning` (or `delta.reasoning_content` when `reasoning` is empty).
- Completions chunks (`object: text_completion`): `text`.
- Chunks without text (role-only, tool calls, usage-only, finish chunks) are invisible: they neither count nor break a run.
- Each `choices[].index` has its own state, for indexes `0..15`. Higher indexes are not inspected.

## Configuration

| Name | Type | Requirement | Default | Description |
|---|---|---|---|---|
| `detectors` | array of object | Required | - | Detectors, evaluated in order for every chunk. Must not be empty |
| `cutoff` | object | Optional | - | What the client receives on a cut. Shared by all detectors |

`detectors[]` common fields:

| Name | Type | Requirement | Default | Description |
|---|---|---|---|---|
| `type` | string | Required | - | Detector type: `repetition`, `first_token_timeout` or `stall_timeout` |
| `name` | string | Optional | value of `type` | Unique name, used in logs and metrics |
| `action` | string | Optional | `cut` | Only `cut` in this version |

`repetition` fields:

| Name | Type | Requirement | Default | Description |
|---|---|---|---|---|
| `max_period` | int | Optional | `1` | Longest repeating group, in chunks, to detect. Every period from 1 to this value is checked. Range `1..128` |
| `min_repeated_chunks` | int | Optional | `512` | Fire when the repeating tail covers this many chunks, including the first occurrence of the group. Must be `>= 2 * max_period` |
| `fields` | array of string | Optional | `["content", "reasoning"]` | Which text fields are watched: `content`, `reasoning`, and `reasoning_content` (alias of `reasoning`) |

`first_token_timeout` and `stall_timeout` fields:

| Name | Type | Requirement | Default | Description |
|---|---|---|---|---|
| `timeout_ms` | int | Optional | `300000` (`first_token_timeout`), `600000` (`stall_timeout`) | Range `1000..3600000` |

At most one detector of each timeout type per config.

Unknown keys inside a `detectors[]` entry are rejected, so a typo cannot silently fall back to a default. An invalid global config fails the plugin start. An invalid rule is skipped and logged, so it cannot take the guard off other routes: its own routes keep the rule's last valid version in a gateway pod that had loaded it, or run unguarded in one that had not. If every rule is invalid and there is no global config, the plugin start still fails.

`cutoff` fields:

| Name | Type | Requirement | Default | Description |
|---|---|---|---|---|
| `finish_reason` | string | Optional | `content_filter` | `finish_reason` of the terminal chunk: `content_filter`, `length` or `stop` |
| `message` | string | Optional | `""` | If set, sent as one extra content (or `text`) chunk before the terminal chunk |

Rules (`_rules_`) inherit the global config: a rule that sets `detectors` replaces the whole list; a rule that sets `cutoff` overrides only the keys it names.

### How repetition is counted

For one choice, the detector keeps the last `max_period` text chunks (compared exactly by field and text) and fires when the last `min_repeated_chunks` chunks repeat a group of `p <= max_period` chunks. The smallest such `p` is reported.

- `max_period: 1, min_repeated_chunks: 512`: 512 identical chunks in a row.
- `max_period: 4, min_repeated_chunks: 512`: also `A B A B …` (p=2), `A B C A B C …` (p=3) and `A B C D …` (p=4), each covering 512 chunks.
- Whitespace and single-character chunks are **not** skipped: `\n` or `哈` repeated 512 times fires.

## Timeouts

- **Progress** is any complete SSE event that has a `data` field: text, role-only, tool calls, usage, `[DONE]`. SSE comments (`: keep-alive`, `: ping`) are **not** progress, so an engine that keeps sending keep-alives while stuck is still cut.
- **Where the clocks start.** With `first_token_timeout` configured, the plugin reads the request body (the wrapper holds the request until it is whole). A request with `"stream": true` is armed when its body has passed the plugin, on its way upstream. Any other request starts its clocks at the response headers, and only if the response is inspected (status `200`, `text/event-stream`, no `content-encoding`). Without `first_token_timeout` the body is not read and the clocks always start at the response headers.
- **Non-streaming requests are never timed.** They are not armed at the request, and their response is `application/json`, whose headers come with the finished body.
- The time from the request includes everything between this plugin and the engine: lower-priority plugins, connecting, and the engine's queue and prefill. The plugin sees the request after `ai-proxy` (see [Running Attributes](#running-attributes)), so a `/v1/messages` request is judged by its converted, OpenAI-form body.
- **Before any response headers** there is no stream to cut. If `first_token_timeout` fires then, the plugin answers with a local `504` and an OpenAI-style error body (see [What the Client Receives on a Cut](#what-the-client-receives-on-a-cut)), and the upstream request is cancelled. This is the case on engines that send `200` only together with the first token, such as SGLang >= 0.5.10. On engines that send `200` at once (vLLM), the headers come first and the deadline ends the stream with a terminal chunk instead. The clock is the same in both cases.
- When response headers arrive for an armed request, the clocks keep running from the request. If the response is not inspected (error status, JSON, encoded), the request is no longer timed.
- A streaming request whose backend ignores `"stream": true` and answers with one JSON body is timed until those headers arrive. If that takes longer than `first_token_timeout`, it gets the `504`.
- **Internal redirects (spillover):** a request replayed to another backend through an Envoy internal redirect (`custom_response`, as `higress-llm`'s spill does) is a new HTTP stream. The old one leaves the table, and the replay reads the body again and is armed afresh. So `first_token_timeout` restarts at each spill: every backend gets the full budget, and the client may wait up to one `timeout_ms` per pass.
- `first_token_timeout` only runs until the first data event; `stall_timeout` only from it on. They never overlap.
- Resolution is the 500 ms tick: a cut happens between `timeout_ms` and `timeout_ms + 500 ms` of silence.
- The upstream request is cancelled when the stream is cut, as for a repetition cut.
- With continuation-gateway in front of the engine, a `stall_timeout` below its stall recovery (`STALL_IDLE_TIMEOUT_SECONDS`) plus one time-to-first-token cuts the stream before it can be recovered. Choose the values together.
- Requires a wasm-go build whose HTTP context exposes `ContextID()` (this plugin pins one with a `replace` in `go.mod`). Without it the timeouts do not run and `stream_guard_bypass: no_context_id` is recorded; repetition still runs.

## What the Client Receives on a Cut

```
data: …events up to and including the one that triggered…

data: {"id":"chatcmpl-123","object":"chat.completion.chunk","created":1763520000,"model":"qwen3","choices":[{"index":0,"delta":{},"finish_reason":"content_filter"}]}

data: [DONE]

```

- One terminal chunk per choice that has not finished yet. `id`, `object`, `created` and `model` are copied from the last upstream chunk.
- A `first_token_timeout` before any response headers is a local reply, not a cut: status `504`, `content-type: application/json`, body `{"error":{"message":"ai-stream-guard: no first data event for <gap>ms","type":"server_error","param":null,"code":"<detector name>"}}`. Envoy's response code details read `via_wasm::<plugin name>::ai_stream_guard.<detector name>`. `ai-proxy` does not convert it, so `/v1/messages` clients get the same OpenAI-style body.
- A cut before any chunk arrived (`first_token_timeout`) has nothing to copy: choice 0 is opened with the role-only chunk an engine would have sent first (`delta: {"role":"assistant","content":""}`; chat only), then finished. `id` and `model` are empty, `created` is `0`, and `object` follows the request path (`/completions` → `text_completion`). The role chunk lets `ai-proxy` start an Anthropic answer (`message_start`) before ending it.
- **No usage chunk** is sent, and the gateway does not make one up. The log records `stream_guard_usage_missing: true`.
- Anthropic (`/v1/messages`) clients see `stop_reason: "content_filter"` after `ai-proxy`'s conversion. This is not a standard Anthropic value.
- **Known issue:** after a cut, `ai-proxy`'s Anthropic conversion emits `message_delta` **without a `usage` object** (no usage chunk reached it). The Anthropic TypeScript SDK's `MessageStream` reads `event.usage.output_tokens` and throws `Cannot read properties of undefined (reading 'output_tokens')`, so a cut stream surfaces as an error in such clients. OpenAI-protocol clients are not affected.

## Observability

Log attributes (written into `ai_log`) on a cut:

| Attribute | Meaning |
|---|---|
| `stream_guard_detector` | Detector `name` |
| `stream_guard_action` | `cut` |
| `stream_guard_choice` | Choice index that triggered (repetition only) |
| `stream_guard_period` | Period of the repeating group, in chunks |
| `stream_guard_repeats` | Repeating tail length / period |
| `stream_guard_tail_chunks` | Repeating tail length, in chunks |
| `stream_guard_chunks_seen` | Text chunks seen for that choice |
| `stream_guard_sample` | The repeating group (up to 64 bytes per chunk, 256 bytes total) |
| `stream_guard_gap_ms` | Timeouts: silence when the cut happened, in ms |
| `stream_guard_timeout_ms` | Timeouts: the configured `timeout_ms` |
| `stream_guard_data_events` | Timeouts: data events seen before the cut (`0` for `first_token_timeout`) |
| `stream_guard_status` | `504` when `first_token_timeout` fired before any response headers (local reply); absent for a cut |
| `stream_guard_inject_failed` | `true` if Envoy refused the cut's final write. From the tick, the ending then waits for the upstream's next chunk; inside a body callback, it replaces that chunk but the stream stays open until the upstream ends. Either way the client may wait until the gateway idle timeout |
| `stream_guard_usage_missing` | Always `true` on a cut |

When the guard stands aside, `stream_guard_bypass` records the first reason: `encoded`, `oversize_event` (an SSE event over 1 MiB; inspection stops for the rest of the stream), `too_many_choices`, `parse_error` (that event is skipped; inspection continues) or `no_context_id` (timeouts unavailable, see [Timeouts](#timeouts)). An oversize event also stops the timeouts for that stream, since progress can no longer be seen.

Counters:

```
route.<route>.upstream.<cluster>.model.<model>.detector.<name>.metric.stream_guard_cutoff
route.<route>.upstream.<cluster>.model.<model>.reason.<reason>.metric.stream_guard_bypass
route.<route>.upstream.<cluster>.model.<model>.detector.<name>.metric.stream_guard_inject_failed
```

`stream_guard_inject_failed` is expected to stay at zero; alert on any increase.

`<model>` is taken from the stream's chunks, so a `first_token_timeout` cut (no chunk yet) counts under model `-`: group alerts by `<route>`, which on a per-model route identifies the model. A `first_token_timeout` 504 counts in the same `stream_guard_cutoff` counter as a cut, so one alert covers both engine styles. The 504 also shows up in Envoy's own `5xx` counters and in the access log as response code `504`.

Each cut also writes one `warn` log line with the detector, the reason and the detector's attributes.

## Configuration Examples

LiteLLM-style check, 512 identical chunks:

```yaml
detectors:
  - type: repetition
```

Strict on short loops, lenient on long ones:

```yaml
detectors:
  - {name: rep-short, type: repetition, max_period: 4,   min_repeated_chunks: 512}
  - {name: rep-long,  type: repetition, max_period: 128, min_repeated_chunks: 2048}
```

Repetition plus both timeouts (the defaults written out):

```yaml
detectors:
  - type: repetition
  - type: first_token_timeout
    timeout_ms: 300000
  - type: stall_timeout
    timeout_ms: 600000
```

Watch content only and show a marker:

```yaml
detectors:
  - {type: repetition, max_period: 16, fields: [content]}
cutoff:
  finish_reason: length
  message: "\n\n[output stopped: repetition detected]"
```

## Limitations

- Detection works on chunk boundaries. Loops longer than `max_period` chunks, and near-repeats (incrementing numbers, small wording changes), are not detected.
- When the upstream merges deltas under load (vLLM does when its API server falls behind), chunk boundaries become irregular and detection may be late or missed. This never causes a false positive.
- With `n > 1`, one looping choice cuts the whole stream.
- Text the client has already received cannot be taken back.
- Timeouts: open streams are tracked per gateway worker VM. A stream stays watched across a plugin config update as long as its VM survives; if the gateway replaces the VM, streams it was serving are not timed any more (they fail open, and the gateway's idle timeout still applies).
