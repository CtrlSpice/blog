+++
date = '2026-12-30T12:00:00-07:00'
draft = true
hideCTA = true
title = "Keep the LLM's Paws Off the Datapoints"
description = "Shipping an MCP server and inline MCP App in otel-desktop-viewer"
summary = "Shipping an MCP server and inline MCP App in otel-desktop-viewer"
homePreview = "With v0.11.1, otel-desktop-viewer ships a built-in Model Context Protocol (MCP) server and an inline MCP App that renders interactive telemetry charts right inside chat without passing a single datapoint through the model. Against Grafana's MCP server on o11y-bench's own runner across 36 matched model pairs with no SKILL.md, pass rates tied while every pair used 50% to 79% fewer tokens."
tags = ['OpenTelemetry', 'otel', 'otel-desktop-viewer', 'duckdb', 'mcp', 'mcp-apps', 'apache-arrow', 'evals', 'o11y-bench', 'grafana']
author = 'Mila Ardath'
[cover]
  image = "/images/evals-o11y-bench/cover.png"
  alt = "Placeholder cover until final MCP App + v10 Pareto media batch is captured."
  hiddenInSingle = true
  hiddenInList = false
+++

<!--
Alternate title + summary pairs to choose from over coffee:
- Option A (current): title = "Keep the LLM's Paws Off the Datapoints" / summary = "Shipping an MCP server and inline MCP App in otel-desktop-viewer"
- Option B: title = "An Observability MCP Server Without the Context Bloat" / summary = "(inline charts in chat, 10 DuckDB tools, and 36 runs on Grafana's benchmark)"
- Option C: title = "Graphs in Chat, Tables for Agents" / summary = "Building the MCP server and inline MCP App in otel-desktop-viewer v0.11.1"

Spine status:
- Cold-reader intro and 36-run score-tabs table + blue-flag Lulu are rendered live so you can click through all 18 model families and 3 scoring tabs at http://localhost:13141/mcp-o11y-bench/.
- Body sections are left as concise bullets per post-spine so we can unbullet one section at a time before capturing the [VISUAL:] batch.
-->

[`otel-desktop-viewer`](https://github.com/CtrlSpice/otel-desktop-viewer) is a single local binary backed by DuckDB for inspecting OpenTelemetry traces, metrics, logs, and agent evaluations on your laptop.
With [v0.11.1](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.11.1), it now ships a built-in Model Context Protocol (MCP) server for coding agents, plus an inline MCP App that renders interactive telemetry charts right inside your chat window.

Debugging a broken service in chat usually sticks you with one of two bad trades: scrolling past walls of pasted text trying to picture a 20-span retry cascade, or waiting while a language model burns thousands of output tokens writing inline chart JSON by hand (and occasionally inventing a bar height).
Most MCP servers also ship one static tool list, handing headless agents sprawling schemas full of UI helpers they cannot render.

`otel-desktop-viewer` avoids both traps by keeping the model's paws off the datapoints.
The model passes a short pointer like a `traceId` or `metricRef`, and DuckDB streams binary [Apache Arrow](https://arrow.apache.org/) frames, compact columnar tables built for zero-copy reads, straight into the inline chat view:

[VISUAL: Chat window investigating the o11y-bench checkout cache-lag incident, showing the 10-line draw_telemetry call and an interactive trace waterfall + latency heatmap rendered inline on a transparent Madoromi surface]

Last week in [Introducing Evals in otel-desktop-viewer](/evals-o11y-bench/), I promised to test this MCP server on Grafana's open-source [o11y-bench](https://github.com/grafana/o11y-bench), a benchmark of simulated microservice incidents.
I plugged `otel-desktop-viewer` directly into Grafana's own Python runner across 36 matched model pairs with no `bash` and no `SKILL.md` instruction file.
Against Grafana's MCP server, pass rates tied (`83.5%` vs `83.6%`) while every single pair used 50% to 79% fewer tokens.

## Charts in chat, zero datapoints through the model

- Lead with what you see and do in an MCP Apps chat client (like Claude Desktop, Cursor, or VS Code): ask why checkout slowed down, read a short plain-text answer, and inspect a live interactive trace waterfall, metric latency heatmap, or service dependency map rendered inline on a transparent surface that matches your light or dark theme.
- Show the exact `draw_telemetry` call and its compact one-line text acknowledgement before explaining the plumbing, so the reader sees that zero timestamp arrays or bucket counts cross the model's context:

```json
{
  "version": 1,
  "title": "Checkout retry cascade",
  "blocks": [
    {
      "kind": "trace_waterfall",
      "ref": {
        "traceId": "d3968e161942dfcfb46eb31405e6bdcb",
        "includeLogs": true
      },
      "overlay": {
        "highlightSpanIds": ["7c91e4a02b18f304"]
      }
    }
  ]
}
```

- Walk through how those four telemetry views and three evaluation views render (linking the [MCP plugin skill](https://github.com/CtrlSpice/otel-desktop-viewer/blob/main/plugins/otel-desktop-viewer/skills/otel/SKILL.md) for the full `draw_telemetry` block spec): the Go server validates the pointer spec, queries DuckDB directly, returns a one-line summary to the model, and streams binary Apache Arrow frames into the single-file Svelte MCP App (`mcp-app.html`), spilling larger payloads to an in-memory Arrow frame cache on demand.
- Highlight zero-token interactive drill-down and context attachment: clicking a span in the waterfall or a trial in an evaluation tree calls four app-only MCP tools (`inspect_span`, `inspect_eval_case`, `inspect_eval_step`, and `fetch_arrow_frame`, marked `visibility: ["app"]`) straight from the widget to DuckDB without listing those helpers in the model's prompt or spending LLM tokens, and clicking Attach drops that span or trial right back into the chat context.
- [VISUAL: Short silent 1440x900 MP4 clicking a highlighted retry span inside an inline draw_telemetry waterfall in chat, opening span attributes and correlated logs with zero extra LLM turn, and attaching the span to the next prompt]

## Making the UI disappear when nobody has a screen

- Lead with zero-babysitting startup and what a headless agent sees: `otel-desktop-viewer mcp` over stdio attaches to a matching local viewer (or quietly starts one in the background without popping a window), alongside Streamable HTTP at `http://localhost:8000/mcp`, and a terminal agent calling `tools/list` receives zero UI tools.
- Drop the one-line receipt behind capability negotiation: before gating on `io.modelcontextprotocol/ui` (the MCP Apps client capability flag), headless agents tried calling `draw_telemetry` 85 times (`37` failed).
- Filtering out `draw_telemetry`, its four app-only click helpers, both UI resources (`canvas.html` and `otel://ir-guide`), and UI prompt instructions in a 40-line middleware dropped leaked UI calls to `0` across all `11,016` trials that followed.
- Show the complete 10-tool headless surface (`~1,250` schema tokens total) in one compact table so readers do not have to piece tool names together in their heads:

| Signal | Search or overview | Inspect or query |
| --- | --- | --- |
| Discovery | `discover_telemetry` | Service list, topology, and attribute keys |
| Traces | `search_traces` | `get_trace` |
| Logs | `search_logs` | `get_log` |
| Metrics | `search_metrics` | `get_metric` |
| Evals | `search_evals` | `get_eval` |
| Last-mile SQL | `query_telemetry` | Read-only DuckDB `SELECT` |

- Give the data-anchored time window its own beat: default 1-hour searches anchor to the latest stored timestamp instead of wall-clock `NOW()`, so replaying a week-old incident capture returns telemetry on the first call without timestamp guessing.

## Let DuckDB do the counter math (and answer the doorbell)

- Show a real cross-service `get_metric` summary output first (with `FLEET TOTAL`, reset-safe counter rates, and histogram percentiles already computed), before explaining why handing models raw SQL alone went sideways.
- Give the quick receipt against an earlier two-tool build that exposed only `discover_telemetry` and `query_telemetry`: models opened `otel://guide` (the built-in SQL reference resource) twice across `2,418` queries, summed raw cumulative counters instead of counter increases, and wrote a five-subquery quantile calculation that invented `top_bound * 2` (`20 s`) for Prometheus's unbounded `+Inf` catch-all bucket.
- Keep only the two guardrail stories that are either load-bearing or genuinely funny:
  - Put the column models want first: on the cluster memory task (`query-memory-usage`), placing `FLEET TOTAL` (`521.4 MB`) ahead of the per-service average (`104.3 MB`) in cross-service gauge tables stopped Claude Haiku 5.5 and GLM 5.3 from reporting a single service's average as total cluster memory.
  - Answer the doorbell instead of arguing: I keep a smaller open-weight model, Gemma 4 31B, in the suite because smaller models trip over rough tool feedback first.
  - When Gemma forgot to pass a metric name to `get_metric`, returning a strict validation error caused one trial to ring bare `get_metric` `1,072` times in a row.
  - Making bare `get_metric` fall back to `search_metrics` cut Gemma's empty-call errors from `5,362` to `4` and dropped that run's cost from $13.23 to $2.70.
- [VISUAL: Side-by-side otel-desktop-viewer Evals step barcode comparing Gemma 4 31B's 1,072-call bare get_metric doorbell loop against the 15-step search fallback run]

## Thirty-six runs on equal machinery

- Bridge cleanly from [Introducing Evals in otel-desktop-viewer](/evals-o11y-bench/) without re-explaining the whole benchmark: `o11y-bench` pairs simulated microservice incidents with 51 shared telemetry debugging tasks run 3 times each (`k = 3`), scored on single-attempt pass rate (`Pass@1`) and 3-for-3 task consistency (`Pass^3`).
- State the fairness upgrade up front: last time, `otel-desktop-viewer` ran through OpenCode with `bash` and a 68-line `SKILL.md` while Grafana's MCP server (`mcp-grafana`) ran on `o11y-bench`'s minimal Python and LiteLLM loop (`agent_runner.py`).
- This time I ditched OpenCode, `bash`, and `SKILL.md` and plugged `http://localhost:8000/mcp` directly into Grafana's own `agent_runner.py` (`50`-step cap, parallel 9-line `487`-byte system prompt) across all 36 matched model and reasoning-effort pairs (`5,508` trials per stack, `11,016` total).
- Frame why the table has three tabs (`Clean-45`, `Reconciled-51`, and `Stock-51`) before the callout: Grafana's stack queries Prometheus and Tempo, which extrapolate scrape rates and bin raw span durations into histogram buckets at query time, while `otel-desktop-viewer` computes exact numbers from local DuckDB tables.
- Lead with the headline takeaway right above the table: across all 36 matched pairs on `Clean-45`, `Pass@1` tied at `83.5%` vs `83.6%` (`Pass^3` `70.6%` vs `70.7%`), while `otel-desktop-viewer` used fewer tokens on all `36` of `36` pairs (`101.8k` vs `281.3k` mean, `-65.0%` per-pair mean), finished faster on `31` of `36` pairs (`50.7 s` vs `84.1 s` mean, `-30.3%`), and hit `4.1x` fewer crashes and timeouts across all `5,508` trials per stack (`16` vs `66`).

{{< lulu-note title="Quick recap: Clean-45, Reconciled-51, Stock-51, Pass@1, and Pass^3" pose="happy" side="right" collapsible=true >}}
- **Clean-45:** The 45 tasks where raw DuckDB math and Prometheus or Tempo targets agreed when I froze the split in the first post.
- **Reconciled-51:** All 51 tasks, crediting an `otel-desktop-viewer` attempt when it matched the exact raw telemetry number within 1.5% and passed every other rubric check (Grafana keeps its native scores).
- **Stock-51:** All 51 tasks graded against `o11y-bench`'s unmodified targets.
- **Pass@1 and Pass^3:** `Pass@1` is the share of individual attempts that pass; `Pass^3` is the share of tasks that pass all 3 attempts without flaking or timing out.
{{< /lulu-note >}}

[VISUAL: otel-desktop-viewer Evals Pareto scatter (Pass^3 vs Tokens on a log scale) across all 72 imported runs in v10-vs-grafana.duckdb, plus inline draw_telemetry eval_pareto equivalence]

{{< score-tabs id="v10-twins-comparison" label="Equal-machinery 36-run model pair comparison across scoring views" paired=true effortMode="pair" effortDefaults="GPT-6.1 Sol:low,DeepSeek V4.1 Flash:max,Claude Haiku 5.5:high,GPT-6 Luna:xhigh,GLM 5.3:high,MiniMax M3.1 Flash:low,Qwen 3.8 27B:high,Qwen 3.6 35B-A3B:low,Gemma 4 31B:low" topLabel="otel-desktop-viewer" bottomLabel="Grafana" >}}
{{< score-tab label="Clean-45" >}}
| Model | Stack | Pass@1 | Pass^3 | Tokens / trial |
| --- | --- | ---: | ---: | ---: |
| Claude Opus 5.5@medium | otel-desktop-viewer | 98.5% | 95.6% | `-76%` 59.1k |
| Claude Opus 5.5@medium | Grafana | 97.0% | 95.6% | 251.4k |
| GPT-6.1 Sol@xhigh | otel-desktop-viewer | 94.1% | 86.7% | `-65%` 46.8k |
| GPT-6.1 Sol@xhigh | Grafana | 95.6% | 91.1% | 133.6k |
| GPT-6.1 Sol@high | otel-desktop-viewer | 96.3% | 93.3% | `-70%` 37.6k |
| GPT-6.1 Sol@high | Grafana | 94.8% | 93.3% | 125.8k |
| GPT-6.1 Sol@medium | otel-desktop-viewer | 94.1% | 82.2% | `-73%` 29.3k |
| GPT-6.1 Sol@medium | Grafana | 97.0% | 93.3% | 110.1k |
| GPT-6.1 Sol@low | otel-desktop-viewer | 97.0% | 93.3% | `-76%` 23.2k |
| GPT-6.1 Sol@low | Grafana | 95.6% | 88.9% | 97.3k |
| DeepSeek V4.1 Flash@max | otel-desktop-viewer | 96.3% | 88.9% | `-72%` 294.1k |
| DeepSeek V4.1 Flash@max | Grafana | 89.6% | 86.7% | 1,047.2k |
| DeepSeek V4.1 Flash@high | otel-desktop-viewer | 92.6% | 86.7% | `-58%` 166.8k |
| DeepSeek V4.1 Flash@high | Grafana | 85.2% | 77.8% | 397.7k |
| DeepSeek V4.1 Flash@low | otel-desktop-viewer | 92.6% | 84.4% | `-68%` 116.1k |
| DeepSeek V4.1 Flash@low | Grafana | 93.3% | 88.9% | 368.2k |
| DeepSeek V4.1 Flash@none | otel-desktop-viewer | 83.0% | 71.1% | `-72%` 83.3k |
| DeepSeek V4.1 Flash@none | Grafana | 73.3% | 57.8% | 295.0k |
| Mistral Large 4.0@high | otel-desktop-viewer | 94.8% | 86.7% | `-60%` 124.5k |
| Mistral Large 4.0@high | Grafana | 96.3% | 93.3% | 311.9k |
| Claude Sonnet 5.5@high | otel-desktop-viewer | 94.1% | 86.7% | `-75%` 52.3k |
| Claude Sonnet 5.5@high | Grafana | 97.0% | 93.3% | 210.3k |
| Qwen 3.8 Max@medium | otel-desktop-viewer | 92.6% | 80.0% | `-77%` 69.9k |
| Qwen 3.8 Max@medium | Grafana | 92.6% | 80.0% | 303.3k |
| Claude Haiku 5.5@xhigh | otel-desktop-viewer | 84.4% | 73.3% | `-52%` 221.3k |
| Claude Haiku 5.5@xhigh | Grafana | 97.0% | 91.1% | 460.8k |
| Claude Haiku 5.5@high | otel-desktop-viewer | 91.9% | 84.4% | `-57%` 127.2k |
| Claude Haiku 5.5@high | Grafana | 93.3% | 84.4% | 298.4k |
| Claude Haiku 5.5@medium | otel-desktop-viewer | 83.7% | 71.1% | `-72%` 64.2k |
| Claude Haiku 5.5@medium | Grafana | 91.9% | 77.8% | 225.5k |
| Claude Haiku 5.5@low | otel-desktop-viewer | 90.4% | 77.8% | `-76%` 48.0k |
| Claude Haiku 5.5@low | Grafana | 87.4% | 68.9% | 198.5k |
| Muse Spark Open@low | otel-desktop-viewer | 89.6% | 75.6% | `-68%` 65.2k |
| Muse Spark Open@low | Grafana | 84.4% | 66.7% | 205.4k |
| GPT-6 Luna@xhigh | otel-desktop-viewer | 88.1% | 80.0% | `-58%` 81.0k |
| GPT-6 Luna@xhigh | Grafana | 89.6% | 86.7% | 193.2k |
| GPT-6 Luna@high | otel-desktop-viewer | 85.9% | 73.3% | `-57%` 65.1k |
| GPT-6 Luna@high | Grafana | 88.9% | 75.6% | 151.9k |
| GPT-6 Luna@medium | otel-desktop-viewer | 88.9% | 75.6% | `-65%` 51.2k |
| GPT-6 Luna@medium | Grafana | 87.4% | 73.3% | 144.8k |
| GPT-6 Luna@low | otel-desktop-viewer | 65.9% | 42.2% | `-62%` 40.8k |
| GPT-6 Luna@low | Grafana | 77.0% | 53.3% | 108.4k |
| GPT-6 Luna@none | otel-desktop-viewer | 77.0% | 57.8% | `-71%` 90.7k |
| GPT-6 Luna@none | Grafana | 73.3% | 46.7% | 313.6k |
| GLM 5.3@high | otel-desktop-viewer | 88.1% | 77.8% | `-50%` 109.1k |
| GLM 5.3@high | Grafana | 92.6% | 80.0% | 217.3k |
| GLM 5.3@low | otel-desktop-viewer | 82.2% | 62.2% | `-54%` 74.3k |
| GLM 5.3@low | Grafana | 84.4% | 66.7% | 163.0k |
| MiniMax M3.1 Flash@high | otel-desktop-viewer | 88.1% | 77.8% | `-56%` 365.6k |
| MiniMax M3.1 Flash@high | Grafana | 85.9% | 73.3% | 834.2k |
| MiniMax M3.1 Flash@low | otel-desktop-viewer | 88.1% | 80.0% | `-55%` 215.6k |
| MiniMax M3.1 Flash@low | Grafana | 79.3% | 57.8% | 475.5k |
| Qwen 3.8 27B@high | otel-desktop-viewer | 83.7% | 64.4% | `-65%` 140.9k |
| Qwen 3.8 27B@high | Grafana | 83.0% | 64.4% | 400.6k |
| Qwen 3.8 27B@low | otel-desktop-viewer | 83.7% | 66.7% | `-63%` 121.6k |
| Qwen 3.8 27B@low | Grafana | 85.9% | 68.9% | 324.5k |
| Kimi K3@low | otel-desktop-viewer | 80.7% | 62.2% | `-65%` 47.1k |
| Kimi K3@low | Grafana | 86.7% | 71.1% | 132.7k |
| GPT-5.6 Luna@low | otel-desktop-viewer | 79.3% | 57.8% | `-72%` 27.8k |
| GPT-5.6 Luna@low | Grafana | 82.2% | 66.7% | 100.2k |
| GPT-5.4 Mini@low | otel-desktop-viewer | 77.8% | 57.8% | `-79%` 28.2k |
| GPT-5.4 Mini@low | Grafana | 75.6% | 55.6% | 136.8k |
| Qwen 3.6 35B-A3B@high | otel-desktop-viewer | 68.1% | 46.7% | `-53%` 159.7k |
| Qwen 3.6 35B-A3B@high | Grafana | 60.7% | 40.0% | 342.8k |
| Qwen 3.6 35B-A3B@low | otel-desktop-viewer | 68.1% | 46.7% | `-51%` 188.4k |
| Qwen 3.6 35B-A3B@low | Grafana | 54.8% | 26.7% | 385.5k |
| Gemma 4 31B@high | otel-desktop-viewer | 65.9% | 42.2% | `-57%` 108.7k |
| Gemma 4 31B@high | Grafana | 68.9% | 46.7% | 252.7k |
| Gemma 4 31B@low | otel-desktop-viewer | 64.4% | 51.1% | `-64%` 102.5k |
| Gemma 4 31B@low | Grafana | 73.3% | 57.8% | 281.5k |
| GPT-5.4 Nano@none | otel-desktop-viewer | 16.3% | 2.2% | `-68%` 40.5k |
| GPT-5.4 Nano@none | Grafana | 17.0% | 4.4% | 126.4k |
{{< /score-tab >}}
{{< score-tab label="Reconciled-51" >}}
| Model | Stack | 51-task Pass^3 | Tokens / trial |
| --- | --- | ---: | ---: |
| Claude Opus 5.5@medium | otel-desktop-viewer | 92.2% | `-77%` 56.6k |
| Claude Opus 5.5@medium | Grafana | 96.1% | 246.8k |
| GPT-6.1 Sol@xhigh | otel-desktop-viewer | 86.3% | `-66%` 44.5k |
| GPT-6.1 Sol@xhigh | Grafana | 88.2% | 129.2k |
| GPT-6.1 Sol@high | otel-desktop-viewer | 92.2% | `-71%` 35.5k |
| GPT-6.1 Sol@high | Grafana | 90.2% | 122.2k |
| GPT-6.1 Sol@medium | otel-desktop-viewer | 84.3% | `-74%` 27.9k |
| GPT-6.1 Sol@medium | Grafana | 90.2% | 108.0k |
| GPT-6.1 Sol@low | otel-desktop-viewer | 92.2% | `-77%` 22.4k |
| GPT-6.1 Sol@low | Grafana | 86.3% | 95.9k |
| DeepSeek V4.1 Flash@max | otel-desktop-viewer | 82.4% | `-72%` 277.0k |
| DeepSeek V4.1 Flash@max | Grafana | 82.4% | 999.7k |
| DeepSeek V4.1 Flash@high | otel-desktop-viewer | 82.4% | `-57%` 165.0k |
| DeepSeek V4.1 Flash@high | Grafana | 76.5% | 387.4k |
| DeepSeek V4.1 Flash@low | otel-desktop-viewer | 78.4% | `-68%` 111.6k |
| DeepSeek V4.1 Flash@low | Grafana | 82.4% | 351.4k |
| DeepSeek V4.1 Flash@none | otel-desktop-viewer | 66.7% | `-72%` 82.0k |
| DeepSeek V4.1 Flash@none | Grafana | 56.9% | 295.4k |
| Mistral Large 4.0@high | otel-desktop-viewer | 82.4% | `-61%` 122.7k |
| Mistral Large 4.0@high | Grafana | 88.2% | 311.8k |
| Claude Sonnet 5.5@high | otel-desktop-viewer | 80.4% | `-76%` 50.1k |
| Claude Sonnet 5.5@high | Grafana | 88.2% | 206.2k |
| Qwen 3.8 Max@medium | otel-desktop-viewer | 74.5% | `-77%` 69.7k |
| Qwen 3.8 Max@medium | Grafana | 74.5% | 299.2k |
| Claude Haiku 5.5@xhigh | otel-desktop-viewer | 68.6% | `-54%` 207.2k |
| Claude Haiku 5.5@xhigh | Grafana | 86.3% | 448.3k |
| Claude Haiku 5.5@high | otel-desktop-viewer | 80.4% | `-59%` 120.9k |
| Claude Haiku 5.5@high | Grafana | 86.3% | 291.3k |
| Claude Haiku 5.5@medium | otel-desktop-viewer | 64.7% | `-73%` 61.5k |
| Claude Haiku 5.5@medium | Grafana | 78.4% | 225.7k |
| Claude Haiku 5.5@low | otel-desktop-viewer | 70.6% | `-76%` 47.3k |
| Claude Haiku 5.5@low | Grafana | 68.6% | 197.8k |
| Muse Spark Open@low | otel-desktop-viewer | 66.7% | `-68%` 65.0k |
| Muse Spark Open@low | Grafana | 64.7% | 203.0k |
| GPT-6 Luna@xhigh | otel-desktop-viewer | 76.5% | `-56%` 81.4k |
| GPT-6 Luna@xhigh | Grafana | 84.3% | 185.9k |
| GPT-6 Luna@high | otel-desktop-viewer | 70.6% | `-58%` 63.2k |
| GPT-6 Luna@high | Grafana | 76.5% | 148.7k |
| GPT-6 Luna@medium | otel-desktop-viewer | 68.6% | `-65%` 50.1k |
| GPT-6 Luna@medium | Grafana | 72.5% | 142.2k |
| GPT-6 Luna@low | otel-desktop-viewer | 39.2% | `-63%` 39.8k |
| GPT-6 Luna@low | Grafana | 52.9% | 108.1k |
| GPT-6 Luna@none | otel-desktop-viewer | 56.9% | `-68%` 94.4k |
| GPT-6 Luna@none | Grafana | 45.1% | 294.3k |
| GLM 5.3@high | otel-desktop-viewer | 72.5% | `-51%` 105.3k |
| GLM 5.3@high | Grafana | 78.4% | 215.9k |
| GLM 5.3@low | otel-desktop-viewer | 58.8% | `-55%` 72.7k |
| GLM 5.3@low | Grafana | 64.7% | 160.8k |
| MiniMax M3.1 Flash@high | otel-desktop-viewer | 72.5% | `-57%` 351.7k |
| MiniMax M3.1 Flash@high | Grafana | 66.7% | 820.5k |
| MiniMax M3.1 Flash@low | otel-desktop-viewer | 72.5% | `-56%` 206.2k |
| MiniMax M3.1 Flash@low | Grafana | 52.9% | 472.1k |
| Qwen 3.8 27B@high | otel-desktop-viewer | 58.8% | `-65%` 134.1k |
| Qwen 3.8 27B@high | Grafana | 60.8% | 384.9k |
| Qwen 3.8 27B@low | otel-desktop-viewer | 62.7% | `-62%` 118.6k |
| Qwen 3.8 27B@low | Grafana | 66.7% | 313.3k |
| Kimi K3@low | otel-desktop-viewer | 58.8% | `-64%` 47.0k |
| Kimi K3@low | Grafana | 66.7% | 132.1k |
| GPT-5.6 Luna@low | otel-desktop-viewer | 54.9% | `-72%` 28.1k |
| GPT-5.6 Luna@low | Grafana | 64.7% | 101.4k |
| GPT-5.4 Mini@low | otel-desktop-viewer | 51.0% | `-79%` 28.6k |
| GPT-5.4 Mini@low | Grafana | 52.9% | 134.0k |
| Qwen 3.6 35B-A3B@high | otel-desktop-viewer | 41.2% | `-51%` 162.6k |
| Qwen 3.6 35B-A3B@high | Grafana | 41.2% | 335.1k |
| Qwen 3.6 35B-A3B@low | otel-desktop-viewer | 43.1% | `-53%` 184.1k |
| Qwen 3.6 35B-A3B@low | Grafana | 25.5% | 389.0k |
| Gemma 4 31B@high | otel-desktop-viewer | 43.1% | `-57%` 107.8k |
| Gemma 4 31B@high | Grafana | 49.0% | 252.0k |
| Gemma 4 31B@low | otel-desktop-viewer | 47.1% | `-57%` 121.2k |
| Gemma 4 31B@low | Grafana | 56.9% | 281.7k |
| GPT-5.4 Nano@none | otel-desktop-viewer | 2.0% | `-67%` 41.2k |
| GPT-5.4 Nano@none | Grafana | 3.9% | 123.8k |
{{< /score-tab >}}
{{< score-tab label="Stock-51" >}}
| Model | Stack | 51-task Pass^3 | Tokens / trial |
| --- | --- | ---: | ---: |
| Claude Opus 5.5@medium | otel-desktop-viewer | 84.3% | `-77%` 56.6k |
| Claude Opus 5.5@medium | Grafana | 96.1% | 246.8k |
| GPT-6.1 Sol@xhigh | otel-desktop-viewer | 76.5% | `-66%` 44.5k |
| GPT-6.1 Sol@xhigh | Grafana | 88.2% | 129.2k |
| GPT-6.1 Sol@high | otel-desktop-viewer | 82.4% | `-71%` 35.5k |
| GPT-6.1 Sol@high | Grafana | 90.2% | 122.2k |
| GPT-6.1 Sol@medium | otel-desktop-viewer | 72.5% | `-74%` 27.9k |
| GPT-6.1 Sol@medium | Grafana | 90.2% | 108.0k |
| GPT-6.1 Sol@low | otel-desktop-viewer | 82.4% | `-77%` 22.4k |
| GPT-6.1 Sol@low | Grafana | 86.3% | 95.9k |
| DeepSeek V4.1 Flash@max | otel-desktop-viewer | 78.4% | `-72%` 277.0k |
| DeepSeek V4.1 Flash@max | Grafana | 82.4% | 999.7k |
| DeepSeek V4.1 Flash@high | otel-desktop-viewer | 78.4% | `-57%` 165.0k |
| DeepSeek V4.1 Flash@high | Grafana | 76.5% | 387.4k |
| DeepSeek V4.1 Flash@low | otel-desktop-viewer | 74.5% | `-68%` 111.6k |
| DeepSeek V4.1 Flash@low | Grafana | 82.4% | 351.4k |
| DeepSeek V4.1 Flash@none | otel-desktop-viewer | 62.7% | `-72%` 82.0k |
| DeepSeek V4.1 Flash@none | Grafana | 56.9% | 295.4k |
| Mistral Large 4.0@high | otel-desktop-viewer | 76.5% | `-61%` 122.7k |
| Mistral Large 4.0@high | Grafana | 88.2% | 311.8k |
| Claude Sonnet 5.5@high | otel-desktop-viewer | 76.5% | `-76%` 50.1k |
| Claude Sonnet 5.5@high | Grafana | 88.2% | 206.2k |
| Qwen 3.8 Max@medium | otel-desktop-viewer | 72.5% | `-77%` 69.7k |
| Qwen 3.8 Max@medium | Grafana | 74.5% | 299.2k |
| Claude Haiku 5.5@xhigh | otel-desktop-viewer | 64.7% | `-54%` 207.2k |
| Claude Haiku 5.5@xhigh | Grafana | 86.3% | 448.3k |
| Claude Haiku 5.5@high | otel-desktop-viewer | 74.5% | `-59%` 120.9k |
| Claude Haiku 5.5@high | Grafana | 86.3% | 291.3k |
| Claude Haiku 5.5@medium | otel-desktop-viewer | 62.7% | `-73%` 61.5k |
| Claude Haiku 5.5@medium | Grafana | 78.4% | 225.7k |
| Claude Haiku 5.5@low | otel-desktop-viewer | 68.6% | `-76%` 47.3k |
| Claude Haiku 5.5@low | Grafana | 68.6% | 197.8k |
| Muse Spark Open@low | otel-desktop-viewer | 66.7% | `-68%` 65.0k |
| Muse Spark Open@low | Grafana | 64.7% | 203.0k |
| GPT-6 Luna@xhigh | otel-desktop-viewer | 70.6% | `-56%` 81.4k |
| GPT-6 Luna@xhigh | Grafana | 84.3% | 185.9k |
| GPT-6 Luna@high | otel-desktop-viewer | 68.6% | `-58%` 63.2k |
| GPT-6 Luna@high | Grafana | 76.5% | 148.7k |
| GPT-6 Luna@medium | otel-desktop-viewer | 68.6% | `-65%` 50.1k |
| GPT-6 Luna@medium | Grafana | 72.5% | 142.2k |
| GPT-6 Luna@low | otel-desktop-viewer | 37.3% | `-63%` 39.8k |
| GPT-6 Luna@low | Grafana | 52.9% | 108.1k |
| GPT-6 Luna@none | otel-desktop-viewer | 51.0% | `-68%` 94.4k |
| GPT-6 Luna@none | Grafana | 45.1% | 294.3k |
| GLM 5.3@high | otel-desktop-viewer | 68.6% | `-51%` 105.3k |
| GLM 5.3@high | Grafana | 78.4% | 215.9k |
| GLM 5.3@low | otel-desktop-viewer | 56.9% | `-55%` 72.7k |
| GLM 5.3@low | Grafana | 64.7% | 160.8k |
| MiniMax M3.1 Flash@high | otel-desktop-viewer | 68.6% | `-57%` 351.7k |
| MiniMax M3.1 Flash@high | Grafana | 66.7% | 820.5k |
| MiniMax M3.1 Flash@low | otel-desktop-viewer | 70.6% | `-56%` 206.2k |
| MiniMax M3.1 Flash@low | Grafana | 52.9% | 472.1k |
| Qwen 3.8 27B@high | otel-desktop-viewer | 56.9% | `-65%` 134.1k |
| Qwen 3.8 27B@high | Grafana | 60.8% | 384.9k |
| Qwen 3.8 27B@low | otel-desktop-viewer | 58.8% | `-62%` 118.6k |
| Qwen 3.8 27B@low | Grafana | 66.7% | 313.3k |
| Kimi K3@low | otel-desktop-viewer | 54.9% | `-64%` 47.0k |
| Kimi K3@low | Grafana | 66.7% | 132.1k |
| GPT-5.6 Luna@low | otel-desktop-viewer | 52.9% | `-72%` 28.1k |
| GPT-5.6 Luna@low | Grafana | 64.7% | 101.4k |
| GPT-5.4 Mini@low | otel-desktop-viewer | 51.0% | `-79%` 28.6k |
| GPT-5.4 Mini@low | Grafana | 52.9% | 134.0k |
| Qwen 3.6 35B-A3B@high | otel-desktop-viewer | 41.2% | `-51%` 162.6k |
| Qwen 3.6 35B-A3B@high | Grafana | 41.2% | 335.1k |
| Qwen 3.6 35B-A3B@low | otel-desktop-viewer | 41.2% | `-53%` 184.1k |
| Qwen 3.6 35B-A3B@low | Grafana | 25.5% | 389.0k |
| Gemma 4 31B@high | otel-desktop-viewer | 37.3% | `-57%` 107.8k |
| Gemma 4 31B@high | Grafana | 49.0% | 252.0k |
| Gemma 4 31B@low | otel-desktop-viewer | 45.1% | `-57%` 121.2k |
| Gemma 4 31B@low | Grafana | 56.9% | 281.7k |
| GPT-5.4 Nano@none | otel-desktop-viewer | 2.0% | `-67%` 41.2k |
| GPT-5.4 Nano@none | Grafana | 3.9% | 123.8k |
{{< /score-tab >}}
{{< /score-tabs >}}

{{< lulu-note pose="blue" side="left" plain=true >}}
Same runner, no skill file, and every single run came back a whole lot lighter.
{{< /lulu-note >}}

- Call out the frontier standouts and the honest misses right below the table: `Claude Opus 5.5@medium` tied at `95.6%` `Pass^3` on `76%` fewer tokens (`59.1k` vs `251.4k`), `GPT-6.1 Sol@low` won `93.3%` vs `88.9%` `Pass^3` on `23.2k` tokens/trial, and `MiniMax M3.1 Flash@low` jumped `+22.2` points (`80.0%` vs `57.8%`) in `79%` less time.
- Cover the losses and the 51-task tabs plainly: `Claude Haiku 5.5@xhigh` hit 4 timeouts (`73.3%` vs `91.1%` on `Clean-45`), `Gemma 4 31B@low` climbed from `42.2%` on last week's CLI to `51.1%` `Pass^3` with no `SKILL.md` (still trailing Grafana's `57.8%`), and across all 51 tasks mean `Pass^3` landed at `66.6%` vs `68.5%` on `Reconciled-51` and `62.7%` vs `68.5%` on unmodified `Stock-51` (`-64.8%` tokens).
- Explain why cutting tokens by `65%` pays off beyond looking tidy on a chart: cached input tokens get roughly `90%` off on major APIs, so an input-token cut alone does not slice a bill 1-for-1.
- Pairing compact schemas with fewer turns and `14%` to `34%` fewer output tokens still cut OpenRouter spend by `30%` to `71%` (`Qwen 3.8 27B@low` dropped from $9.83 to $2.92, and `Claude Haiku 5.5@high` dropped from $3.10 to $1.84) while freeing `2.5x` to `3x` more tokens-per-minute rate-limit headroom.
- Add one forensic disclosure on keeping `Clean-45` frozen: on the checkout cache-lag latency task (`promql-cache-lag-vs-user-latency`), `Claude Opus 5.5`, `Claude Sonnet 5.5`, `GPT-6.1 Sol@high`, and `Mistral Large 4.0` computed the exact `12.4 s` `p95` directly from unsampled spans while the Prometheus rubric expected its `le=10` (`<= 10 s`) top-bucket ceiling (`10.0 s`), and I left `Clean-45` untouched rather than moving goalposts after the run.

## Try it out

- Keep the close to three brisk lines per `patterns.md`: grab [`otel-desktop-viewer` v0.11.1](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.11.1), point your MCP client at `otel-desktop-viewer mcp` (or `http://localhost:8000/mcp`), and see the [README setup guide](https://github.com/CtrlSpice/otel-desktop-viewer#for-agents) and [MCP plugin skill](https://github.com/CtrlSpice/otel-desktop-viewer/blob/main/plugins/otel-desktop-viewer/skills/otel/SKILL.md) for client snippets.
