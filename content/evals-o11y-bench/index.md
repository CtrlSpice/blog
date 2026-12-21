+++
date = '2026-12-20T12:00:00-07:00'
draft = false
hideCTA = true
title = "Introducing Evals in otel-desktop-viewer"
description = "(by running Grafana's own benchmark)"
summary = "(by running Grafana's own benchmark)"
homePreview = "So, `otel-desktop-viewer` does evals now. With v0.10.1, you get one binary on your laptop to inspect your OpenTelemetry data and compare agent runs in the same place. I ran Grafana's open-source o11y-bench against my viewer and loaded Grafana's published results right beside mine."
tags = ['OpenTelemetry', 'otel', 'otel-desktop-viewer', 'duckdb', 'evals', 'o11y-bench', 'grafana', 'prometheus', 'loki', 'tempo', 'mcp-grafana']
author = 'Mila Ardath'
[cover]
  image = "/images/evals-o11y-bench/cover.png"
  listImage = "/images/evals-o11y-bench/03-odv-overview-dark.webp"
  alt = "otel-desktop-viewer Evals overview plotting Pass^k (%) against tokens across 30 imported runs and 8 model families, above the run list and task breakdown for v3-gemini-4-neon-medium-k3."
  hiddenInSingle = true
  hiddenInList = false
+++

<!--
Audience:
- Primary reader: Working developers who use coding agents day to day, know roughly what traces, metrics, and logs are, and do not live inside eval benchmarks or Prometheus internals. Main prose and Lulu callout boxes are written for them.
- Secondary reader: Observability, SRE, and AI-eval engineers (including Grafana folks) who will scrutinize methodology and numbers. Score-tabbed tables, collapsible reconciliation notes, and "Keeping the test fair" give them every receipt without slowing down the main read.
-->

So, [`otel-desktop-viewer`](https://github.com/CtrlSpice/otel-desktop-viewer) does evals now.
With [v0.10.1](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.10.1), you get one binary on your laptop to inspect your OpenTelemetry data and compare agent runs in the same place.

It's easier to show than tell, and since I just shipped [a CLI for coding agents](/claude-needs-a-telescope/), let's walk through running an eval on... `otel-desktop-viewer` (meta, right?) and see how it stacks up against a production tool.
I ran Grafana's open-source [o11y-bench](https://github.com/grafana/o11y-bench), which tasks an agent with debugging a broken system from its telemetry, against my viewer and loaded Grafana's [published results](https://huggingface.co/datasets/grafanalabs/o11y-bench-leaderboard) right beside mine.

Spoiler: across 10 matched model runs, agents querying `otel-desktop-viewer` used 20% to 75% fewer tokens, with comparable pass rates on both stacks (Gemma 4 31B chose violence, more on that later).

## What on earth is an o11y-bench?

It's an open-source observability [benchmark](https://grafana.com/blog/o11y-bench-open-benchmark-for-observability-agents/) from Grafana.
Credit where it's due: this benchmark slaps.
Grafana ate and left no crumbs.
The suite pairs simulated microservice telemetry with [64 tasks](https://o11ybench.ai/tasks/).
A coding agent investigates the data to figure out what broke, which service slowed down, or what the error rate was.

Of those 64 tasks, 51 were directly applicable to `otel-desktop-viewer`.
I skipped the other 13, which test Grafana-specific features like building dashboards and managing datasources.
Both stacks are scored on those same 51 tasks, run 3 times each (k = 3) and measured on Pass@1 and Pass^3.

{{< lulu-note title="What do k = 3, Pass@1, and Pass^3 mean?" pose="head-tilt" collapsible=true >}}
- **k = 3:** Every task runs 3 times. Across 51 tasks, that is 153 attempts.
- **Pass@1:** How often a single attempt passes. If 102 of 153 attempts pass, Pass@1 is 66.7%.
- **Pass^3:** How often a task passes all 3 attempts. Passing twice and failing once still fails the task, so lucky runs cannot hide flakiness.
{{< /lulu-note >}}

## How do we run the evals?

[Harbor](https://harborframework.com) is an open-source test runner for AI agents.
Grafana used it for `o11y-bench`, so I did too.
Each time a task runs, Harbor spins up a fresh Docker container, hands the question to the [OpenCode](https://opencode.ai) coding agent, and sends the final answer to the grader:

```goat {alt="Horizontal flow diagram: Harbor (eval runner) drives OpenCode (coding agent), which branches to either Grafana stack (Prometheus, Loki, Tempo, Grafana, mcp-grafana) or otel-desktop-viewer (a very good duck), then merges into Grader (Haiku 5.5 + rubric)."}
                                             .---------------------------.
                                             |       Grafana stack       |
                                         .-->| (Prometheus, Loki, Tempo, |---.
.---------------.   .----------------.   |   |   Grafana, mcp-grafana)   |   |   .----------------------.
|    Harbor     |   |    OpenCode    |   |   '---------------------------'   |   |        Grader        |
|               |-->|                |---+                                   +-->|                      |
| (eval runner) |   | (coding agent) |   |   .---------------------------.   |   | (Haiku 5.5 + rubric) |
'---------------'   '----------------'   |   |    otel-desktop-viewer    |   |   '----------------------'
                                         '-->|                           |---'
                                             |    (a very good duck)     |
                                             '---------------------------'
```

Harbor writes every tool call, token count, and grade to a local folder.
One command pulls that folder into `otel-desktop-viewer`, right next to the telemetry the agent queried:

```sh
otel-desktop-viewer import ./harbor-job
```

Harbor also comes with `harbor view`, a local web viewer that opens one job folder at a time.
Here is how both show the same `o11y-bench` run:

{{< screenshot-flip label="Comparing otel-desktop-viewer and harbor view on the same run" >}}
  {{< screenshot-flip-pane
    label="otel-desktop-viewer"
    src="/images/evals-o11y-bench/03-odv-overview-dark.webp"
    lightSrc="/images/evals-o11y-bench/03-odv-overview-light.webp"
    width="3360"
    height="1920"
    caption="The Evals overview for `v3-gemini-4-neon-medium-k3`, with every imported run listed on the left."
    alt="otel-desktop-viewer Evals overview with the right inspector collapsed, plotting Pass^k (%) against total tokens across 30 runs from Claude, DeepSeek, Gemini, Gemma, GLM, GPT, MiniMax, and Qwen with family icons, above the run list sorted by Pass Rate and the case table for v3-gemini-4-neon-medium-k3." >}}
  {{< screenshot-flip-pane
    label="harbor view"
    src="/images/evals-o11y-bench/01-harbor-rollouts-dark.webp"
    lightSrc="/images/evals-o11y-bench/01-harbor-rollouts-light.webp"
    width="1680"
    height="960"
    caption="The same run in `harbor view`, filtered down to the 3 passing trials for `traceql-cross-service-analysis`."
    alt="Harbor view Rollouts tab for v3-gemini-4-neon-medium-k3 filtered to traceql-cross-service-analysis, showing three opencode gemini-4-neon trials (6VY3N6J, Dof8MU4, and mtBc4Xi), all scoring 1.00 with durations from 1m 45s to 2m 4s and costs from $0.15 to $0.20." >}}
{{< /screenshot-flip >}}

Comparing runs across models (or lining my results up next to Grafana's) meant hopping between separate folders and tabs.
In `otel-desktop-viewer`, all 30 runs in this snapshot share one workspace.
And, I mean, look at it:

{{< spotlight-grid label="Closer look at the Evals workspace" >}}
  {{< spotlight-tile
    src="/images/evals-o11y-bench/04-odv-pareto-dark.webp"
    lightSrc="/images/evals-o11y-bench/04-odv-pareto-light.webp"
    width="3360"
    height="1920"
    caption="Compare Pass^k against tokens across 8 model families."
    alt="Standalone Pareto scatter plot from otel-desktop-viewer Evals plotting Pass^k (%) against Tokens across 30 runs in 8 model families (Claude 2, DeepSeek 9, Gemini 2, Gemma 2, GLM 1, GPT 2, MiniMax 2, Qwen 10) with family icons and dropdown selectors." >}}
  {{< spotlight-tile
    src="/images/evals-o11y-bench/05-odv-compare-tree-dark.webp"
    lightSrc="/images/evals-o11y-bench/05-odv-compare-tree-light.webp"
    width="3360"
    height="1920"
    caption="Expand two runs side by side down to every trial and folded tool call."
    alt="otel-desktop-viewer Compare view for traceql-cross-service-analysis with blue bars for v3-gemini-4-neon-medium-k3 (22 steps, $0.5234) and mauve bars for v3-qwen3-8-max-medium-k3 (32 steps, $0.2430), expanded through trials and folded tool-call steps with Cost USD unclipped." >}}
  {{< spotlight-tile
    src="/images/evals-o11y-bench/06-odv-compare-results-dark.webp"
    lightSrc="/images/evals-o11y-bench/06-odv-compare-results-light.webp"
    width="3360"
    height="1920"
    caption="Read both models' answers next to the shared prompt."
    alt="Widened otel-desktop-viewer Compare Results pane in Read mode for Trial 3 of traceql-cross-service-analysis, showing reward, shared prompt, tags, note field, and side-by-side rendered outputs for v3-gemini-4-neon-medium-k3 and v3-qwen3-8-max-medium-k3." >}}
  {{< spotlight-tile
    src="/images/evals-o11y-bench/07-odv-referenced-traces-dark.webp"
    lightSrc="/images/evals-o11y-bench/07-odv-referenced-traces-light.webp"
    width="3360"
    height="1920"
    caption="Jump straight from a cited trace ID to its trace and logs."
    alt="otel-desktop-viewer Trial 3 detail card for v3-qwen3-8-max-medium-k3 on traceql-cross-service-analysis showing reward 1.00 (Pass), output citing trace d3968e161942dfcfb46eb31405e6bdcb, and the referenced_traces row directly underneath with a clickable POST /api/orders trace link and a correlated log icon for 3 logs, followed by duration, tokens, cost, and input." >}}
{{< /spotlight-grid >}}

I used Harbor here to match `o11y-bench`, and it does a solid job (despite missing a U 🇨🇦).
If you run your evals elsewhere, `otel-desktop-viewer` also imports [Inspect AI](https://inspect.aisi.org.uk/), [Promptfoo](https://www.promptfoo.dev/), Parquet, and JSON/JSONL.

## So? How did otel-desktop-viewer do?

Eleven of my runs match a model and reasoning effort from Grafana's published leaderboard, so we can compare them head to head.
First, though, we need to talk about the maths.

To stay fast at production scale, Prometheus extrapolates rates across scrape windows, and Tempo's `quantile_over_time` bins raw span durations into histogram buckets to estimate percentiles.
Exact percentiles at scale are awful to compute, so I do not blame them.
`otel-desktop-viewer` only has to query one local DuckDB file, so it computes exact counts, rates, and percentiles directly from the raw telemetry.
`o11y-bench`'s answer key expects Grafana's estimates, so on 6 tasks an agent can nail the exact number and still get marked wrong.
That is why the table below has three tabs.

{{< lulu-note title="What do Clean-45, Reconciled-51, and Stock-51 mean?" pose="happy" side="right" collapsible=true >}}
- **Clean-45:** The 45 tasks where both stacks agree.
- **Reconciled-51:** All 51 tasks, crediting an `otel-desktop-viewer` attempt when it matched the exact raw number within 1.5% and passed every other check (Grafana keeps its own native scores).
- **Stock-51:** All 51 tasks graded against `o11y-bench`'s unmodified targets.
{{< /lulu-note >}}

{{< score-tabs id="twins-comparison" label="Exact model pair comparison across scoring views" paired=true effortMode="pair" effortDefaults="DeepSeek V4.1 Flash:max,Qwen 3.8 27B:high" topLabel="otel-desktop-viewer" bottomLabel="Grafana" >}}
{{< score-tab label="Clean-45" >}}
| Model | Stack | Pass@1 | Pass^3 | Tokens / trial |
| --- | --- | ---: | ---: | ---: |
| GPT-6 Luna@xhigh | otel-desktop-viewer | 93.3% | 84.4% | `-33%` 124.3k |
| GPT-6 Luna@xhigh | Grafana | 89.6% | 86.7% | 185.9k |
| DeepSeek V4.1 Flash@max | otel-desktop-viewer | 92.6% | 84.4% | `-75%` 245.0k |
| DeepSeek V4.1 Flash@max | Grafana | 89.6% | 86.7% | 999.7k |
| DeepSeek V4.1 Flash@high | otel-desktop-viewer | 91.1% | 80.0% | `-53%` 181.2k |
| DeepSeek V4.1 Flash@high | Grafana | 85.2% | 77.8% | 387.4k |
| DeepSeek V4.1 Flash@low | otel-desktop-viewer | 88.1% | 77.8% | `-61%` 136.7k |
| DeepSeek V4.1 Flash@low | Grafana | 93.3% | 88.9% | 351.4k |
| DeepSeek V4.1 Flash@none | otel-desktop-viewer | 80.0% | 66.7% | `-47%` 157.7k |
| DeepSeek V4.1 Flash@none | Grafana | 73.3% | 57.8% | 295.4k |
| Qwen 3.8 Max@medium | otel-desktop-viewer | 91.9% | 86.7% | `-45%` 163.1k |
| Qwen 3.8 Max@medium | Grafana | 92.6% | 80.0% | 299.2k |
| Qwen 3.8 27B@high | otel-desktop-viewer | 88.1% | 71.1% | `-33%` 258.5k |
| Qwen 3.8 27B@high | Grafana | 83.0% | 64.4% | 384.9k |
| Qwen 3.8 27B@low | otel-desktop-viewer | 83.7% | 73.3% | `-22%` 245.6k |
| Qwen 3.8 27B@low | Grafana | 85.9% | 68.9% | 313.3k |
| Claude Haiku 5.5@high | otel-desktop-viewer | 90.4% | 77.8% | `-20%` 234.3k |
| Claude Haiku 5.5@high | Grafana | 93.3% | 84.4% | 291.3k |
| MiniMax M3.1 Flash@high | otel-desktop-viewer | 89.6% | 77.8% | `-23%` 634.1k |
| MiniMax M3.1 Flash@high | Grafana | 85.9% | 73.3% | 820.5k |
| Gemma 4 31B@low | otel-desktop-viewer | 54.1% | 42.2% | *`-68%`* 91.0k |
| Gemma 4 31B@low | Grafana | 73.3% | 57.8% | 281.7k |
{{< /score-tab >}}
{{< score-tab label="Reconciled-51" >}}
| Model | Stack | 51-task Pass^3 | Tokens / trial |
| --- | --- | ---: | ---: |
| GPT-6 Luna@xhigh | otel-desktop-viewer | 86.3% | `-33%` 124.3k |
| GPT-6 Luna@xhigh | Grafana | 84.3% | 185.9k |
| DeepSeek V4.1 Flash@max | otel-desktop-viewer | 78.4% | `-75%` 245.0k |
| DeepSeek V4.1 Flash@max | Grafana | 82.4% | 999.7k |
| DeepSeek V4.1 Flash@high | otel-desktop-viewer | 76.5% | `-53%` 181.2k |
| DeepSeek V4.1 Flash@high | Grafana | 76.5% | 387.4k |
| DeepSeek V4.1 Flash@low | otel-desktop-viewer | 72.5% | `-61%` 136.7k |
| DeepSeek V4.1 Flash@low | Grafana | 82.4% | 351.4k |
| DeepSeek V4.1 Flash@none | otel-desktop-viewer | 62.7% | `-47%` 157.7k |
| DeepSeek V4.1 Flash@none | Grafana | 56.9% | 295.4k |
| Qwen 3.8 Max@medium | otel-desktop-viewer | 80.4% | `-45%` 163.1k |
| Qwen 3.8 Max@medium | Grafana | 74.5% | 299.2k |
| Qwen 3.8 27B@high | otel-desktop-viewer | 68.6% | `-33%` 258.5k |
| Qwen 3.8 27B@high | Grafana | 60.8% | 384.9k |
| Qwen 3.8 27B@low | otel-desktop-viewer | 70.6% | `-22%` 245.6k |
| Qwen 3.8 27B@low | Grafana | 66.7% | 313.3k |
| Claude Haiku 5.5@high | otel-desktop-viewer | 72.5% | `-20%` 234.3k |
| Claude Haiku 5.5@high | Grafana | 86.3% | 291.3k |
| MiniMax M3.1 Flash@high | otel-desktop-viewer | 72.5% | `-23%` 634.1k |
| MiniMax M3.1 Flash@high | Grafana | 66.7% | 820.5k |
| Gemma 4 31B@low | otel-desktop-viewer | 37.3% | *`-68%`* 91.0k |
| Gemma 4 31B@low | Grafana | 56.9% | 281.7k |
{{< /score-tab >}}
{{< score-tab label="Stock-51" >}}
| Model | Stack | 51-task Pass^3 | Tokens / trial |
| --- | --- | ---: | ---: |
| GPT-6 Luna@xhigh | otel-desktop-viewer | 74.5% | `-33%` 124.3k |
| GPT-6 Luna@xhigh | Grafana | 84.3% | 185.9k |
| DeepSeek V4.1 Flash@max | otel-desktop-viewer | 74.5% | `-75%` 245.0k |
| DeepSeek V4.1 Flash@max | Grafana | 82.4% | 999.7k |
| DeepSeek V4.1 Flash@high | otel-desktop-viewer | 70.6% | `-53%` 181.2k |
| DeepSeek V4.1 Flash@high | Grafana | 76.5% | 387.4k |
| DeepSeek V4.1 Flash@low | otel-desktop-viewer | 68.6% | `-61%` 136.7k |
| DeepSeek V4.1 Flash@low | Grafana | 82.4% | 351.4k |
| DeepSeek V4.1 Flash@none | otel-desktop-viewer | 60.8% | `-47%` 157.7k |
| DeepSeek V4.1 Flash@none | Grafana | 56.9% | 295.4k |
| Qwen 3.8 Max@medium | otel-desktop-viewer | 76.5% | `-45%` 163.1k |
| Qwen 3.8 Max@medium | Grafana | 74.5% | 299.2k |
| Qwen 3.8 27B@high | otel-desktop-viewer | 62.7% | `-33%` 258.5k |
| Qwen 3.8 27B@high | Grafana | 60.8% | 384.9k |
| Qwen 3.8 27B@low | otel-desktop-viewer | 66.7% | `-22%` 245.6k |
| Qwen 3.8 27B@low | Grafana | 66.7% | 313.3k |
| Claude Haiku 5.5@high | otel-desktop-viewer | 68.6% | `-20%` 234.3k |
| Claude Haiku 5.5@high | Grafana | 86.3% | 291.3k |
| MiniMax M3.1 Flash@high | otel-desktop-viewer | 68.6% | `-23%` 634.1k |
| MiniMax M3.1 Flash@high | Grafana | 66.7% | 820.5k |
| Gemma 4 31B@low | otel-desktop-viewer | 37.3% | *`-68%`* 91.0k |
| Gemma 4 31B@low | Grafana | 56.9% | 281.7k |
{{< /score-tab >}}
{{< /score-tabs >}}

{{< lulu-note pose="checkered" side="right" plain=true >}}
`otel-desktop-viewer` did really well!
{{< /lulu-note >}}

Across 10 of the 11 pairs, pass rates stayed comparable and agents used 20% to 75% fewer tokens.
On `Clean-45` Pass@1, most of the table went my way, and the gaps on Claude Haiku 5.5 (`high`, `-2.9` pts) and DeepSeek V4.1 Flash (`low`, `-5.2` pts) were close partial-credit misses (DeepSeek pulls ahead on Pass@1 at its other reasoning settings).

Then there is Gemma 4 31B (`low`), which dropped `19.2` points on `Clean-45` Pass@1 (and `15.6` on Pass^3).
That tiny token bar is not a win.
It just kept hitting syntax walls and quitting early.

Comparing both runs on a cache-incident task shows why:

{{< screenshot-slide
  src="/images/evals-o11y-bench/08-odv-gemma-compare-dark.webp"
  lightSrc="/images/evals-o11y-bench/08-odv-gemma-compare-light.webp"
  width="3360"
  height="1920"
  caption="Comparing `v3-gemma-4-31b-it-low-k3` (0.76) and `grafana-gemma-4-31b-it-low-k3` (1.00, 3/3 pass) on `cache-incident-blast-radius` inside `otel-desktop-viewer`."
  alt="otel-desktop-viewer Compare view for cache-incident-blast-radius pairing v3-gemma-4-31b-it-low-k3 (38 steps, reward 0.76, blue bars) with grafana-gemma-4-31b-it-low-k3 (42 steps, reward 1.00, 3/3 pass, pink bars). Trial 3 of the viewer run shows skill followed by two --where log calls, a services call, and seven repeated SQL query calls scoring 0.66. Trial 1 of the Grafana run shows list_datasources, query_loki_logs with app=user-service, list_loki_label_names, and list_loki_label_values scoring 1.00 (Pass)." >}}

On Grafana, guessing the wrong label returned hints pointing straight to the real ones, so Gemma kept going and checked the deploy logs.
On my CLI, invalid `--where` flags dumped `--help` and empty searches came back blank, leaving it burning seven SQL retries on cache keywords before quitting without checking the deploy logs.

Honestly, this is what I wanted the benchmark to catch.
Big models power through rough tool feedback by dropping straight into SQL, so you never notice the cracks.
Small models find every one of them.
When a search comes back empty, my CLI (and the upcoming MCP server) should return a hint about what to try next instead of an empty table.

## Why one local tool uses fewer tokens

`mcp-grafana` loads separate toolsets for Prometheus, Loki, Tempo, and Grafana, adding 12k to 18k input tokens to every turn before a single query runs.
My runs just hand the agent `bash` and a 68-line `SKILL.md` guide.
Models already know how to write SQL and have plenty of DuckDB in their training data.

Let's look at Trial 1 of one task Qwen 3.8 Max passed on both stacks: finding every service with error spans over the last 24 hours.

{{< pair-breakdown
  id="qwen-task-breakdown"
  label="Single-task token and tool-call breakdown for Qwen 3.8 Max"
  family="qwen"
  model="Qwen 3.8 Max"
  effort="medium"
  task="traceql-error-span-analysis"
  topLabel="otel-desktop-viewer"
  topColor="#c87bb1"
  topTurn1="7.9k"
  topToolCalls="4"
  topPeakContext="11.1k"
  topTotal="48.2k"
  topDelta="-94%"
  topRatio="0.062"
  bottomLabel="Grafana"
  bottomColor="#f03448"
  bottomTurn1="20.2k"
  bottomToolCalls="15"
  bottomPeakContext="114.2k"
  bottomTotal="779.0k"
  bottomRatio="1"
  caption="Turn 1 and Peak context count input tokens only. Total tokens (and the step column below) include output tokens too." >}}

On Grafana, raw Tempo payloads pushed context past `107k` before the model even checked Loki.
DuckDB ran the `GROUP BY` and returned a summary table.
If you want the step-by-step receipts, here is how both Trial 1 runs look in `otel-desktop-viewer` (click to zoom):

{{< screenshot-slide
  src="/images/evals-o11y-bench/09-odv-qwen-compare-dark.webp"
  lightSrc="/images/evals-o11y-bench/09-odv-qwen-compare-light.webp"
  width="3360"
  height="2010"
  caption="Step-by-step Compare view for `traceql-error-span-analysis` in `otel-desktop-viewer`."
  alt="otel-desktop-viewer Compare view for traceql-error-span-analysis pairing v3-qwen3-8-max-medium-k3 (14 steps, 1.00 3/3 pass, 11 tool calls, 132.3k tokens, mauve bars) with grafana-qwen3-8-max-medium-k3 (31 steps, 1.00 3/3 pass, 53 tool calls, 2.34M tokens, red bars). Trial 1 of the viewer run shows skill followed by three bash calls (4 tool calls, 48.2k tokens), with per-step tokens rising from 8.0k to 11.8k. Trial 1 of the Grafana run shows list_datasources, get_tempo_traceql_docs, query_tempo_metrics, search_tempo_traces, get_tempo_trace, list_loki_label_names, query_loki_logs, and generate_deeplink (15 tool calls, 779.0k tokens), with per-step tokens jumping from 20.3k to 115.9k." >}}

Even over MCP, one database only needs a handful of tools instead of a toolset per service.

{{< hire-cta show=true >}}

## Keeping the test fair

Both stacks ran the same 51 telemetry tasks through Harbor and OpenCode with the same grader and system prompt.
Adapting a Grafana benchmark for `otel-desktop-viewer` still meant changing a few things, so here is the full setup side by side:

{{< eval-disclosure summary="Benchmark setup: Grafana vs otel-desktop-viewer" toggle="Show setup" markdown=true footnoteTitle="Notes" footnote="- The 13 skipped tasks test Grafana dashboards (7) and Grafana APIs (6), which `otel-desktop-viewer` does not have. The 13 reworded prompts only swap Prometheus or Loki nouns for OpenTelemetry ones.\n- Because inference providers differ on some pairs and several Grafana runs have no recorded cost, cross-stack tables compare tokens per trial instead of dollars." >}}
| Area | Grafana (`o11y-bench`) | `otel-desktop-viewer` |
| --- | --- | --- |
| **Runner & agent** | Harbor + OpenCode (`k = 3`) | Harbor + OpenCode (`k = 3`) |
| **Grader** | Claude Haiku 5.5 (`high`) | Claude Haiku 5.5 (`high`) |
| **Tasks** | 64 total (51 telemetry, 13 Grafana-only) | 51 telemetry tasks (13 skipped) |
| **Prompts** | Stock tasks + dataset timestamp | Same dataset timestamp, 38 verbatim, 13 neutral OpenTelemetry names |
| **Backend** | 5 Docker services (`Grafana`, `Prometheus`, `Loki`, `Tempo`, `mcp-grafana`) | 1 binary + `25.30 MiB` DuckDB file |
| **Agent tools** | `mcp-grafana` + `gcx` skills | `bash`, CLI, and 68-line `SKILL.md` |
| **Trace checks** | Tempo HTTP lookup (`13` tasks) | DuckDB lookup (`13` tasks) |
| **Providers** | Direct APIs, Fireworks (some unpriced) | Direct APIs, `opencode-go`, OpenRouter |
{{< /eval-disclosure >}}

On 6 of the 51 tasks, Prometheus or Tempo's estimates disagree with the exact raw numbers (for example, 3 requests over 5 minutes is `0.0100 req/s`, while Prometheus scales that window up to `0.0125 req/s`, or about 3.75 requests).
`Reconciled-51` credits an `otel-desktop-viewer` attempt only when it matches the exact raw number within 1.5% and passes every other check:

{{< eval-disclosure summary="All 6 tasks where Prometheus or Tempo estimates diverge from raw telemetry" toggle="Show 6 tasks" markdown=true >}}
| Task | Raw (DuckDB) | Grafana target | Why they diverge |
| --- | --- | --- | --- |
| `promql-order-latency-vs-traffic` | `0.0100 req/s` (`3` / `300 s`) | `0.0125 req/s` | Prometheus `5m` `extrapolatedRate()` (`+25%`) |
| `promql-offset-traffic-compare` | `0.0100` vs `0.0133 req/s` (`-25%`) | `0.0125` vs `0.0148 req/s` (`-15.6%`) | Prometheus `5m` `extrapolatedRate()` |
| `promql-discover-http-metric` | `0.0133 req/s` (`4` / `300 s`) | `0.0167 req/s` | Prometheus `5m` `extrapolatedRate()` (`service.name` vs `job`) |
| `promql-retry-drain-rate` | `20.5 min` (`21:30:00` to `21:50:30 UTC`) | `21 min` | Prometheus `1m` subquery rounding |
| `promql-topk-5xx-share` | `56.45%` (`70 / 124`) | `57.38%` (`70 / 122`) | Prometheus `increase()` drops first increment on 2 mid-window series |
| `traceql-checkout-p99-by-service` | `10.7 s` (`10,715 ms`, `220` spans) | `13.6 s` | Tempo `quantile_over_time` bins raw span durations into histogram buckets |
{{< /eval-disclosure >}}

If you want to see every model I tested (including runs without a Grafana twin and my full 51-task API costs), all 22 `otel-desktop-viewer` runs live here:

{{< eval-disclosure summary="Full 22-run otel-desktop-viewer lineup (13 models, with 51-task API costs)" toggle="Show 13 models" footnoteTitle="Notes" footnote="- Gemini 4 Hydrogen (`low`) counts 152/153 valid graded trials (134/135 in `Clean-45`) because one grading call errored.\n- Three timeout trials count as failures in the 153-trial denominator (Qwen 3.8 27B `none` x2 and Gemma 4 31B `low` x1). The other 19 runs finished with no timeouts or grading errors." >}}
{{< score-tabs id="all-odv-runs" label="All 22 otel-desktop-viewer eval runs" effortMode="column" effortDefaults="Gemini 4 Helium:medium,DeepSeek V4.1 Flash:max,Qwen 3.8 27B:xhigh" >}}
{{< score-tab label="Clean-45" note="45 shared tasks where Prometheus, Tempo, and raw DuckDB maths agree (135 attempts per run)." >}}
| Model | Reasoning | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
| --- | --- | ---: | ---: | ---: | ---: |
| Gemini 4 Neon | `medium` | 98.5% | 95.6% | 166.2k | $36.68 |
| Gemini 4 Helium | `high` | 97.8% | 95.6% | 287.4k | $23.69 |
| Gemini 4 Helium | `medium` | 97.8% | 95.6% | 131.6k | $13.30 |
| Gemini 4 Helium | `low` | 92.6% | 86.7% | 71.4k | $8.09 |
| Gemini 4 Hydrogen | `low` | 86.6% | 80.0% | 67.0k | $9.71 |
| Gemma 4 31B | `low` | 54.1% | 42.2% | 91.0k | $1.13 |
| GPT-6 Luna | `xhigh` | 93.3% | 84.4% | 124.3k | $1.14 |
| DeepSeek V4.1 Flash | `max` | 92.6% | 84.4% | 245.0k | $1.40 |
| DeepSeek V4.1 Flash | `high` | 91.1% | 80.0% | 181.2k | $0.91 |
| DeepSeek V4.1 Flash | `low` | 88.1% | 77.8% | 136.7k | $0.73 |
| DeepSeek V4.1 Flash | `none` | 80.0% | 66.7% | 157.7k | $0.67 |
| DeepSeek V4 Pro | `high` | 84.4% | 68.9% | 284.1k | $5.99 |
| Qwen 3.8 Max | `medium` | 91.9% | 86.7% | 163.1k | $14.56 |
| Qwen 3.8 Flash | `medium` | 91.9% | 80.0% | 200.6k | $1.13 |
| Qwen 3.8 27B | `xhigh` | 89.6% | 80.0% | 316.7k | $2.88 |
| Qwen 3.8 27B | `medium` | 89.6% | 75.6% | 278.7k | $2.60 |
| Qwen 3.8 27B | `high` | 88.1% | 71.1% | 258.5k | $2.44 |
| Qwen 3.8 27B | `low` | 83.7% | 73.3% | 245.6k | $2.47 |
| Qwen 3.8 27B | `none` | 73.3% | 53.3% | 762.4k | $3.22 |
| Claude Haiku 5.5 | `high` | 90.4% | 77.8% | 234.3k | $1.15 |
| MiniMax M3.1 Flash | `high` | 89.6% | 77.8% | 634.1k | $3.27 |
| GLM 5.3 Flash | `high` | 85.2% | 71.1% | 186.4k | $1.51 |
{{< /score-tab >}}
{{< score-tab label="Reconciled-51" note="51 shared tasks (153 attempts per run), crediting otel-desktop-viewer when it matches raw values within 1.5% and passes every other check." >}}
| Model | Reasoning | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
| --- | --- | ---: | ---: | ---: | ---: |
| Gemini 4 Neon | `medium` | 96.1% | 92.2% | 166.2k | $36.68 |
| Gemini 4 Helium | `high` | 96.1% | 94.1% | 287.4k | $23.69 |
| Gemini 4 Helium | `medium` | 96.7% | 92.2% | 131.6k | $13.30 |
| Gemini 4 Helium | `low` | 89.5% | 82.4% | 71.4k | $8.09 |
| Gemini 4 Hydrogen | `low` | 85.5% | 78.4% | 67.0k | $9.71 |
| Gemma 4 31B | `low` | 52.3% | 37.3% | 91.0k | $1.13 |
| GPT-6 Luna | `xhigh` | 94.1% | 86.3% | 124.3k | $1.14 |
| DeepSeek V4.1 Flash | `max` | 90.8% | 78.4% | 245.0k | $1.40 |
| DeepSeek V4.1 Flash | `high` | 88.9% | 76.5% | 181.2k | $0.91 |
| DeepSeek V4.1 Flash | `low` | 84.3% | 72.5% | 136.7k | $0.73 |
| DeepSeek V4.1 Flash | `none` | 77.1% | 62.7% | 157.7k | $0.67 |
| DeepSeek V4 Pro | `high` | 81.0% | 64.7% | 284.1k | $5.99 |
| Qwen 3.8 Max | `medium` | 88.9% | 80.4% | 163.1k | $14.56 |
| Qwen 3.8 Flash | `medium` | 86.3% | 74.5% | 200.6k | $1.13 |
| Qwen 3.8 27B | `xhigh` | 85.6% | 76.5% | 316.7k | $2.88 |
| Qwen 3.8 27B | `medium` | 85.6% | 70.6% | 278.7k | $2.60 |
| Qwen 3.8 27B | `high` | 83.7% | 68.6% | 258.5k | $2.44 |
| Qwen 3.8 27B | `low` | 80.4% | 70.6% | 245.6k | $2.47 |
| Qwen 3.8 27B | `none` | 67.3% | 47.1% | 762.4k | $3.22 |
| Claude Haiku 5.5 | `high` | 87.6% | 72.5% | 234.3k | $1.15 |
| MiniMax M3.1 Flash | `high` | 85.0% | 72.5% | 634.1k | $3.27 |
| GLM 5.3 Flash | `high` | 79.1% | 64.7% | 186.4k | $1.51 |
{{< /score-tab >}}
{{< score-tab label="Stock-51" note="51 shared tasks (153 attempts per run) scored against unmodified o11y-bench targets." >}}
| Model | Reasoning | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
| --- | --- | ---: | ---: | ---: | ---: |
| Gemini 4 Neon | `medium` | 88.9% | 86.3% | 166.2k | $36.68 |
| Gemini 4 Helium | `high` | 86.9% | 84.3% | 287.4k | $23.69 |
| Gemini 4 Helium | `medium` | 86.3% | 84.3% | 131.6k | $13.30 |
| Gemini 4 Helium | `low` | 83.0% | 76.5% | 71.4k | $8.09 |
| Gemini 4 Hydrogen | `low` | 78.3% | 72.5% | 67.0k | $9.71 |
| Gemma 4 31B | `low` | 48.4% | 37.3% | 91.0k | $1.13 |
| GPT-6 Luna | `xhigh` | 83.7% | 74.5% | 124.3k | $1.14 |
| DeepSeek V4.1 Flash | `max` | 83.7% | 74.5% | 245.0k | $1.40 |
| DeepSeek V4.1 Flash | `high` | 82.4% | 70.6% | 181.2k | $0.91 |
| DeepSeek V4.1 Flash | `low` | 79.1% | 68.6% | 136.7k | $0.73 |
| DeepSeek V4.1 Flash | `none` | 73.9% | 60.8% | 157.7k | $0.67 |
| DeepSeek V4 Pro | `high` | 75.8% | 60.8% | 284.1k | $5.99 |
| Qwen 3.8 Max | `medium` | 82.4% | 76.5% | 163.1k | $14.56 |
| Qwen 3.8 Flash | `medium` | 82.4% | 70.6% | 200.6k | $1.13 |
| Qwen 3.8 27B | `xhigh` | 79.1% | 70.6% | 316.7k | $2.88 |
| Qwen 3.8 27B | `medium` | 79.1% | 66.7% | 278.7k | $2.60 |
| Qwen 3.8 27B | `high` | 79.1% | 62.7% | 258.5k | $2.44 |
| Qwen 3.8 27B | `low` | 75.8% | 66.7% | 245.6k | $2.47 |
| Qwen 3.8 27B | `none` | 66.0% | 47.1% | 762.4k | $3.22 |
| Claude Haiku 5.5 | `high` | 80.4% | 68.6% | 234.3k | $1.15 |
| MiniMax M3.1 Flash | `high` | 79.1% | 68.6% | 634.1k | $3.27 |
| GLM 5.3 Flash | `high` | 75.2% | 62.7% | 186.4k | $1.51 |
{{< /score-tab >}}
{{< /score-tabs >}}
{{< /eval-disclosure >}}

## Try Evals in v0.10.1

Grab [v0.10.1](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.10.1) and import a Harbor, Inspect AI, Promptfoo, Parquet, or JSON/JSONL run right next to your local OpenTelemetry data.
[The README](https://github.com/CtrlSpice/otel-desktop-viewer#getting-started) has install instructions for Homebrew, Docker, `go install`, and prebuilt binaries.
Issues and PRs are welcome, as always.

## What's next

I am pointing `o11y-bench` at `otel-desktop-viewer`'s upcoming MCP server next.
Gemma already showed me where smaller models get stuck, so I am curious whether a small set of database-backed tools can keep the token savings while giving them better guardrails.

More on that soon.
