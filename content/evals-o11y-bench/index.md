+++
date = '2026-12-17T12:00:00-07:00'
draft = true
title = "Introducing Evals in otel-desktop-viewer"
description = "(by running Grafana's own benchmark)"
summary = "(by running Grafana's own benchmark)"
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
With [v0.10.0](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.10.0), you get one binary on your laptop to inspect your OpenTelemetry data and compare agent runs in the same place.

It's easier to show than tell, so let's walk through a real eval run against... `otel-desktop-viewer` (meta, right?).
I ran Grafana's open-source [o11y-bench](https://github.com/grafana/o11y-bench) against my viewer and loaded Grafana's [published results](https://huggingface.co/datasets/grafanalabs/o11y-bench-leaderboard) right beside mine.

Spoiler: across 11 matched model runs, agents querying `otel-desktop-viewer` used 20% to 75% fewer tokens (median 45%), with comparable pass rates on both stacks.
Except Gemma 4 31B.
Little Gemma chose violence, but more on that later.

## What on earth is an o11y-bench?

It's an open-source observability [benchmark](https://grafana.com/blog/o11y-bench-open-benchmark-for-observability-agents/) from Grafana.
Credit where it's due: this benchmark slaps.
Grafana ate and left no crumbs.
The suite pairs simulated microservice telemetry with [64 tasks](https://o11ybench.ai/tasks/).
A coding agent investigates the data to figure out what broke, which service slowed down, or what the error rate was.

Of those 64 tasks, 51 were directly applicable to `otel-desktop-viewer`.
I skipped the other 13, which test Grafana-specific features like building dashboards and managing datasources.
Both stacks are scored on those same 51 tasks, run 3 times each (k = 3).

{{< lulu-note title="What do k = 3, Pass@1, and Pass^3 mean?" pose="head-tilt" collapsible=true >}}
- **k = 3:** Every task runs 3 times. Across 51 tasks, that is 153 attempts.
- **Pass@1:** How often a single attempt passes. If 102 of 153 attempts pass, Pass@1 is 66.7%.
- **Pass^3:** How often a task passes all 3 attempts. Passing twice and failing once still fails the task, so lucky runs cannot hide flakiness.
{{< /lulu-note >}}

## Alright, what is Harbor?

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
In `otel-desktop-viewer`, all 30 runs share one workspace.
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

Prometheus extrapolates rates across scrape windows, and Tempo estimates percentiles from bucketed histograms.
`otel-desktop-viewer` queries the raw telemetry directly in DuckDB, so it computes exact counts and rates instead.
`o11y-bench`'s answer key expects Grafana's estimates, so on 6 tasks an agent can nail the exact number and still get marked wrong.
That is why the table below has three tabs.

{{< lulu-note title="What do Clean-45, Reconciled-51, and Stock-51 mean?" pose="happy" side="right" collapsible=true >}}
- **Clean-45:** The 45 tasks where both stacks agree.
- **Reconciled-51:** All 51 tasks, crediting an `otel-desktop-viewer` attempt when it matched the exact raw number and passed every other check (Grafana keeps its own native scores).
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

Most of the table went my way, and the small gaps on Claude Haiku 5.5 (`high`) and DeepSeek V4.1 Flash (`low`) were close partial-credit misses (DeepSeek flips back at its other reasoning settings anyway).

Then there is Gemma 4 31B (`low`), which dropped nearly 20 points on `otel-desktop-viewer`.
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
On my CLI, a wrong flag dumped `--help` and an empty search came back blank, leaving it stuck retrying the same log search four times before quitting early.

Honestly, this is what I wanted the benchmark to catch.
Big models power through rough tool feedback by dropping straight into SQL, so you never notice the cracks.
Small models find every one of them.
When a search comes back empty, my CLI (and the MCP server I am building) should return a hint about what to try next instead of an empty table.

## Why one local tool uses fewer tokens

Grafana's `o11y-bench` setup runs locally too, spinning up Prometheus, Loki, Tempo, Grafana, and `mcp-grafana` in Docker Compose.
That mirrors how most production observability stacks work: separate services, separate query languages.

`otel-desktop-viewer` makes a different trade-off: one binary and one DuckDB file holding everything together.
I wanted to see how far that single-tool design could go.

Part of the token gap is surface area.
`mcp-grafana` exposes tools for Prometheus, Loki, Tempo, and Grafana itself, so every turn starts 12k to 19k input tokens heavier (`20.2k` vs `7.2k` on Qwen 3.8 Max, `29.5k` vs `10.8k` on Claude Haiku 5.5).
My runs just hand the agent `bash` and a 68-line `SKILL.md`.

The rest happens once the agent starts querying.
Take one task where Qwen 3.8 Max passed on both stacks, finding which services and operations had error spans over the last day:

| Metric | `otel-desktop-viewer` | Grafana (`mcp-grafana`) |
| --- | ---: | ---: |
| Turn 1 input | `7.9k` | `20.2k` |
| Discovery and doc calls | `1` (`SKILL.md`) | `4` (`list_datasources` ×2, `get_tempo_traceql_docs` ×2) |
| Total tool calls | `4` | `15` |
| Peak context per turn | `11.1k` | `114.2k` |
| Total tokens | `48.2k` | `779.0k` |

On Grafana, Qwen spent four calls finding datasources and reading TraceQL docs before running a single telemetry query.
Then Tempo metrics, trace searches, and two raw traces pushed the context window past `107k` before it even checked Loki.

With `otel-desktop-viewer`, DuckDB did the `GROUP BY` inside the database and handed back a small table.
Context barely moved from `7.9k` to `11.1k`.

Putting everything in one database also means that when `otel-desktop-viewer` gets an MCP server, it only needs a handful of tools instead of one toolset per service.

One laptop running DuckDB is not trying to replace a production Grafana cluster.
Still, a single machine already handles six full days of ORCA-Bench microservice telemetry cleanly, which is plenty for local dev, CI evals, and multi-day incident windows.
One local tool goes a lot further than I expected.

<!-- WIP: prose edited down to here. Sections below are still draft notes. -->

## Keeping the test fair

1. What I kept vs skipped:
   - 1a. Kept all 51 shared telemetry tasks (none of which ask for PromQL, LogQL, or TraceQL).
   - 1b. Skipped the 13 Grafana-only tasks (7 dashboard-building and 6 API tasks, like listing datasources or editing panels).
2. Prompt parity:
   - 2a. Same scenario-clock system prompt.
   - 2b. No spoon-fed CLI flags, just `--help` and the shipped `SKILL.md`.
3. Setup difference:
   - 3a. Five running servers and Docker Compose collapsed into a single pre-imported DuckDB file.
   - 3b. Note plainly where inference providers differed across runs (for example, Grafana ran DeepSeek on Fireworks while I ran `opencode-go`).
4. Why `Stock-51` sits slightly lower than `Reconciled-51`:
   - 4a. On six tasks, Prometheus's built-in rate math disagrees with the exact raw events.
   - 4b. Walk through one clear example in prose (`promql-retry-drain-rate`, quoting the exact task wording beside `0.0100/s` vs `0.0125/s`).
   - 4c. State in one sentence how the six conflicts were identified and mention the `Stock-51` split once in prose.
   - 4d. Put all six mismatch tasks in a collapsible note.

{{< eval-disclosure summary="Full 19-run otel-desktop-viewer lineup (12 models, with 51-task API costs)" toggle="Show 12 models" footnote="Gemini 4 Hydrogen (`low`) counts 152/153 valid graded trials (134/135 in `Clean-45`) with one grading error excluded. Three timeout trials count as failures in the 153-trial denominator (Qwen 3.8 27B `none` x2 and Gemma 4 31B `low` x1), while the other 16 runs finished with zero exceptions." >}}
{{< score-tabs id="all-odv-runs" label="All 19 otel-desktop-viewer v0.10.0 eval runs" effortMode="column" effortDefaults="DeepSeek V4.1 Flash:max,Qwen 3.8 27B:xhigh" >}}
{{< score-tab label="Clean-45" note="45 shared tasks with no Prometheus or Tempo rate-math conflict (135 attempts per run)." >}}
| Model | Reasoning | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
| --- | --- | ---: | ---: | ---: | ---: |
| Gemini 4 Neon | `medium` | 98.5% | 95.6% | 166.2k | $36.68 |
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
{{< score-tab label="Reconciled-51" note="51 shared tasks (153 attempts per run) after deterministic 1.5% relative-tolerance reconciliation." >}}
| Model | Reasoning | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
| --- | --- | ---: | ---: | ---: | ---: |
| Gemini 4 Neon | `medium` | 96.1% | 92.2% | 166.2k | $36.68 |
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
{{< score-tab label="Stock-51" note="51 shared tasks (153 attempts per run) scored against unmodified Prometheus and Tempo QueryFact targets." >}}
| Model | Reasoning | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
| --- | --- | ---: | ---: | ---: | ---: |
| Gemini 4 Neon | `medium` | 88.9% | 86.3% | 166.2k | $36.68 |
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

## Try Evals in v0.10.0

1. Link to the `v0.10.0` release notes and README to import Harbor, Inspect AI, Promptfoo, Parquet, or JSON/JSONL runs locally.

## What's next

1. Using `o11y-bench` to test and improve `otel-desktop-viewer`'s upcoming MCP server (no premature feature previews).
