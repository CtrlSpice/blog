+++
date = '2026-12-17T12:00:00-07:00'
draft = true
title = "Introducing Evals in otel-desktop-viewer"
description = "(by running Grafana's own benchmark)"
summary = "(by running Grafana's own benchmark)"
tags = ['OpenTelemetry', 'otel', 'otel-desktop-viewer', 'duckdb', 'evals', 'o11y-bench', 'grafana', 'prometheus', 'loki', 'tempo', 'mcp-grafana']
author = 'Mila Ardath'
# [cover]
#   image = ""
#   relative = true
#   alt = ""
#   hiddenInSingle = true
#   hiddenInList = false
+++

<!--
Audience:
- Primary reader: Working developers who use coding agents day to day, know roughly what traces, metrics, and logs are, and do not live inside eval benchmarks or Prometheus internals. Main prose and Lulu callout boxes are written for them.
- Secondary reader: Observability, SRE, and AI-eval engineers (including Grafana folks) who will scrutinize methodology and numbers. Score-tabbed tables, collapsible reconciliation notes, and "Keeping the test fair" give them every receipt without slowing down the main read.
-->

So, [my local OpenTelemetry viewer](https://github.com/CtrlSpice/otel-desktop-viewer) does evals now.
With [v0.10.0](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.10.0), you get one binary on your laptop to inspect your telemetry and compare agent runs in the same place.

It's easier to show than tell, so let's walk through a real eval run against... `otel-desktop-viewer` (meta, right?).
I ran Grafana's open-source [o11y-bench](https://github.com/grafana/o11y-bench) against my viewer and loaded Grafana's [published results](https://huggingface.co/datasets/grafanalabs/o11y-bench-leaderboard) right beside mine.

Spoiler: across 11 matched model runs, agents querying `otel-desktop-viewer` used 20% to 75% fewer tokens (median 45%), with comparable pass rates on both stacks.

Except Gemma 4 31B.
Little Gemma chose violence.

## What on earth is an o11y-bench?

It's an open-source observability [benchmark](https://grafana.com/blog/o11y-bench-open-benchmark-for-observability-agents/) from Grafana.
Credit where it's due: this benchmark slaps.
Grafana ate and left no crumbs.

The suite pairs simulated microservice telemetry with [64 tasks](https://o11ybench.ai/tasks/).
A coding agent investigates the data to figure out what broke, which service slowed down, or what the error rate was.

Of those 64 tasks, 51 were directly applicable to `otel-desktop-viewer`.
I skipped the other 13, which test Grafana-specific features like building dashboards and managing datasources.
Both stacks are scored on those same 51 tasks, run 3 times each (k = 3).

{{< lulu-note title="What do k = 3, Pass@1, and Pass^3 mean?" pose="head-tilt" >}}
- **k = 3:** Every task runs 3 times. Across 51 tasks, that is 153 attempts.
- **Pass@1:** How often a single attempt passes. If 102 of 153 attempts pass, Pass@1 is 66.7%.
- **Pass^3:** How often a task passes all 3 attempts. Passing twice and failing once still fails the task, so lucky runs cannot hide flakiness.
{{< /lulu-note >}}

### Alright, so what is Harbor?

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
One command pulls the whole run into `otel-desktop-viewer`:

```sh
otel-desktop-viewer import ./harbor-job
```

## From Harbor to otel-desktop-viewer

Out of the box, `harbor view` browses one local jobs folder at a time.
You can filter a run's rollouts to a task, open a single trial, and inspect its reward, tokens, timing, and trajectory.
Comparing 19 of my runs beside 11 from Grafana's published leaderboard means bouncing between folders, scripts, and web tables.

Once you import those same runs into `otel-desktop-viewer`, all 30 sit in one workspace next to the telemetry they queried.
These six screenshots follow one run (`v3-gemini-4-neon-medium-k3`), one task (`traceql-cross-service-analysis`), and one trial (`mtBc4Xi`) from Harbor into the viewer and straight to the trace it cited.

{{< screenshot-gallery label="From Harbor to otel-desktop-viewer across one shared trial and trace" >}}
  {{< screenshot-slide
    src="/images/evals-o11y-bench/01-harbor-rollouts-dark.webp"
    lightSrc="/images/evals-o11y-bench/01-harbor-rollouts-light.webp"
    width="1680"
    height="960"
    caption="harbor view: Rollouts for v3-gemini-4-neon-medium-k3 filtered to traceql-cross-service-analysis (3 passing trials)."
    alt="Harbor view Rollouts tab for v3-gemini-4-neon-medium-k3 filtered to traceql-cross-service-analysis, showing three opencode gemini-4-neon trials (6VY3N6J, Dof8MU4, and mtBc4Xi), all scoring 1.00 with durations from 1m 45s to 2m 4s and costs from $0.15 to $0.20." >}}
  {{< screenshot-slide
    src="/images/evals-o11y-bench/02-harbor-trajectory-dark.webp"
    lightSrc="/images/evals-o11y-bench/02-harbor-trajectory-light.webp"
    width="1680"
    height="960"
    caption="harbor view: Trajectory summary for traceql-cross-service-analysis__mtBc4Xi (98,290 tokens, $0.15, 1m 45s)."
    alt="Harbor view Trajectory tab for trial traceql-cross-service-analysis__mtBc4Xi showing reward 1.00, cost $0.15, a token bar totalling 98,290 tokens, a timing bar totalling 1m 45s, and step 1 of the 8-step trajectory." >}}
  {{< screenshot-slide
    src="/images/evals-o11y-bench/03-odv-overview-dark.webp"
    lightSrc="/images/evals-o11y-bench/03-odv-overview-light.webp"
    width="1680"
    height="960"
    caption="otel-desktop-viewer: Evals overview comparing Pass^k (%) against tokens across all 30 imported runs."
    alt="otel-desktop-viewer Evals overview with the right inspector collapsed, plotting Pass^k (%) against total tokens across 30 runs from Claude, DeepSeek, Gemini, Gemma, GLM, GPT, MiniMax, and Qwen, above the run list and case table for v3-gemini-4-neon-medium-k3." >}}
  {{< screenshot-slide
    src="/images/evals-o11y-bench/04-odv-compare-dark.webp"
    lightSrc="/images/evals-o11y-bench/04-odv-compare-light.webp"
    width="1680"
    height="960"
    caption="otel-desktop-viewer: Compare view pairing v3-gemini-4-neon-medium-k3 (purple) against v3-qwen3-8-max-medium-k3 (orange)."
    alt="otel-desktop-viewer Compare view with the left sidebar collapsed, showing purple bars for v3-gemini-4-neon-medium-k3 and orange bars for v3-qwen3-8-max-medium-k3. traceql-cross-service-analysis is expanded at 22 steps vs 32 steps with both runs at 1.00 (3/3 pass), alongside the Results pane showing reward, shared prompt, and Neon's output." >}}
  {{< screenshot-slide
    src="/images/evals-o11y-bench/05-odv-trial-dark.webp"
    lightSrc="/images/evals-o11y-bench/05-odv-trial-light.webp"
    width="1680"
    height="960"
    caption="otel-desktop-viewer: Trial 3 (mtBc4Xi) with folded bash groups, token breakdown, cost, and the cited trace ID."
    alt="otel-desktop-viewer Trial 3 detail for traceql-cross-service-analysis with the left sidebar collapsed. The tree expands folded tool-call groups including skill, bash [2], bash [4], and the google/gemini-4-neon response. The right pane shows cited trace ID d3968e161942dfcfb46eb31405e6bdcb, duration 1.8 minutes, 98,290 tokens (96,052 in, 2,238 out, 69,278 cached), and cost $0.1454." >}}
  {{< screenshot-slide
    src="/images/evals-o11y-bench/06-odv-trace-dark.webp"
    lightSrc="/images/evals-o11y-bench/06-odv-trace-light.webp"
    width="1680"
    height="960"
    caption="otel-desktop-viewer: Waterfall for cited trace d3968e161942dfcfb46eb31405e6bdcb with order-service at 10.982 s."
    alt="otel-desktop-viewer Traces waterfall for trace d3968e161942dfcfb46eb31405e6bdcb with the left sidebar collapsed, showing four unclipped spans: POST /api/orders in webapp (15.253 s), route /api/orders in api-gateway (13.728 s), selected handle POST /api/orders in order-service (10.982 s), and call payment-service in payment-service (25.000 ms), plus the Span properties pane." >}}
{{< /screenshot-gallery >}}

I used Harbor here to match Grafana's setup.
`otel-desktop-viewer` also imports runs from [Inspect AI](https://inspect.aisi.org.uk/), [Promptfoo](https://www.promptfoo.dev/), Parquet, and JSON/JSONL.

## How otel-desktop-viewer held up on o11y-bench

Across the 7 models tested at matched thinking effort on both stacks (11 exact pairs total), `otel-desktop-viewer` matched or beat Grafana on Clean-45 pass rates for most pairs while cutting tokens per trial by 20% to 75%.
Six of the 51 tasks hit Prometheus or Tempo math differences that I break down later, leaving 45 clean tasks (Clean-45) for the headline pass rates.

{{< score-tabs id="twins-comparison" label="Exact model pair comparison across scoring views" paired=true effortMode="pair" effortDefaults="DeepSeek V4.1 Flash:max,Qwen 3.8 27B:high" topLabel="otel-desktop-viewer" bottomLabel="Grafana" caption="Cross-stack tables compare tokens per trial instead of dollars because API prices rose between Grafana's runs and mine, inference providers differ, and several Grafana runs have no recorded cost." >}}
{{< score-tab label="Clean-45" note="45 shared tasks with no Prometheus or Tempo rate-math conflict (135 attempts per run)." >}}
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
{{< score-tab label="Reconciled-51" note="51 shared telemetry tasks (153 attempts per run), pairing reconciled otel-desktop-viewer scores against Grafana's native Stock-51 baseline." >}}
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
{{< score-tab label="Stock-51" note="51 shared telemetry tasks (153 attempts per run) scored directly against unmodified Prometheus and Tempo QueryFact targets." >}}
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

{{< score-note summary="How Clean-45, Reconciled-51, and Stock-51 differ" >}}
- **Clean-45** (`45` tasks, `135` trials per run): All shared telemetry tasks with no Prometheus or Tempo rate-math conflict against raw generated telemetry.
- **Reconciled-51** (`51` tasks, `153` trials per run): Applies deterministic offline reconciliation (`1.5%` relative tolerance), flipping a trial from `0` to `1` only when the agent quoted the exact raw-seed value and passed every other rubric criterion. Grafana rows keep their native `Stock-51` score because Grafana runs are graded against Grafana's own Prometheus and Tempo targets.
- **Stock-51** (`51` tasks, `153` trials per run): Unadjusted scores from upstream `grading/helpers.py`, including the `6` mismatch tasks where Prometheus `extrapolatedRate()`, mid-window series creation, `1m` subquery rounding, or Tempo histogram approximation diverges from exact raw DuckDB counts.
{{< /score-note >}}

{{< eval-disclosure summary="Full 19-run otel-desktop-viewer lineup (12 models, with 51-task API costs)" toggle="Show 12 models" footnote="Gemini 4 Hydrogen (`low`) counts 152/153 valid graded trials (134/135 in `Clean-45`) with one grading error excluded. Three timeout trials count as failures in the 153-trial denominator (Qwen 3.8 27B `none` x2 and Gemma 4 31B `low` x1), while the other 16 runs finished with zero exceptions." >}}
{{< score-tabs id="all-odv-runs" label="All 19 otel-desktop-viewer v0.10.0 eval runs" effortMode="column" effortDefaults="DeepSeek V4.1 Flash:max,Qwen 3.8 27B:xhigh" >}}
{{< score-tab label="Clean-45" note="45 shared tasks with no Prometheus or Tempo rate-math conflict (135 attempts per run)." >}}
| Model | Thinking | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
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
| Model | Thinking | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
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
| Model | Thinking | Pass@1 | Pass^3 | Tokens / trial | 51-task cost |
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

1. Where Grafana leads (outline notes to expand):
   - 1a. `gemma-4-31b-it@low` trails by 19.2 points.
   - 1b. `claude-haiku-5-5@high` and `deepseek-v4.1-flash@low` trade pass points for lower token use.

## Why one database uses fewer tokens

1. One real task side by side first:
   - 1a. Walk through both runs using step tabs.
   - 1b. Show the difference in discovery calls and retries before any theory.
2. Why the token gap happens:
   - 2a. Grafana's stack splits traces, metrics, and logs across separate services and query languages.
   - 2b. `otel-desktop-viewer` keeps all three in one DuckDB file behind one CLI and one SQL dialect.
   - 2c. The Grafana runs used established query languages (PromQL, LogQL, TraceQL), whereas the `otel-desktop-viewer` runs learned the CLI cold from `--help` and a 68-line `SKILL.md`.
3. Scale reality check:
   - 3a. One machine running `otel-desktop-viewer` already handles six full days of ORCA-Bench microservice telemetry without trouble.
   - 3b. That covers most dev runs, CI evals, and multi-day incident windows.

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

## Try Evals in v0.10.0

1. Link to the `v0.10.0` release notes and README to import Promptfoo, Inspect AI, Harbor, or CSV/JSONL runs locally.
2. Quick teaser for my next post on agentic tracing visualization.
