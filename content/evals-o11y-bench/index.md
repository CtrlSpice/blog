+++
date = '2026-12-17T12:00:00-07:00'
draft = true
title = "Introducing Evals in otel-desktop-viewer"
description = "(by running Grafana's own benchmark)"
summary = "(by running Grafana's own benchmark)"
tags = ['OpenTelemetry', 'otel', 'otel-desktop-viewer', 'duckdb', 'evals', 'o11y-bench']
author = 'Mila Ardath'
# [cover]
#   image = ""
#   relative = true
#   alt = ""
#   hiddenInSingle = true
#   hiddenInList = false
+++

[otel-desktop-viewer](https://github.com/CtrlSpice/otel-desktop-viewer) is a single-binary local OpenTelemetry viewer backed by DuckDB.
I may have mentioned it a couple of times.
You point your traces, metrics, and logs at it, and both you and your coding agent can inspect them right on your laptop.

In [v0.10.0](https://github.com/CtrlSpice/otel-desktop-viewer/releases/tag/v0.10.0), I added an Evals workspace so you can import, inspect, and compare agent runs locally.
Instead of giving you a feature tour on toy data, I wanted to use it on a real question.
I ran Grafana's open-source [o11y-bench](https://github.com/grafana/o11y-bench) against `otel-desktop-viewer` and loaded Grafana's published results right beside mine.

Grafana built `o11y-bench` to measure how well coding agents investigate incidents across Grafana, Prometheus, Loki, Tempo, and `mcp-grafana`.
I did not expect a single DuckDB binary to keep up with Grafana's five-service stack.
It did, and for a fraction of the tokens.

## How otel-desktop-viewer held up on o11y-bench

- Explain what `o11y-bench` tests in two or three plain sentences, noting that I ran the `51` shared telemetry tasks across `k = 3` trials per task.
- Show the strict 1-to-1 twins table (same model, same thinking effort, same tasks) using score tabs (`Clean-45` | `Reconciled-51` | `Stock-51`) with a collapsible note underneath explaining how I reconciled the six mismatch tasks against `Stock-51`.
- Show my stock `qwen3.8-27b` runs beside Grafana's fine-tuned `o11y-qwen-v25` (with score tabs and a collapsible reconciliation note), plus my full `v3` lineup (keeping `gemini-4-neon@medium` standalone on my board, never paired 1-to-1 with Grafana's pulled `argon` run).
- Highlight the main takeaways in plain English: every matched model used `20%` to `68%` fewer tokens, priced twins cost `54%` to `80%` less, and stock `qwen3.8-27b@medium` edged out Grafana's fine-tune at medium effort.
- State the honest caveats right beside the wins: small models designed for further training (`gemma-4-31b-it@low`) still trail Grafana, Grafana's fine-tuned `o11y-qwen-v25@high` beats stock `qwen3.8-27b@high`, and `claude-haiku-5-5@high` and `deepseek-v4.1-flash@low` trade a few pass points for steep token and cost reductions.

## Why one database uses fewer tokens

- Frame the architectural trade-off fairly: Grafana's five-service stack is built for distributed production scale, so traces, metrics, and logs each grew their own query language.
- On a laptop or in CI, keeping all three signals in one DuckDB file lets your agent speak one SQL dialect through one CLI instead of translating across three languages.
- Walk through one real task side by side (using `cli-flow` / `agent-session` steps if helpful, deciding on screenshots after prose and tables settle) so you can see how fewer discovery calls and retries play out in practice.
- Share the surprise I spotted in the `qwen3.8-27b` thinking sweep: turning thinking off (`none`) actually cost me more money than leaving thinking on, because the model flailed through more tool calls and tripled its context tokens.

## Keeping the test fair

- List what I kept (`51 / 64` shared telemetry tasks, `0 / 64` mention PromQL, LogQL, or TraceQL) and what I skipped (`13` Grafana-only tasks: `7` dashboard JSON editing + `6` Grafana API catalog checks).
- Explain how I matched prompt parity: I kept Grafana's exact scenario-clock system prompt (swapping only the stack name), spoon-fed zero CLI flags, and relied strictly on `--help` and the shipped `68`-line `SKILL.md`.
- Show how five running servers and Compose overlays collapsed into one `25.30 MiB` OTLP JSONL import into a single DuckDB file.
- Explain why `Clean-45`, `Reconciled-51`, and `Stock-51` differ on six tasks: walk through one clear example in prose (Prometheus `extrapolatedRate()` `+25%` 5-minute scaling giving `0.0125/s` vs exact raw `0.0100/s`) and put all six mismatch tasks in a collapsible note.

## Try Evals in v0.10.0

- Point readers to the `v0.10.0` release notes and README so you can import your own Promptfoo, Inspect AI, Harbor, or CSV/JSONL runs locally.
- Tease my next post on Schema `v30` search and six full days of ORCA-Bench data on one machine.
