+++
title = 'About'
# Keep the About page out of the home post list and off the post chrome:
# no date/reading-time meta, and no hire CTA (the page already ends with
# contact info).
hiddenInHomeList = true
hidemeta = true
hideCTA = true

# Keep this page out of the RSS feed: it's a page, not a post, and has
# no business showing up in a feed reader.
hiddenInRss = true
+++

![Mila smiling on the shore of Lake Louise in Banff, wearing a dark hoodie and backpack with a trekking pole in hand and snow-capped mountains behind turquoise water.](mila-lake-louise.jpg)

I'm Mila (they/them), a systems engineer living in Squamish, BC.
Most of my work goes into [otel-desktop-viewer](https://github.com/CtrlSpice/otel-desktop-viewer), a local OpenTelemetry viewer backed by DuckDB.

## What I've built lately

- An interactive Model Context Protocol (MCP) App that streams binary Apache Arrow charts straight from DuckDB into chat.
- MCP debugging tools and a built-in eval view for comparing runs, tuned on Grafana's `o11y-bench` so agents match its accuracy across 36 model configs in 65% fewer tokens and 30% less wall time.
- Custom C/C++ DuckDB extensions that stream Arrow and Parquet Variant end to end, preserving strict types and 64-bit integers from ingest to zero-copy browser views.
- A cross-signal query compiler and postings index tuned around DuckDB Variant shredding, searching 50M+ telemetry rows inside a 2 GB memory cap with zero disk spill.

## Other projects and hobbies

{{< side-figure src="qwen-pelican.png" alt="Pixel art of an unbothered capybara in a purple headband eating grass while a pelican tries to swallow its head." side="right" align="end" width="240" height="160" pixel="true" >}}
- [bargeboard](https://github.com/CtrlSpice/bargeboard), an OpenTelemetry Collector for Formula 1 timing data
- Signal processing for earbuds tuned to reverse-slope hearing loss
- Formal verification of stateful systems, apparently
- A broken robot vacuum waiting to become a rover
- Year-round cargo bike life
- Fibre craft and pixel shenanigans
{{< /side-figure >}}

## Looking for my next role

Remote in Americas time zones, working on agent observability, observability, or developer tooling.
If my work looks like a fit for your team, get in touch below.

{{< social >}}
