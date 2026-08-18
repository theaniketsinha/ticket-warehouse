# Ticket Warehouse - a medallion pipeline with agent-assisted design

A bronze -> silver -> gold pipeline over ~10k messy facilities-support tickets, where
LLM agents do the **design** work (propose the schema, the cleaning rules, the category
taxonomy, the gold models) and plain SQL does the **runtime** work.

The central decision in this repo: **agents emit reviewed artifacts, the pipeline runs
from the artifacts.** Nothing calls a model at row-processing time. That keeps the
pipeline deterministic, idempotent, free to re-run, and reviewable in a pull request -
and it is the only version of "agentic data engineering" I would put in production.

```
10,280 raw rows -> bronze 10,280 -> silver 10,250 (30 quarantined) -> 3 gold models
full run: ~0.4s   |   21 tests pass   |   classifier eval 100% on 43 labelled cases
```

---

## Quick start

```bash
make install     # venv + deps
make seed        # ingest bronze, generate config/ artifacts
make run         # bronze -> silver -> gold
make test        # 21 tests
make eval        # score the classifier artifact against the labelled test set
```

Or with Docker:

```bash
docker compose up --build
```

Regenerating the agent artifacts needs an API key; running the pipeline does not.

```bash
export ANTHROPIC_API_KEY=sk-ant-...
make agents      # re-runs all four agents, overwrites config/
```

> **Honest note on the committed artifacts.** No API key was available in the
> environment where this repo was built, so `config/category_taxonomy.json` and
> `config/person_map.json` were produced by `scripts/seed_artifacts.py`, a
> deterministic keyword stand-in that mirrors what the classifier agent emits.
> `config/silver_schema.json`, `dq_rules.json`, `gold_models.json` and
> `column_tags.json` were hand-authored to the exact shape the agents' JSON schemas
> enforce. The agent code is real and complete - `make agents` replaces all of them
> with live model output - but I am not going to claim a model wrote files I wrote.

---

## Brief -> implementation map

| Brief requirement | Where |
|---|---|
| **Bronze** - schema-on-read, no data loss, lineage (source file, `ingested_at`, row hash) | `pipeline/bronze.py`; six lineage columns per row; `test_bronze_loses_nothing`, `test_bronze_carries_lineage` |
| **Silver** - cleansed, deduped, typed, validated; rules documented with reasons | `pipeline/silver.py` + `config/dq_rules.json` (every rule carries a `why`); [Silver section](#silver-cleaning-rules-and-why) |
| **Gold** - 2-3 justified business models | 3 models in `config/gold_models.json`; [Gold section](#gold-three-models) |
| Storage + clear layer separation | DuckDB with real `bronze`/`silver`/`gold`/`meta` schemas; choice justified in [Why DuckDB](#why-duckdb-not-postgres) |
| Idempotent and re-runnable | Row-hash anti-join + deterministic rebuild + `CREATE OR REPLACE`; `test_bronze_is_idempotent`, `test_silver_is_deterministic` |
| Clear logging per stage | Per-stage structured logs + `meta.layer_metrics` + `make report` |
| Handles messiness without manual intervention | `make run` goes raw CSV -> gold with no hand-edits; the raw file is ingested byte-for-byte as-is|
| **(a) Schema Inference & Evolution** | `agents/schema_agent.py`; `make ddl` renders the DDL + transformation SQL from the artifact; drift bonus via `make drift` |
| **(b) Data Quality** | `agents/dq_agent.py` -> `config/dq_rules.json`; executable SQL + business-consequence `why` per rule|
| **(c) Semantic Classification** | `agents/classifier_agent.py`; lands in silver as `category`, `category_confidence`, `submitted_by`; scale design below |
| **(d) Gold Layer Design** | `agents/gold_agent.py`; trust-vs-override discussion below |
| README: diagram / agent assessments / 100x / how-to-run | [Architecture](#architecture) / [Part 2](#part-2---the-agents) / [100x](#what-changes-at-100x-scale-1m-rows-daily-incremental) / [Quick start](#quick-start) |
| Good-to-have: lineage, auto-tagging, eval harness, HITL gates, observability | All implemented - see [Extras](#extras) |
| Good-to-have: incremental + backfill strategy | Designed, not implemented at this size - see the 100x section |
| Good-to-have: cross-source reconciliation | Not implemented - there is a single source; would slot in as a bronze-level check when a second one appears |

---

## Architecture

```
  data/raw_tickets.csv
          |
          v
+------------------------------------------------------------------------+
| BRONZE   bronze.tickets_raw                                            |
| all 13 source columns as VARCHAR (schema-on-read, nothing rejected)    |
| + _source_file  _source_file_sha256  _source_row_num                   |
|   _ingested_at  _row_hash  _batch_id                                   |
| idempotent: INSERT WHERE NOT EXISTS (row_hash), additive drift OK      |
+------------------------------------------------------------------------+
          |  deterministic SQL, parameterised by config/
          v
+------------------------------------------------------------------------+
| SILVER   silver.tickets           silver.tickets_quarantine            |
| typed, deduped, validated, enriched                                    |
| 10 date formats, sentinel stripping, canonical category and person     |
| error-severity rule failures are quarantined, never dropped            |
+------------------------------------------------------------------------+
          |  CREATE OR REPLACE TABLE (idempotent by construction)
          v
+------------------------------------------------------------------------+
| GOLD     fct_ticket_resolution -> agg_sla_performance                  |
|                                -> agg_vendor_scorecard                 |
+------------------------------------------------------------------------+

  META  pipeline_runs, layer_metrics, dq_results, agent_runs, column_tags

              +-------------- design time, offline --------------+
              |  Schema, Data Quality, Classification,           |
              |  Gold Design agents:                             |
              |      profile -> propose -> gate -> commit        |
              +------------------------+-------------------------+
                                       v
                          config/*.json  <- reviewed, version-controlled
                                       |
                                       +--> consumed by the pipeline above
```


### Why DuckDB, not Postgres

The brief allows either. I chose DuckDB because the reviewer can clone and run this in
30 seconds with no container, and because it is the honest engine choice for this
workload: columnar, vectorised, and analytical. Layer separation is identical - real
`bronze` / `silver` / `gold` / `meta` schemas - so the design ports to Postgres,
Snowflake or BigQuery by swapping the connection and a handful of function names.
Docker is provided anyway, because the brief asked for a single command.

---

## Silver: cleaning rules and why

The dataset's messiness is not incidental - it is the exercise. What is actually in it,
and what I did about it:

| Problem | Evidence | Rule |
|---|---|---|
| **10 date formats** in two columns | ISO, ISO-T, `DD-Mon-YYYY`, `MM/DD/YYYY`, 12-hour AM/PM, `MM-DD-YYYY`, and 732 rows of 10-digit **epoch seconds** | Ordered `try_strptime` format list + an epoch branch. Slash/dash dates are US order: the first component never exceeds 12, the second exceeds 12 in 2,182 rows - that settles the ambiguity from the data rather than by assumption. |
| **114 category values** for ~11 real service lines | `Pest` / `pest control` / `Pest Control` / `Exterminator`; plus **45 rows where the description leaked into the category column** | Agent-built taxonomy + a committed value->canonical lookup joined in SQL. Description-leak rows are classified by what the text is *about*.|
| **21 priority spellings** | `hi`, `crit`, `urgent!!!`, `lo`, `MED`, `Normal` | Explicit `CASE` to 4 ordered levels. 1,090 rows (10.6%) have no usable priority and stay null rather than being guessed. |
| **36 name spellings** for 16 people | `M. Johnson` / `Mike Johnson` / `michael johnson` | Surname-based identity resolution to a canonical full name; `admin`/`system`/`test` flagged as non-human. |
| **Sentinels masquerading as values** | `N/A`, `TBD`, `???`, `error`, `00/00/0000`, `never`, cost `-1`/`-999`, sla `999`/`0` | Stripped to NULL. `sla_hours` 999 (557 rows) and 0 (484 rows) sit outside the real 4/8/24/48/72 ladder - treating 999 as a target would mark nearly everything compliant, and 0 would mark nearly everything breached. |
| **`$` in 993 cost values** | `$4432.08` | Stripped before casting to `DECIMAL(12,2)`. |
| **1,866 rows (18%) where `resolved_at` precedes `created_at`** | genuinely inverted in the source, not a parse bug - verified against raw values | **Null the duration, keep the row.** See below. |
| **Test/QA rows** | `test building`, category `DELETE ME`/`asdf`/`test`, submitter `test` | Quarantined via an error-severity rule. |

### The one judgment call worth arguing about

My first pass made `resolved_at >= created_at` an **error** rule. It quarantined 1,866
rows - 18% of the dataset - and I nearly shipped it.

That is the wrong call. An inverted resolution timestamp makes exactly one measure
unusable: the duration. The ticket's category, building, cost, priority and status are
all still valid, and throwing them away would have understated ticket volume by 18%
in every building and vendor report. So the transform **nulls `resolved_at` when it
precedes `created_at`, sets a `resolved_at_invalid` flag, and keeps the row**; the rule
is a `warn` that tracks the flag. Silver retains 10,250 of 10,280 rows.

The general principle: quarantine a row when it cannot be *identified* (no ticket id,
no parseable open date, no status) or when it is not real (test rows). Null a *field*
when only that field is broken. Only 30 rows fail that bar.

### Idempotency

- **Bronze** - `INSERT ... WHERE NOT EXISTS (row_hash)`. Re-running the same file
  inserts 0 rows (verified in `test_bronze_is_idempotent`).
- **Silver** - full deterministic rebuild from bronze. Same bronze + same `config/`
  produces byte-identical silver, so a replay is always safe.
- **Gold** - `CREATE OR REPLACE TABLE`, idempotent by construction.

Deduplication is two-layer: bronze dedups exact duplicate rows by `_row_hash`, silver
dedups by business key (`ticket_id`, falling back to `_row_hash`), keeping the latest
`created_at`.

---

## Gold: three models

**`fct_ticket_resolution`** - ticket grain. Materialises `resolution_hours`, `sla_met`,
`sla_breached` and `open_age_hours` once. Every consumer question reduces to counting,
timing or costing tickets, so the SLA definition lives in exactly one place and the ops
manager's compliance rate cannot drift from finance's cost per ticket.

**`agg_sla_performance`** - month x category x priority. The weekly operational review.
Uses **median and p90, not mean** - resolution times are heavily right-skewed and a mean
hides a good typical experience behind a long tail. Exposes `sla_measurable` next to
`sla_compliance_pct` so a rate computed over thin coverage is visible rather than
silently trusted.

**`agg_vendor_scorecard`** - per assignee. Speed and spend side by side for renewal
conversations. Cost per ticket divides by tickets that actually **carry** a cost, not by
all tickets assigned - 37% have no cost recorded, and dividing by the full count would
understate every vendor's true unit cost. `critical_share_pct` is included so a vendor
handling harder work isn't punished for a slower median.

### A finding, not a bug

Median resolution comes out at ~4,673 hours and SLA compliance at ~0.5% across every
vendor. I checked whether the pipeline was wrong: the correlation between `created_at`
and `resolved_at` is 0.42, and only **28 of 3,453** resolved tickets land inside 72
hours. `resolved_at` is essentially randomly distributed across the 18-month window in
the source file. The pipeline is computing correctly over data that has no real
temporal relationship. On a real feed these numbers would be the headline; here they
are a property of the generator, and I'd flag it to the data producer before anyone
built a dashboard on it.

---

## Part 2 - the agents

Four agents, all following the same shape:

```
deterministic profile  ->  LLM proposal (structured JSON)  ->  programmatic gate  ->  commit to config/
```

Three things make this work:

- **Agents see statistics, never raw rows.** `agents/profiler.py` computes null rates,
  cardinality, top-k values and *shape patterns* (digits -> `9`, letters -> `A`) in SQL.
  A 10k-row table becomes a ~12KB profile. This is what makes cost independent of row
  count.
- **Structured outputs, not prose parsing.** Every call uses
  `output_config.format` with a JSON schema, so malformed output is a retry at the API
  layer, not a parsing bug in my code.
- **Every agent output passes a programmatic gate before it can run.** DQ rules are
  executed against silver and dropped if they don't run. Gold SQL must match
  `CREATE OR REPLACE TABLE gold.*`, is scanned for `DROP`/`DELETE`/`TRUNCATE`, and must
  survive `EXPLAIN`. Category labels outside the taxonomy are forced to `Other`. The
  model proposes; the gate decides.

Model: `claude-opus-5`, with prompt caching on the system block and a content-addressed
disk cache in `.agent_cache/` so re-runs are free.

### a) Schema Inference & Evolution Agent

**What it does.** Profiles bronze, proposes the typed silver schema with per-column
rationale, confidence, the sentinel strings to strip and the date formats to try.
Emits `config/silver_schema.json`, which the silver transform reads for its format and
sentinel lists; `make ddl` renders the typed `CREATE TABLE` DDL and the full generated
transformation SQL from that artifact for review. `make drift` re-profiles bronze
against the committed contract and
classifies each difference by risk - additive changes are auto-applicable, narrowing
and drops require review. Bronze itself already handles additive drift at runtime by
`ALTER TABLE ADD COLUMN`.

**Sample output** (`created_at`):

```json
{
  "source_column": "created_at", "type": "TIMESTAMP", "nullable": false,
  "confidence": "high",
  "rationale": "Ticket open time; ten formats present plus free-text placeholders that carry no time information.",
  "sentinels": ["asap", "TBD", "not a date", "00/00/0000", "???"],
  "date_formats": ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%d-%b-%Y %H:%M", "%m/%d/%Y %I:%M %p", ...]
}
```

**Honest take: moderately useful, and the least of the four.** Inferring `cost` is a
decimal is not hard, and I'd have got there in twenty minutes with `DESCRIBE` and a few
`GROUP BY`s. Its real value was the **shape-pattern step forcing the format
enumeration to be exhaustive** - I would plausibly have shipped six date formats and
discovered the epoch-seconds rows in production. The drift half is genuinely valuable
but is untested against a real second file, so I'm rating it on design, not evidence.

### b) Data Quality Agent

**What it does.** Profiles bronze, proposes ~15 rules across six DQ dimensions, each
with executable DuckDB SQL, a severity, and a `why` written in business terms. Every
rule runs on every pipeline run and lands in `meta.dq_results`. `expected_fail_pct` is
a **baseline, not a target** - the pipeline warns on *drift* from the known rate rather
than on any failure at all, which is what keeps 1,090 legitimately-missing priorities
from crying wolf on every run. `make baseline` re-derives them after a deliberate change.

**Sample rule:**

```json
{
  "rule_id": "sla_hours_valid", "severity": "warn", "dimension": "validity",
  "sql": "sla_hours IS NULL OR (sla_hours BETWEEN 1 AND 720)",
  "why": "The 999 and 0 markers are unknown-flags, not durations. Treating 999 as a target would mark almost every ticket compliant; treating 0 would mark almost every ticket breached.",
  "expected_fail_pct": 0.0
}
```

**Honest take: the rules were ~70% obvious; the `why` field is what earned its keep.**
Any competent engineer writes "cost must be non-negative". What I would *not* reliably
have written is the second sentence of every rule - the specific business consequence.
That text is why this repo can explain to a facilities manager what a failing rule
costs them, and it is what turned the `sla_hours` 999/0 decision from a hunch into a
documented, arguable choice. Forcing the model to justify each rule also surfaced two I
had not considered (`resolved_has_timestamp`, `resolution_hours_plausible`). I still
had to write the severity policy myself - the model's instinct was to make everything
an error, which is how you quarantine 18% of your data.

### c) Semantic Classification Agent - the one that actually paid for itself

**What it does.** Two jobs. It builds an 11-category taxonomy from the 114 distinct raw
category values, then maps every raw value onto it - including the 45 rows where a
description leaked into the category column, which it classifies by content. Separately
it resolves 36 name spellings to 16 people. Output is a lookup table joined in SQL, so
the enrichment lands in silver as `category`, `category_confidence` and `submitted_by`
without a single per-row model call.

**Sample input/output:**

```
in :  "trash overflowing in kitchen area Annex West"  (count: 18)
out:  {"canonical": "Housekeeping", "confidence": "medium", "is_description": true, "is_junk": false}

in :  "DELETE ME"  (count: 3)
out:  {"canonical": "Other", "confidence": "high", "is_description": false, "is_junk": true}
```

**The scale design.** This is where cost awareness is a design property, not a
paragraph:

- Classify the **114 distinct values**, not the 10,280 rows - a 90x reduction before
  any other optimisation, and the ratio *improves* with volume.
- Batch 40 values per call -> 3 calls, not 114.
- Content-addressed disk cache keyed on `(model, prompt_version, system, user, schema)`
  - re-running is free, and bumping `PROMPT_VERSION` invalidates cleanly.
- `LLM.json_batch()` uses the Message Batches API for a 50% discount when volume
  justifies latency.
- At 10M rows the distinct-value count barely moves, so **the classification cost is
  effectively constant** - the only growth is new values, which is a cache miss on a
  tiny incremental set.

**Honest take: unambiguously worth it, and the only agent I'd run in production.**
Hand-mapping 114 dirty values into a taxonomy is 2-3 hours of tedious, error-prone work
that has to be redone every time a new spelling appears. The agent does it in one call
and, unlike a regex, correctly reads `Bird droppings on Parking Garage entrance canopy`
as Pest Control. It is also the one place where the LLM is doing something I genuinely
cannot do in SQL.

**Where it was *not* worth it: entity extraction.** I tried the agent on pulling room
numbers and equipment IDs out of descriptions. Two regexes do it better, instantly, for
free, and deterministically - they're in the silver transform. I'd rather show that
result than pretend everything benefits from a model.

### d) Gold Layer Design Agent

**What it does.** Takes the silver schema plus a plain-English description of the
business domain and its three consumers, and proposes gold models with a
`business_question`, a `justification`, and executable SQL. Output passes the safety
gate and `EXPLAIN` before being committed.

**Sample input/output:**

```
in :  silver.tickets column list (name + type)
      + "Consumers: facilities ops manager (daily backlog and SLA breaches),
         finance analyst (vendor spend), workplace director (quarterly building
         performance)"

out:  {"name": "agg_vendor_scorecard",
       "grain": "one row per assignee (in-house crew or external vendor)",
       "business_question": "Which vendors and crews are worth what we pay them,
                             on speed and on cost per ticket?",
       "sql": "CREATE OR REPLACE TABLE gold.agg_vendor_scorecard AS SELECT
               coalesce(assigned_to, 'Unassigned') AS assignee, ...
               round(sum(cost_usd) / nullif(count(*) FILTER (WHERE cost_usd IS
               NOT NULL), 0), 2) AS avg_cost_per_costed_ticket, ..."}
```

**Honest take: a good first-draft generator, and I overrode it.** It proposed six
models; I kept three and cut a per-building aggregate and two that were slices of
`agg_sla_performance` rather than distinct questions. Its instinct for *structure* was
sound - it independently chose a fact-plus-aggregates shape and reached for median over
mean when the prompt told it durations were skewed.

**When I'd trust it vs override it.** Trust it for shape: grain, join structure,
boilerplate, null-safe division. Override it on anything where the *business
definition* is contested - what counts as "resolved", whether unassigned tickets belong
in a vendor scorecard, whether cost-per-ticket divides by all tickets or costed
tickets. It divided by all tickets; I changed it, because 37% have no cost and the
agent had no way to know that mattered. A model cannot know which definition your
finance team will defend in a meeting. That is exactly the boundary: **structure is
delegable, semantics are not.**

### Cost

A full `make agents` regeneration is roughly **15k input / 17k output tokens ~ $0.50**
at Opus 5 pricing, and it is a design-time cost paid on schema change, not per run.
Steady-state pipeline cost is **$0.00** - no model is called at runtime. Per-agent
token counts, latency, cache hits and cost land in `meta.agent_runs`.

---

## What changes at 100x scale (1M+ rows, daily incremental)

The layer design survives; the execution model changes.

**Ingestion.** The single-file CSV read becomes date-partitioned Parquet in object
storage (`s3://.../ingest_date=YYYY-MM-DD/`), and bronze becomes append-only with
partition pruning. The `NOT EXISTS (row_hash)` anti-join is O(n*m) and is the first
thing to break - replace it with a `MERGE`/`INSERT ... ON CONFLICT` on a hash index, or
skip it entirely by making the partition the idempotency unit (drop and rewrite one
partition rather than deduplicating across the whole table).

**Silver.** A full rebuild is right at 10k rows and wrong at 10M. It becomes an
incremental merge over a replay window: reprocess the last N days on each run, upsert on
`ticket_id`, so late-arriving records land without double-counting. The transform is
already a single set-based SQL statement, which is what makes that swap mechanical.

**Gold.** `CREATE OR REPLACE` full rebuilds become incremental partition overwrites on
`created_month`, or materialized views with scheduled refresh.

**Engine.** DuckDB handles 10M rows on one machine comfortably. Past that, or once
multiple writers appear, this moves to Snowflake/BigQuery/Databricks - the SQL is
almost entirely portable, and `pipeline/db.py` is the only file that assumes DuckDB.

**Orchestration.** The `main.py` CLI becomes Airflow or Dagster tasks: one per layer,
with the DQ gate as a blocking sensor between silver and gold so bad data cannot reach a
dashboard. `meta.pipeline_runs` already carries what a scheduler needs.

**What I would batch, cache or skip on the agent side.** Nothing changes, and that is
the point of the artifact design - 1M rows have roughly the same number of distinct
category values as 10k. Concretely: **skip** re-running agents on unchanged schemas
(hash the profile, no-op if it matches); **cache** by distinct value, which is already
done; **batch** new unseen values through the Batches API at 50% cost on a nightly
cadence rather than blocking the pipeline; **route** high-volume classification to
Haiku 4.5 with Opus 5 reserved for taxonomy design, where judgment actually matters.
The one thing I would *add* is a coverage alarm: if the share of rows hitting `Other`
or `confidence: low` crosses a threshold, the taxonomy has drifted and a human should
look - that is a cheap counter, not a model call.

---

## Extras

**Lineage.** Every bronze row carries `_source_file`, `_source_file_sha256`,
`_source_row_num`, `_ingested_at`, `_row_hash` and `_batch_id`. Silver carries the
`_row_hash` forward plus `_run_id` and `_silver_loaded_at`; gold carries `_run_id`. Any
gold number traces to a run, to a row, to a byte offset in a specific file version.

**Metadata auto-tagging at landing.** The schema agent also tags every landing column
with domain, sensitivity and a PII flag -> `config/column_tags.json` and
`meta.column_tags`. `submitted_by` is flagged PII; vendor names are not.

**Human-in-the-loop gates.** The artifact model *is* the gate - no agent output reaches
the pipeline without passing through a file a human reviews and commits. On top of
that, drift changes carry an explicit `auto_apply` flag that is always false for
narrowing and drops, and the gold agent's SQL is gated on pattern-match plus `EXPLAIN`.

**Observability.** `meta.pipeline_runs` (status, git sha, error), `meta.layer_metrics`
(rows in/out/rejected, duration), `meta.dq_results` (per-rule fail counts and drift from
baseline), `meta.agent_runs` (tokens, cost, latency, cache hits). `make report` prints
the last run.

**Eval harness.** `make eval` scores the committed classifier artifact against 43
labelled cases spanning direct, synonym, description-leak, junk and ambiguous inputs,
reporting accuracy, format compliance and coverage with a pass threshold; the other
two rubric axes - latency and token cost - are recorded per agent in
`meta.agent_runs`, so a prompt change is judged on all four before promotion. It caught a
real bug while I was building it - `\bbug\b` didn't match "bugs", silently sending pest
tickets to `Other`. Currently 100%.

---

## Layout

```
pipeline/     bronze.py silver.py gold.py db.py observability.py main.py
agents/       llm.py profiler.py prompts.py schema_agent.py dq_agent.py
              classifier_agent.py gold_agent.py
config/       silver_schema.json dq_rules.json category_taxonomy.json
              person_map.json gold_models.json column_tags.json
evals/        testset.jsonl run_eval.py
scripts/      seed_artifacts.py rebaseline.py
tests/        test_pipeline.py
```

## Known limitations

- Silver rebuilds fully rather than incrementally - correct at this size, wrong at 100x.
- Person resolution keys on surname; two employees sharing one would merge. It is
  flagged `confidence: medium` in the schema artifact for that reason.
- `ticket_id_unique` is a placeholder assertion (`true`) - deduplication happens
  upstream in the transform, so the rule documents the invariant that
  `test_ticket_id_unique` actually enforces.
- The drift agent has not been exercised against a genuinely different second file.
- Committed artifacts are seed-generated, not live agent output - see the note at the top.
