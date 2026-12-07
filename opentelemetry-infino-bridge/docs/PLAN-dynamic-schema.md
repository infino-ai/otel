# Plan: dynamic schema for variable OTel attributes

Status: **draft for discussion** — not implemented, not committed.
Primary acceptance test: **OpenSearch compatibility.** Every table the bridge
writes must be searchable through the opensearch-infino plugin (an "attached"
index over the table), including Dashboards' Discover and visualizations.

## 1. Problem

OpenTelemetry carries most of its useful data in attributes: `attributes`
(per record), `resource` (per source: pod, node, service) and `scope`
(instrumentation library). Their keys vary by source, and the set grows as
sources are added (k8s events, container logs, syslog, router logs …).

Today the bridge stores each of these as one JSON string column. In
OpenSearch that is an opaque `keyword` blob: you cannot filter on
`k8s.namespace.name`, aggregate by it, or see it in Discover's field list.

Goals:

- Typed, searchable columns for attribute keys, created automatically, with
  no human approving or monitoring them.
- Lossless: every value is stored somewhere, never silently dropped or
  nulled.
- Never retype or drop a column (AGENTS.md invariant 12).
- Bounded: a noisy source cannot create unbounded columns.
- The same approach for logs, metrics and traces.

## 2. Competitive analysis

Most systems create a field **the first time a key appears**, cap the number
of fields, and keep whatever falls past the cap stored but unindexed.
Elasticsearch/OpenSearch (1,000-field default), ClickHouse's `JSON` type
(1,024 paths) and Honeycomb all work this way. Datadog keeps every attribute
but has users choose which become typed "facets" (≤ 1,000 recommended). Loki
and Splunk avoid the problem by parsing at query time.

They differ mostly on **type conflicts**:

- Elasticsearch: first type wins and later conflicting documents are rejected.
  This is what makes OpenSearch painful with mixed logs.
- ClickHouse: one path holds several typed variants side by side.

We follow the common model: first appearance, a cap, overflow kept. For
conflicts we take ClickHouse's never-reject stance, expressed as typed
sibling columns because Infino and the plugin need one type per column.
Detail in [Appendix 2](#appendix-2-competitive-detail).

## 3. Proposed design (opentelemetry-infino-bridge)

This section is the bridge's side: what it writes into Infino. What the
OpenSearch plugin must do to serve it is §4.

### 3.1 Overview

1. **Flatten.** Each record's `attributes`, `resource` and `scope` are
   flattened to dot paths (`resource.k8s.namespace.name`), one column per
   path, typed from the value.
2. **Promote on first appearance.** A path gets its column the first time it
   is seen, up to **1,024 promoted columns per table**. Nulls and empty values
   never create a column.
3. **Never reject, never retype.** A value whose type doesn't fit the existing
   column is coerced if that loses nothing. Otherwise it goes to a typed
   sibling column (`…__str`, `…__int`). Lists and maps that have no type
   common to Infino and OpenSearch are stored as JSON strings (`…__json`).
4. **Residual JSON.** Anything not promoted (cap reached, invalid name, null
   or empty) is kept per record in `attributes__json` / `resource__json` /
   `scope__json`. Promoted columns plus residual hold every value once, with
   no duplicate copy of the full JSON.
5. **One schema change per batch.** When the bridge writes a batch, it first
   adds any columns the batch needs, in one atomic schema patch, then appends
   the batch, then acks. Retry and ack rules are those of appends today.
6. **The Infino table is the source of truth** for which columns exist. The
   bridge keeps no other schema registry.
7. **Fresh start.** Not in production yet: existing tables are dropped and
   recreated. The production migration path is future work (§3.12).

### 3.2 Before and after: one real k8s event

Source: a `k8sobjectsreceiver` event from the `k8s-cluster` database (trimmed:
`managedFields` shortened, some keys elided `…`).

**Input** — OTLP LogRecord, as the bridge receives it:

```text
time_unix_nano:      1796612375000000000
severity_number:     9 (INFO)          severity_text: "Warning"
body:                {kvlist: the whole k8s Event object}
attributes:
  apiVersion:               "events.k8s.io/v1"
  creationTimestamp:        "2026-12-04T22:24:32Z"
  deprecatedCount:          14452
  deprecatedSource:         {component: "kubelet", host: "talos3"}
  event.domain:             "k8s"
  eventTime:                null
  k8s.namespace.name:       "monitoring"
  k8s.pod.name:             "prometheus-stack-prometheus-node-exporter-dqncr"
  metadata:                 {managedFields: [{manager: "kubelet", …}],
                             uid: "9b0bbd0e-…", …}
  reason:                   "BackOff"
  regarding:                {kind: "Pod", name: "prometheus-stack-…", …}
  note:                     "Back-off restarting failed container node-exporter …"
  …
resource:  {k8s.namespace.name: "monitoring"}
scope:     {name: "…/receiver/k8sobjectsreceiver", version: "0.166.0"}
```

**Today** — the row in `logs`: three opaque JSON strings.

| column | value |
|---|---|
| `timestamp` | 2026-12-06T23:39:35Z |
| `severity_text` | Warning |
| `body` | `{"type":"MODIFIED","object":{…}}` |
| `attributes` | `{"apiVersion":"events.k8s.io/v1","creationTimestamp":"2026-12-04T22:24:32Z","deprecatedCount":14452,…}` |
| `resource` | `{"k8s.namespace.name":"monitoring"}` |
| `scope` | `{"name":"…/k8sobjectsreceiver","version":"0.166.0"}` |

**After** — the first batch containing this record adds these columns (one
schema patch), then the row is appended:

| column (new) | Infino type | value | why |
|---|---|---|---|
| `attributes.apiVersion` | utf8 | events.k8s.io/v1 | |
| `attributes.creationTimestamp` | utf8 | 2026-12-04T22:24:32Z | strings stay strings |
| `attributes.creationTimestamp_unix_nano` | timestamp ns | 2026-12-04T22:24:32Z | RFC 3339 → extra timestamp column (§3.4) |
| `attributes.deprecatedCount` | int64 | 14452 | |
| `attributes.deprecatedSource.component` | utf8 | kubelet | nested map → dot path |
| `attributes.deprecatedSource.host` | utf8 | talos3 | |
| `attributes.event.domain` | utf8 | k8s | dotted key = same path as nested |
| `attributes.k8s.namespace.name` | utf8 | monitoring | |
| `attributes.k8s.pod.name` | utf8 | prometheus-stack-… | |
| `attributes.metadata.managedFields__json` | utf8 | `[{"manager":"kubelet",…}]` | list → JSON string |
| `attributes.metadata.uid` | utf8 | 9b0bbd0e-… | |
| `attributes.reason` | utf8 | BackOff | |
| `attributes.regarding.kind` | utf8 | Pod | |
| `attributes.note` | utf8 | Back-off restarting … | |
| … (≈ 40 columns for this event shape) | | | |
| `resource.k8s.namespace.name` | utf8 | monitoring | |
| `scope.name` | utf8 | …/k8sobjectsreceiver | |
| `scope.version` | utf8 | 0.166.0 | |
| `attributes__json` | utf8 | `{"eventTime":null}` | residual: null created no column |
| `resource__json`, `scope__json` | utf8 | null | nothing left over |

Core columns (`timestamp`, `severity_*`, `body`, `trace_id` …) are unchanged.
A later event of the same shape adds no columns. A new shape adds only its new
paths.

**Conflict example** (illustrative). Three records carry `attributes.level` =
`3`, then `"warn"`, then `true`:

| record | `attributes.level` (int64, first seen) | `attributes.level__str` (utf8) |
|---|---|---|
| `level: 3` | 3 | |
| `level: "warn"` | | warn |
| `level: true` | 1 | (bool → int, §3.4) |

**OpenSearch view.** With the plugin changes in §4, `attributes.reason`,
`resource.k8s.namespace.name` and the rest are ordinary filterable,
aggregatable fields in Discover, e.g. `attributes.reason:BackOff AND
resource.k8s.namespace.name:monitoring`.

### 3.3 Columns: naming, types and budget

**Naming.**

- A column name is the namespace (`attributes`, `resource`, `scope`) plus
  the key path joined with `.`.
- An OTel key that already contains dots (`k8s.namespace.name`) and the same
  path reached through nested maps produce the same name. That is intended;
  OTel semantic conventions use dotted keys. If one record has both with
  different values, the first wins and the other goes to the residual.
- Suffixes, all using `__` so they never collide with a dotted child:
  `__str` / `__int` / `__float` / `__bool` for typed siblings, `__json` for
  JSON-encoded values and the residuals. `_unix_nano` marks parsed
  timestamps, following the OTel convention (the OTel suffix is `_unix_nano`,
  not `_unix_ns`).

**Name validity.** A name must be valid in both Infino and OpenSearch:

- Infino forbids the `\x1F` character and the `inf.` prefix.
- OpenSearch forbids empty path segments (no leading or trailing `.`, no
  `..`).
- The plugin refuses root columns named `score`, `osid`, `source` or `osseq`.
  Namespaced names can't hit these.

Rule: UTF-8 with no control characters, no empty segment, and depth ≤ 20
(both Infino's and OpenSearch's default depth limit). A key that fails goes
to the residual. We assume the pipeline upstream does the deeper cleanup, such
as hashes or IDs used as keys.

**Types** (Infino type → OpenSearch field; only types both support):

| value | Infino | OpenSearch |
|---|---|---|
| string | `large_utf8` | `keyword` |
| int (incl. OTLP `int_value`) | `int64` | `long` |
| double | `float64` | `double` |
| bool | `bool` | `boolean` |
| list, kvlist inside a list, bytes | `large_utf8` JSON (`__json`) | `keyword` |
| RFC 3339 string (extra column) | `timestamp('ns', UTC)` | `date_nanos` |

Infino has list, struct and map types, but the plugin cannot map them to an
OpenSearch field (it matches only scalar columns), and Infino has no JSON
type. So these are stored as JSON strings.

**Budget.**

- Infino allows 10,000 columns per table by default (`max_fields`, raisable
  to 100,000).
- Market defaults are 1,000–1,024 (Appendix 2).
- We take the high end: **1,024 promoted columns per table**, counting typed
  siblings and `_unix_nano` columns, plus the fixed core columns.
- The cap is set in `.env` as `SCHEMA_MAX_COLUMNS` (default 1024), so an
  operator can raise it. Values above Infino's per-table limit (10,000 by
  default) make the bridge raise the table's `max_fields` (Infino allows up
  to 100,000). A higher cap costs more columns per table and a larger
  OpenSearch mapping.
- At the cap, new paths go to the residual. Promotion stops for that table
  with one warning, and a metric counts the keys refused.
- OpenSearch's per-index field limit (`index.mapping.total_fields.limit`,
  default 1,000) must be raised to match. That is the plugin's job (§4.2).

### 3.4 Coercion and type conflicts

The first type seen for a path takes the bare name. Later values:

| arriving ↓ / column → | utf8 | int64 | float64 | bool |
|---|---|---|---|---|
| string | ✓ | `__str` | `__str` | `__str` |
| int | → text | ✓ | ✓ if \|v\| ≤ 2^53, else `__int` | `__int` |
| double | → text | `__float` | ✓ | `__float` |
| bool | → `"true"`/`"false"` | → 0/1 | → 0.0/1.0 | ✓ |
| list / bytes | `__json` | `__json` | `__json` | `__json` |

- **Map vs scalar at one path.** A map is flattened into child paths
  (`k8s.namespace.name`), so a scalar `k8s` and a map `k8s` both have columns.
  Infino allows that. The plugin must tolerate it in OpenSearch (§4.2).
- **Null and empty** (`null`, `""`, `[]`, `{}`). These never create a column.
  If the path already has a column, null is stored as null and `""` as `""`.
  Otherwise the key is kept in the residual.
- **Timestamps in strings.** A string that parses strictly as RFC 3339 also
  gets a `<path>_unix_nano` timestamp column. The string column stays
  authoritative; the timestamp column is filled only when the value parses.

### 3.5 Write path

Today: transcode workers (forked) decode and transform. The batcher
accumulates rows. A serial chain per signal ("xmit") appends each batch,
then acks.

1. **Workers flatten and type.** Each row's attributes become columns keyed
   by (path, logical type). Static checks (name validity, null/empty, depth)
   happen here; failures go to the residual. Workers also get the
   "cap reached" flag, so a full table sends new paths straight to the
   residual.
2. **Batcher** concatenates column sets. A path missing from a row is null.
3. **Xmit is the single authority** (it is already serial per table):
   - Resolve each (path, type) against the table schema it holds: existing
     column, coercion, sibling, or new column.
   - Send all new columns as **one schema patch** (compare-and-set on
     `schema_id`).
   - Append the batch.
   - Ack.

   Two batches in flight that introduce the same path with different types
   are resolved here, in order.

**Assumption:** schema changes ride the normal batching unit, so one patch at
most per batch, and its latency is added to that batch's write. We will
measure this under load. If hosted Infino is too slow, the fallback is to
append the batch with new paths in the residual while the patch completes.

### 3.6 Failure semantics

A schema patch is one atomic commit: all of its columns appear, or none do.
Adding a column that already exists with the same type is a no-op. Together
these make every step safe to repeat.

| failure | effect | handling |
|---|---|---|
| Infino unreachable / 503 / timeout on patch | batch not appended, not acked | same as a failed append: hold the signal, back off 1 s → 60 s with jitter (`INFINO_FAILURE_BACKOFF`), retry; the watchdog covers the patch (invariants 10, 14) |
| `ConflictError` (stale `schema_id`) | another schema change won | re-read the schema, re-resolve the batch, retry (bounded backoff, as in `schema_migrate`) |
| Patch committed, daemon dies before append | columns exist, empty; messages un-acked | redelivery re-transforms the batch; columns already exist; append; ack |
| Daemon dies mid-patch (outcome unknown) | the patch either committed or not | on restart the schema is re-read; whatever is still missing is added |
| Patch succeeded, append failed | columns exist; no rows | normal append retry; columns stay (harmless, nullable) |
| Permanent refusal (`FieldCapExceeded`, invalid name, column created meanwhile with another type) | retrying won't help | re-read the schema. Re-route the refused paths: to a typed sibling when the name exists with another type, otherwise to the residual. Append and ack. One warning plus a metric. Never loop. |

Duplicates: as today, a redelivered batch can append its rows twice
(at-least-once). The schema step adds no new duplicate case.

### 3.7 Indexes

Tables are recreated (§3.1), so index choices that only apply at creation are
available now:

| table | index | why |
|---|---|---|
| all | **range** on `timestamp` | every OpenSearch query is time-bounded; 2–3× faster windowed queries in local tests |
| logs | fts on `body` **with positions** | Discover search bar; phrase queries need positions |
| logs | fts on `severity_text` | as today (also mapped as a `keyword` subfield for aggregations) |
| traces | fts on `name` | span-name search |
| metrics | fts on `name` | as today (see open question 2) |
| promoted columns | none | filters are bounded by the time window; an index per column costs storage on every one of up to 1,024 columns |

### 3.8 Metrics and traces

The same flattening applies to span attributes (plus event and link
attributes inside their JSON), and to metric data-point attributes. Those are
metric labels, the most valuable fields for aggregation.

### 3.9 Metrics: data-type gaps

> **Opportunity:** Infino has a project under way to extend its metric types.
> The gaps below that need a native type should feed into it. The rest are
> bridge fixes we can make now.

The bridge writes one row per OTLP data point, for all five metric types
(gauge, sum, histogram, exponential histogram, summary). Reviewing
`transform/metrics.py` against the OTLP `metrics.proto` data model:

**Bugs and omissions — bridge fixes, no new Infino types needed:**

| gap | today | consequence | fix |
|---|---|---|---|
| `start_time_unix_nano` | not stored | can't compute rates or deltas from cumulative counters, or detect counter resets | `start_timestamp` column (timestamp ns) |
| `aggregation_temporality` for histograms and exponential histograms | stored for `sum` only | can't tell cumulative from delta histograms | fill it for all three |
| histogram / exp-histogram `min`, `max` | not stored | lose the true extremes (bucket bounds only bracket them) | `min`, `max` float64 columns |
| `sum` = 0.0, `count` = 0 | stored as **null** (`if dp.sum`) | a real zero reads as "no value" | use proto presence (`HasField`) |
| integer gauge/sum values (`as_int`) | stored in the float64 `value` column | values above 2^53 lose precision | separate `value_int` int64 column |
| `flags` (no-recorded-value) | not stored | a gap in a series reads as a value of 0 or null | `flags` int32 column |
| exp-histogram `zero_threshold` | not stored | can't interpret `zero_count` exactly | add to its JSON |
| exemplars (trace links on data points) | not stored | lose metric → trace navigation | `exemplars__json` |
| `Metric.metadata` (newer OTLP) | not stored | lose producer metadata | flatten like attributes (`metadata.*`) |

**Gaps that need native types — input to the Infino metric-types project:**

| OTLP data | today | what a native type would enable |
|---|---|---|
| explicit-bucket histogram (`bucket_counts` uint64[], `explicit_bounds` double[]) | two JSON strings | merging histograms across series and time; percentiles (p50/p95/p99) in SQL and in OpenSearch aggregations |
| exponential histogram (`scale`, `zero_count`, positive/negative `offset` + `bucket_counts`) | one JSON string | the same, at the precision exponential histograms are designed for |
| summary (`quantile_values`: quantile → value) | JSON string | reading p50/p99 directly in SQL; filtering on quantile values |
| counts (`fixed64`, unsigned) | int64 | correct beyond 2^63 (theoretical in practice) |

On the OpenSearch side, the plugin can only map scalar columns today, and
OpenSearch itself has no histogram field type. A native Infino type would
need a plugin mapping too (e.g. expose precomputed percentile fields), so
include the plugin in that project's scope.

Until then, the lists rule (§3.3) applies: bucket data stays as JSON strings.
That is lossless, but SQL and OpenSearch can't aggregate it.

### 3.10 Log bodies

The `body` column stays plain text, searched full-text (Discover's search
bar). Structured OTLP bodies (kvlist, e.g. k8s events) are written as JSON
text, as today.

`LOG_PARSE_BODY` (default `false`) opts in to parsing:

- A body that is a kvlist, or a string that parses as a JSON object, is also
  flattened into `body.*` columns. The same rules apply: promotion, coercion,
  siblings, residual in `body__json`, and the same column cap.
- The `body` text column is still written, unchanged, so full-text search
  keeps working.

It is off by default because log bodies are the likeliest source of column
explosion: free-form application JSON, varying per service and per message.
Note that with it on, values are stored twice (in `body` and in `body.*`).

### 3.11 Observability

New metrics per signal:

- `schema_columns` (gauge)
- `schema_patches_total`
- `schema_patch_seconds`
- `promotion_refused_total{reason=cap|name|conflict}`
- `coerced_values_total{from,to}`

### 3.12 Future work

- **Routing streams to separate tables** by an OTel identifier and a user
  template, e.g. extract the cluster name and write to `logs-{{cluster}}`
  (Vector does a lot of this). Each table then gets its own column budget,
  and sources that share nothing stop sharing a schema. Useful, but easy to
  make a mess of (table sprawl, one OpenSearch index per table). Deferred;
  the single table per signal with an adjustable cap stands for now.
- **Raw-record table** (`INFINO_RAW_TABLE_SUFFIX`, e.g. `_orig` →
  `logs_orig`; Infino refuses `.` in table names). It would hold `timestamp`
  plus the original record as JSON, with no full-text index, and short
  retention once Infino has retention policies. It isn't needed for
  losslessness (residuals cover that); it would serve exact-original
  fidelity and replay. A message would be acked only after both tables are
  appended.
- **Native metric types** (§3.9), with the Infino metric-types project.
- **Production migration** from JSON-column tables to promoted columns.
- **Trace Analytics.** Data Prepper's span-index shape (`traceId`,
  `serviceName`, `durationInNanos`, service map).
- Precomputed percentiles from histograms.

## 4. OpenSearch plugin changes

The bridge only adds columns to its tables. For OpenSearch to keep up, the
plugin must turn new columns into mapped fields. Today that requires deleting
and recreating the index by hand.

Findings below are from the plugin source (`~/src/opensearch-infino`) and the
test cluster (Appendix 1).

### 4.1 Allow adding fields to an attached index

**Problem.** An attached index's mapping is fixed at creation. Every
`PUT _mapping` is refused (`InfinoAttachedMappingActionFilter.java:61-77`),
even one that only adds fields for columns that exist. Changing the mapping
means delete + recreate, which leaves a short gap with no index. Dashboards
builds its field list from the mapping, so new columns stay invisible there
until then.

**Why it is refused.** A field that names a missing or mistyped column would
break reads, and OpenSearch can never remove a mapped field. The refusal is
broader than that reason requires.

**Proposed solution.** Run the creation-time check (`attachRefusal`, which
verifies each mapped field against its column) on the merged mapping, and
refuse only if it fails. OpenSearch already refuses type changes to existing
fields, so an update can only add fields. The read path already re-declares
the table when the mapping version changes (`InfinoTables.java:389-411`), and
the registry already records mapping updates. Size: **small**.

### 4.2 Follow mode: the index tracks the table's schema

**Problem.** Even with 4.1, someone has to notice new columns and send the
mapping update. The bridge shouldn't have to know about OpenSearch, and an
external watcher process is a band-aid (Alternatives, §6).

**Proposed solution.** A new index setting, e.g.
`index.infino.attached.follow: true`:

- **At creation**, with no mapping given, the plugin derives the mapping
  from the table's columns:
  - `utf8` → `keyword`; with a full-text index → `text` plus a `keyword`
    subfield;
  - `int*` → `long`; `float*` → `double`; `bool` → `boolean`;
  - `timestamp` → `date_nanos`.
- **When the table's schema changes**, the elected cluster manager adds the
  new fields through 4.1. It detects changes by polling the table's
  `schema_id`, which Infino increments on every schema change. This needs a
  new native call that bypasses the hosted schema cache. The cluster manager
  already runs registry work and pushes mapping updates.
- **Prefix collisions.** It sets `disable_objects: true` on the namespace
  objects, so `resource.k8s` and `resource.k8s.namespace.name` can coexist
  (verified on 3.9).
- **Field limit.** It raises `index.mapping.total_fields.limit` to cover the
  table.

Size: **medium**. With it, adding a column to the table is all the bridge
does.

### 4.3 Handle every kind of Infino schema change

Infino's schema patch can do more than add columns. Follow mode, and attached
indices generally, need a defined behaviour for each:

| Infino schema change | what OpenSearch can do | proposed plugin behaviour |
|---|---|---|
| add column | add field | map it (4.2) |
| drop column (tombstoned) | fields can't be removed | keep the field; serve it as always-null. Statements already recover from a dropped column; ranked search (`match`, k-NN) does not and must |
| rename column | fields can't be renamed | treat as drop old + add new; the old field stays, always null |
| widen within a class (int32 → int64, float32 → float64) | no change needed | nothing (the plugin already treats all ints as one type) |
| change across classes (int64 → timestamp, any lossy rewrite) | field types can't change | stop serving that field with a clear error naming the column and saying "recreate the index"; never serve wrong values |
| nullability, caps | — | nothing |
| index added on a new column | — | map `text` if full-text |

The bridge itself only adds columns. The other rows matter because any writer
may own an attached table.

### 4.4 `flat_object` over a JSON-string column

**Problem.** Mapping a JSON-string column as `flat_object` is accepted at
creation, but every query on its subfields matches nothing. Attach skips the
type check for it, and queries look for per-key columns that don't exist.

**Proposed solution.** Short term: refuse it at creation (small). Better:
translate `attrs.key` queries into JSON extraction on the column (medium).
That would make our `__json` residuals filterable in OpenSearch.

### 4.5 Nanosecond precision (low priority)

`date_nanos` values come back at millisecond precision; Infino holds
nanoseconds.

### 4.6 Issues to open on the opensearch plugin

File once the bridge side is built and can demonstrate them:

1. Additive mapping updates on attached indices (4.1).
2. Follow mode (4.2). Depends on 1; needs a native `schema_id` read.
3. Defined behaviour for drop / rename / type change on attached tables (4.3).
4. `flat_object` on attached string columns: refuse or support (4.4).
5. (Low) nanosecond precision for `date_nanos` (4.5).

Until they land we test by recreating the test indices by hand.

## 5. Open questions

None of these blocks implementation; each has a default to start from.

1. **Schema-patch latency on hosted Infino** under load (the §3.5
   assumption).
   - Default: patch inline, per batch.
   - Measure during implementation; the fallback (new paths go to the
     residual while the patch completes) is already designed.
2. **Exact-match index for IDs and names.** Hosted Infino has no exact-match
   string index (the keyword analyzer was removed). `trace_id` lookups and
   metric `name` filters scan within the time window.
   - Default: no index (full-text on metric `name`, as today).
   - **Must be settled before production**: an index can't be added to an
     existing column, so adding one later means new tables.
3. **Strictness of the RFC 3339 rule.**
   - Default: strict (full date-time with offset).
   - Loosening later only adds `_unix_nano` columns for new data.
4. **Plugin follow-mode timing.** The bridge can ship before §4 lands, but
   OpenSearch only sees new fields after a manual index recreate until then.
   Do we wait for the plugin, or ship the bridge first?

### Decided

| # | decision |
|---|---|
| column cap | 1,024 per table (Infino default 10,000; market 1,000–1,024); operator-adjustable via `SCHEMA_MAX_COLUMNS` |
| per-namespace caps / per-stream tables | deferred; routing to `logs-{{cluster}}`-style tables is future work |
| log bodies | plain text by default; `LOG_PARSE_BODY=true` opts in to flattening JSON bodies into `body.*` |
| metrics gaps | bridge fixes in §3.9 now; native histogram/summary types via the Infino metric-types project |
| schema-change batching | one patch per batch, in the normal batching unit (assumption, to measure) |
| key hygiene | name validity only (Infino ∩ OpenSearch rules); cleanup is upstream's job |
| coercion | number/bool → string in string columns; bool → 0/1 in numeric columns |
| lists / maps | JSON string unless Infino *and* the plugin share a type; Infino has no JSON type |
| raw-record table | future work |
| timestamps in strings | RFC 3339 → extra `_unix_nano` timestamp column |
| existing tables | drop and start fresh (pre-production) |
| metrics, traces | same approach; fill the metrics gaps in §3.8; indexes per §3.7 |

## 6. Alternatives considered

- **Promote after a frequency threshold.** Rejected: rare keys stay
  unsearchable for a long time. Holding records until the threshold is met
  adds latency.
- **Store the full JSON beside the promoted columns.** Rejected: every value
  is stored twice (≈ 2× storage). Residuals give losslessness without the
  copy.
- **Standalone `opensearch-sync` service.** A small process that watches the
  bridge's tables, and on each new column deletes and recreates the attached
  index with a regenerated mapping. Rejected: it works around a plugin
  limitation (4.1/4.2) with a short outage at every schema change. It also
  adds a component to deploy and monitor, and couples the bridge's
  deployment to OpenSearch.
- **Alias swap** (new index beside the old one, then switch the alias).
  Rejected: the plugin serves one index per table. Its per-table state is
  keyed by table name, so two mappings over one table would overwrite each
  other. Unnecessary once 4.1 exists.
- **NATS KV schema registry.** A promotion registry in a JetStream KV bucket
  (compare-and-set, history, watchers). Deferred: with one daemon per
  database, the Infino table schema is already a CAS-protected source of
  truth. Revisit if several bridge instances write one database.
- **Rely on `flat_object` over the JSON columns** (no promotion). Rejected
  for now: it doesn't work on attached tables (4.4). Even fixed, it searches
  by JSON extraction over every row in the window, with no typed numbers or
  dates.
- **First type wins, reject conflicts** (Elasticsearch default). Rejected:
  loses data, which is the behaviour OpenSearch users complain about.

---

## Appendix 1: OpenSearch test results

Test cluster `~/src/opensearch-infino.test1` (OpenSearch 3.9 + plugin,
attached to the `k8s-cluster` database), 2026-12-06.

| Test | Result |
|---|---|
| `timestamp('ns', UTC)` columns attached as `date_nanos` | works: range, sort, `date_histogram`; values returned at **ms** precision |
| fts column mapped `text` | full-text works; aggregations refused. A `keyword` subfield (`fields.raw`) fixes it |
| Columns named by dot path (`resource.k8s.namespace.name`) | become native OpenSearch object paths: `term`, `range`, `terms` agg all work |
| Scalar `resource.k8s` beside `resource.k8s.namespace.name` | refused by default ("can't merge a non object mapping"); **works with `"disable_objects": true`** on `resource` |
| Column added to the table while an index is attached | index keeps serving; new column appears in `_source` at once, unmapped |
| `PUT _mapping` on an attached index | refused: mapping fixed at creation |
| Second index over the same table | refused, and stays refused after the first is deleted; delete + create works (~1 s gap) |
| Mapping type ≠ column type, or a field with no column | refused with 400 at creation |
| `flat_object` over a JSON-string column | accepted at creation; every query matches 0 rows |
| Window settings (`search.window.field/max`, `default_field`) | work; unbounded listings refused with 400 |
| Infino table name with `.` (`logs.orig`) | refused: names are `[A-Za-z0-9_-]`, not starting with `_` |

## Appendix 2: Competitive detail

| Platform | New key | Type conflicts | Field limit (default) |
|---|---|---|---|
| Elasticsearch / OpenSearch dynamic mapping | field on first appearance | first type wins; later docs rejected (or `ignore_malformed`) | `total_fields.limit` 1,000; ES 8.13+ `ignore_dynamic_beyond_limit` keeps the rest in `_source`, unindexed |
| Elastic OTel-native mapping (8.x) | first appearance; `passthrough` objects for attributes; `subobjects: false` for dotted keys | as above | as above |
| ClickHouse `JSON` type | typed subcolumn on first appearance | a path holds several typed variants (up to 32) | `max_dynamic_paths` 1,024; overflow in a shared structure, still queryable (slower); > 10,000 discouraged |
| ClickHouse OTel exporter (default) | none: `Map(String,String)` | everything stringified | n/a; users add materialized columns by hand |
| Honeycomb | column on first appearance | per-column type, coerced | "thousands" of columns per dataset; warning at 90%, then events rejected |
| Datadog logs | all attributes stored and searchable; typed facets created by users | facet type fixed | ≤ 1,000 facets recommended |
| Grafana Loki | structured metadata per line; parse at query time | n/a | 128 structured-metadata entries per line |
| Splunk | schema on read | n/a | n/a |

Sources: ClickHouse JSON type docs
(clickhouse.com/docs/sql-reference/data-types/newjson) and JSON runbook;
Honeycomb high-cardinality docs (docs.honeycomb.io/concepts/high-cardinality);
Datadog log facets (docs.datadoghq.com/logs/explorer/facets);
Loki limits (grafana.com/docs/loki/latest/configure/loki-limits);
Elasticsearch/OpenSearch mapping-limit settings.
