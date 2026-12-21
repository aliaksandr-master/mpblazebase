# Cross-engine queries and relationships

**Experimental · 2.0.0** · [Stage](../stages/multi-model.md) · [Architecture](../architecture/ARCH-002-multi-model.md) · [Delivery plan](../plan/PLAN-0001-multi-model.md) · [Roadmap](../../README.md#features)

## Implemented behavior in 2.0.0

The [six-engine example](../../clients/rust/examples/multimodel.rs) binds typed local sources, checks generated and dynamic plans and publishes a derived view. [Join tests](../../src/relations.tests.rs) cover outer joins, repeated keys and bridge relationships. [Catalog tests](../../src/catalog.tests.rs) exercise type checks, cancellation and bounded output. Each store has an independent visibility boundary. The CLI and language adapters retain their previous profiles.

Read the [Rust guide](../multi-model.md) for executable APIs, local measurements and limits. [Link declarations](../../src/relations/spec.rs) accept flat TOML. Engine opening, layout, projection and view refresh use Rust. The configuration and execution targets below include future work.

## Planned behavior

Open an engine by path for standalone use. Add a catalog to query several sources together. Keep the same key comparison, schema validation and visibility rules in either mode. The configuration and query below illustrate the target contract. They are not inputs to the current CLI.

### Catalog example

An instrument has one typed document, at most one embedding in a given space and many trades. Its optional raw provider response lives in KV. The trading application also indexes descriptions for text search and stores daily exposure in a columnar table. The application supplies the referenced schemas.

```toml
[execution]
workers = 8
memory_bytes = 536870912
max_open_files = 32

[roots.fast]
path = "/data/nvme0"
io_parallelism = 4

[roots.history]
path = "/data/nvme1"
io_parallelism = 2

[tables.instruments]
engine = "doc"
schema = "Instrument"
key = "id"
root = "fast"

[tables.raw]
engine = "kv"
key = "instrument_id"
root = "history"

[tables.embeddings]
engine = "vec"
key = "instrument_id"
space = "descriptions-v1"
dimensions = 384
metric = "cosine"
routing = "hash(instrument_id)"
shards = 16
root = "fast"

[tables.descriptions]
engine = "fulltext"
source = "instruments.description"
key = "id"
analyzer = "terms-v1"
root = "fast"

[tables.trades]
engine = "timeseries"
schema = "Trade"
key = ["instrument_id", "event_ns", "sequence"]
partition = "utc_day(event_ns)"
routing = "hash(instrument_id)"
shards = 32
root = "history"

[tables.exposures]
engine = "analyst"
schema = "DailyExposure"
key = ["instrument_id", "day"]
root = "history"

[[relations]]
name = "embedding"
left = "instruments.id"
right = "embeddings.instrument_id"
cardinality = "1:1"

[[relations]]
name = "history"
left = "instruments.id"
right = "trades.instrument_id"
cardinality = "1:N"

[[relations]]
name = "provider_response"
left = "instruments.id"
right = "raw.instrument_id"
cardinality = "1:1"
```

The example abbreviates default policies. On creation resolve and persist the full [placement descriptor](../architecture/ARCH-002-multi-model.md#placement-and-parallelism). On reopen use the stored defaults, reject incompatible overrides and allow a different worker count. Expose both the effective settings and a key-to-partition, slot, root and file explanation. The two shard counts above require a verified mapping or a general join.

### Typed documents and vector points

For an `Instrument` schema with required `id: u64`, `active: bool`, `description: string` and optional `venues: array<{code: string}>`, reject unknown fields, a string in `active`, null for a non-nullable field or a venue missing `code`. Reject duplicate field names on JSON input. Preserve the difference between omission and explicit null where the schema allows both. An arbitrary JSON value belongs in KV.

A vector point accepts only a vector, an optional **1 to 16 byte** binary key and an arbitrary JSON value as payload. Absent keys request a 16-byte UUIDv7. A supplied empty key is invalid. Preserve embedded and trailing zeros, check generated keys against live and reserved identities and return assigned keys even when publication needs reconciliation. Encode the example's `u64` IDs explicitly as eight big-endian bytes on the vector side. An auto-generated UUID requires a matching binary identity or an explicit mapping to a numeric source.

Keep vector and JSON bytes in separate files linked by key and revision. Standalone use opens the companion store automatically. Linked reads may instead fetch application data from an external KV or typed document source under the declared visibility contract. Do not copy external payloads into every vector. Return key and score first. Fetch only the requested payloads.

A search names a compatible embedding space and dimension. Never compare unrelated spaces just because their vector lengths agree. Validate nonempty finite `f32` inputs and finite thresholds. Store the original vector. Compute the reference scores with `f64` accumulation.

| Metric | Score | Better | Inclusive threshold |
|---|---|---|---|
| Cosine | Dot product divided by both norms, zero if either norm is zero | Higher | Minimum similarity |
| Dot | Sum of component products | Higher | Minimum product |
| Euclid | Square root of the sum of squared differences | Lower | Maximum distance |

For exact search, scan only eligible dimensions and keys. Group vectors by stride, cache norms, evaluate blocks with a scalar tail and merge bounded local heaps. Break score ties by ascending binary key. A zero limit returns no hits. Compare specialized kernels with a scalar oracle at boundaries and common embedding sizes. Any future approximate mode must be explicit and report its recall separately.

### Relations and joins

One relationship describes both traversals. Cardinality constrains the number of matches per key. A missing match is allowed unless the schema separately requires a reference. Validate uniqueness or prove it from the pinned source. A violated declaration is an error. Never choose an arbitrary winner for a non-unique lookup.

| Declaration | Forward | Reverse | Required access |
|---|---|---|---|
| `1:1` | Instrument to embedding | Embedding to instrument | Unique lookup on both ends |
| `1:N` or `N:1` | Instrument to trades | Trade to instrument | Enumerate matching rows on the many side, unique lookup on the other |
| `N:M` | Instrument to tags | Tag to instruments | A bridge such as `instrument_tags(instrument_id, tag_id)` with two declared endpoint mappings and a unique pair |

For the bridge, joining from either side follows both key comparisons. A duplicate pair violates this example's declared key. Distinct records with the same join value still produce every matching pair in an unconstrained equality join. For two rows on one side and three on the other, emit six pairs. Bound the buffers even when the total result is large.

| Operation | Observable result |
|---|---|
| `INNER` | All matching pairs |
| `LEFT OUTER`, `RIGHT OUTER` | All pairs plus one null-extended row per unmatched record on the preserved side |
| `FULL OUTER` | All pairs and both sets of unmatched records |
| `SEMI`, `ANTI` | Each left record once if a match exists or does not exist, respectively |
| `CROSS` | Every pair, only when explicitly requested |
| `ASOF` | For each left row, the latest right row in the same key group at or before its timestamp, within an optional tolerance. Break equal timestamps by the greatest declared sequence. Preserve an unmatched left row with nulls. |

Null equality keys never match. Preserve outer-join nullability in the result schema. A condition on the right in `ON` controls matching. A subsequent `WHERE` can remove an unmatched row. Reversing the traversal must preserve the requested side, aliases, multiplicity and specified order. Only an explicit order or a ranked operator promises ordering.

### Combining streams and writing results

- `CONCAT` appends compatible streams in input order and retains duplicates. Parallel execution must restore that sequence.
- `MERGE SORTED` merges streams with a verified common order. Break equal sort keys by source ordinal and source position. Reject an unproven order or insert an explicit sort.
- `UNION`, `INTERSECT` and `EXCEPT` use distinct projected rows by default. Compare nulls as equal for set membership. Reject incompatible shapes without an explicit projection or conversion.
- A write-side `MERGE` uses a declared target key and explicit matched and missing actions. Reject ambiguous source matches before writing. Report publication scope, conflicts and uncertain outcomes per target route. A physical merge join only reads inputs.

### Ranked query example

Find the two closest **active instruments** with cosine score at least 0.80. Return their last 24 hours of total volume, even if an instrument had no trades. Use a fixed end time and the half-open interval `[end - 24h, end)`.

| ID | Active | Cosine | In-window trade volumes |
|---|---|---|---|
| 7 | No | 0.99 | 100 |
| 8 | Yes | 0.95 | 3, 5 |
| 9 | Yes | 0.90 | none |
| 10 | Yes | 0.90 | 20 |

The expected rows are `(8, 0.95, 8)` and `(9, 0.90, 0)`. The query explicitly substitutes zero for an absent sum. An unrestricted first pass limited to two candidates would return 7 and 8, losing 9 after filtering. Joining raw trades before ranking could fill both positions with 8.

```text
pin documents, vectors and trade partitions
  filter active documents -> eligible IDs {8, 9, 10}
  rank eligible vectors -> threshold -> global top two by score DESC, ID ASC
  route IDs {8, 9} to the relevant time partitions
  reduce volume by ID -> left join to ranked IDs -> restore rank order
```

If eligibility depends on trade volume, move the reduction and eligibility test before ranking. If a KV field is only displayed, issue one grouped lookup per destination after ranking. For hybrid search, pin compatible text and vector sources, apply common eligibility and combine the declared candidate lists by a specified rank-fusion rule. Report list depths, tie rules and analyzer version. Finite candidate fusion does not guarantee exact ranking over the entire corpus.

## Acceptance checks

- Compare both traversals with a serial pair enumerator. Include empty inputs, missing keys on both sides, nulls, duplicate rows, bridge violations and `ON` versus `WHERE`.
- Verify identical declared order and multiplicity for indexed, hash, sorted and partition-wise plans. Exercise reversed inputs, different roots, skew and limits cutting through a group.
- Repeat the ranked fixture with one worker and several, with `k = 1` and `k = 2`, with absent JSON and with an unavailable required file. A missing optional row is allowed. A failed read must surface an error.
- Check every metric at the threshold, dimensions around block boundaries, zero norms, ties, updates, deletes, invalid JSON and reopen after interruption. Compare generated and dynamic plans on identical pins.
- Verify [snapshot and materialization rules](../architecture/ARCH-002-multi-model.md#visibility-and-recovery) under replacement, TTL, catalog reload, cancellation and interrupted publication.

Verified: the [Rust example and tests](#implemented-behavior-in-200) cover the implemented subset | Assumptions: declared schemas and qualified local roots | Check before sharing: target hardware and planned configuration support.
