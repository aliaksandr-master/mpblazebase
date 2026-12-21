# TTL rules

[Roadmap](../../README.md#features) · [Retention stage](../stages/ttl.md) · [Rust contract](../../src/compaction/ttl.rs) · [Compaction](10-compaction.md)

## Experimental in 1.23.0

The [local engine](../../src/engine/ttl.rs) runs deletion, recovery and column resets on new raw append-only and mutable versioned profiles. See the [operating guide](../user-guide.md#expire-and-restore-rows). The table configuration and Rust API share one rule model based on [ClickHouse MergeTree TTL](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-ttl). Expressions are limited to the supported functions and operators below. They are not SQL statements.

### Declare rules in mpblaze.toml

To delete **all rows strictly older than seven calendar years**, use this fragment with a UTC timestamp field named `created_at`.

```toml
[[ttl]]
action = "delete"
condition = "addYears(created_at, 7) < now64(9)"
```

For expiry **at the seventh anniversary**, use this alternative. The default action is `delete`.

```toml
[[ttl]]
deadline = "created_at + INTERVAL 7 YEAR"
```

For a row created at `2020-02-29T12:00:00Z`, the anniversary is `2027-02-28T12:00:00Z`. The deadline matches at that instant. The strict condition first matches one nanosecond later. Both wait for compaction. Calendar years are not a fixed number of days.

For different retention classes, put multiple entries in the same document. Here the first rule checks two timestamps and a filter. The second needs no clock.

```toml
[[ttl]]
deadline = "greatest(created_at, updated_at) + INTERVAL 7 YEAR"
condition = "status = 'closed' AND NOT pinned"
action = "delete"

[[ttl]]
condition = "disposable AND NOT pinned"
action = "delete"
```

Each entry produces one Rust `Rule` in document order. Reject unknown keys, missing inputs, incompatible fields and empty expressions. Never treat a missing condition and a missing deadline together as an unconditional delete.

| `action` | Required and optional keys | Rust variant |
| --- | --- | --- |
| `delete` | `deadline`, `condition` or both, optional [recovery settings](#configure-recovery-per-rule) | `Delete` or `DeleteWhere` when unnamed, `NamedDelete` when named |
| `reset_column` | `deadline`, `field` | `ResetColumn` |
| `aggregate` | `deadline`, `group_by` array of field names, optional `[ttl.set]` mapping target names to aggregate expressions | `GroupBy` |
| `recompress` | `deadline`, nonempty `codecs` array of strings | `Recompress` |
| `to_disk`, `to_volume` | `deadline`, destination `name` | `ToDisk`, `ToVolume` |

The last three action rows are planned. The engine rejects those policies with `Unsupported` before installation. Use field names, quoted strings, signed 64-bit integer literals, Boolean literals, parentheses, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `IS NULL`, `IS NOT NULL`, `NOT`, `AND` and `OR`. Boolean precedence is `NOT`, then `AND`, then `OR`. Time expressions include `greatest`, [`addYears`](https://clickhouse.com/docs/reference/functions/regular-functions/date-time-functions#addYears) and `+ INTERVAL n UNIT`. Only a condition may use `now64(9)`. Bind it to a reserved cutoff call in the expression tree. It takes the single UTC cutoff of the preview or compaction attempt, never the load time or a per-row clock reading.

### Configure recovery per rule

The [example fragment](../../clients/rust/examples/ttl.toml) keeps a recovery copy of trades for 30 days after deletion. Debug entries have no recovery window. These are independent choices on the same table.

```toml
[[ttl]]
name = "old_trades"
action = "delete"
condition = "kind = 'trade' AND addYears(created_at, 7) < now64(9)"
recoverable = true
recovery_period = "30d"

[[ttl]]
name = "debug_logs"
action = "delete"
deadline = "created_at + INTERVAL 3 DAY"
condition = "kind = 'debug'"
recoverable = false
```

| Delete setting | Contract |
| --- | --- |
| `name` | Optional, required for recovery. Use a nonblank, case-sensitive name unique among delete rules in this policy. A disk or volume name identifies a destination only. |
| `recoverable` | Boolean, defaults to `false`. Unnamed Rust rules grant no recovery window of their own. |
| `recovery_period` | Required exactly when recovery is enabled. Use a positive integer followed by one of `s`, `m`, `h`, `d` or `w`. A day is 86,400 seconds. Reject missing units, fractions, zero and overflow. |

Bind a named rule to `NamedDelete` with the same predicate or deadline as an unnamed deletion. Convert the period to whole seconds. Reject recovery keys on any other action, including column resets and rollups. Reject the entire candidate on invalid settings. Never silently fall back to irreversible deletion.

### Bind and reload a table policy

`Local` implements `TableRules::bind_ttl` and validates the [table settings](12-configuration.md#reload-safely) against the schema and function registry without changing any data. On create, open or reload, the table owner binds all rules before accepting the configuration. Reject the entire candidate on error. Use the same typed rules for Rust and TOML.

An absent section returns `None`. A table created with TTL owns its policy for its lifetime. To disable its rules, set `ttl = []` at the document root before any table headers. This binds an explicit empty list. Reject omission on reload of a managed table. Adding TTL to a legacy profile requires an explicit profile change.

Use the table generation as the managed policy revision. Existing and future writable partitions inherit the list without application calls per file. Preview reports the effective revision. Refuse a direct partition `replace` with `Conflict` under table ownership, even when the list is empty. Before publishing, verify the current table generation under the owner fence. A stale handle must discard its candidate. Publication remains per partition. Sealed archives stay immutable.

### Select rows

| Intent | Rule or equivalent expression |
| --- | --- |
| Drop a row on the next rewrite if a flag is set | `DeleteWhere(disposable)` |
| Require two fields without a timer | `DeleteWhere(cancelled AND NOT audited)` |
| Use the row's own deadline | `TTL expires_at` (defaults to deletion) |
| Keep settled trades for seven days after the later timestamp | `TTL greatest(created_at, updated_at) + INTERVAL 7 DAY DELETE WHERE settled AND NOT disputed` |
| Keep different classes for different periods | `TTL ts + INTERVAL 1 DAY DELETE WHERE tier = 'debug', ts + INTERVAL 3 MONTH DELETE WHERE tier = 'standard'` |

`DeleteWhere` is a local extension. A timed `Delete` without a filter selects every due row. With a filter, both the deadline and the filter must match. Combine independent deletion rules with OR. A false filter excludes the row from that rule only. To protect a row from every rule, include the exemption in every applicable predicate.

Use the [typed expression tree](../../src/views.rs) for field references, literals and registered calls. Support comparisons, `AND`, `OR`, `NOT`, null tests and deterministic date expressions over one or more fields. Resolve field IDs and validate signatures against the pinned schema and function registry. Reject parameters, volatile functions, constant-only rules and non-Boolean filters. Apply three-valued logic. Only true matches. A null deadline never expires.

The current evaluator accepts Boolean, UTF-8, integer and UTC timestamp fields, with null propagation. Float, decimal and date fields are unsupported. A deadline is a nanosecond timestamp, optionally shifted by a signed [interval](https://clickhouse.com/docs/reference/data-types/special-data-types/interval). Use UTC nanoseconds for comparisons. Nanoseconds through weeks have fixed lengths. Add months, quarters and years as calendar months, clamping the day to the last valid day of the target month. Reject overflow without publishing. At a cutoff of January 8, 12:00 UTC, a seven-day rule includes January 1 at 12:00 exactly. A row one nanosecond later waits.

### Install and preview

For a standalone partition, call `FileOptions::enable_ttl()` before creation and use the same options on reopen. Use `compaction::ttl::Control` to install rules. Read its policy revision, then replace the complete ordered rule list with that expected revision. Start at revision zero with no rules. Each successful replacement advances the revision. An empty list disables future actions. A stale revision yields `Conflict`. Validate the entire policy before changing it. An unknown action, codec, destination or required capability yields `Unsupported` and leaves the previous policy active.

Rules apply to existing and future rows. Replacing or removing a policy does not itself restore rows or change a published recovery deadline. Preview evaluates the active deletion rules on one pinned generation at the supplied cutoff. It returns the cutoff, generation, policy revision and the count of matching visible rows, counting each occurrence once. Preview never changes a row or reserves a future deletion.

### Publish the next compaction

Eligibility is derived from the row, policy and cutoff. No permanent per-row flag is required. A managed `DailyTable` waits one second between sweeps of the day files, including days with no new writes. A partition held by another writer is retried later. An open standalone partition evaluates TTL on `run_ttl()` or compaction. Passing a deadline alone does not hide a row. The next manual or automatic compaction covering the row must check the policy, including when a single clean run would otherwise skip rewriting. A deferred or failed job leaves the old view intact unless publication has already committed.

- Pin the partition, ownership epoch, schema, policy revision and one UTC cutoff per attempt. Resolve patches, range deletes and winning versions first. Test each append-only occurrence independently. Evaluate all predicates on these original values.
- Apply the union of deletions first. Keep a deletion barrier through each removed winner's version so that older or late losing revisions cannot reappear. A genuinely newer revision competes under the normal [version rules](08-mutations.md).
- Apply surviving logical actions, then physical actions. Revalidate the input generation, ownership, schema and policy before publication. Discard stale work and reevaluate from a fresh snapshot on retry. A correction that clears a flag can save the row.
- Publish one new logical commit with the new physical generation if visible data changes. Preserve unaffected tokens and issue fresh tokens for changed values where supported. Invalidate or rebuild dependent indexes, projections and saved aggregates. Physical work alone preserves the logical sequence.
- Old snapshots keep their rows. Reuse storage only after reader pins and recovery roots release it. After an uncertain publication, reopen and check the authoritative root before retrying. No cross-partition transaction or immediate file shrink is implied.

### Restore deleted rows

Use [`RecoveryControl`](../../src/compaction/ttl/recovery.rs) for partition-local history and restore. Only a successful TTL deletion produces a journal event. A manual compaction running TTL still counts as automatic expiry. Explicit point and range deletes through the [mutation API](08-mutations.md) never enter this journal. Preview, failed publication and an empty match produce no event.

**At deletion.** Publish the deletion barrier where required, the journal record and any recovery payload in one partition commit. Use that commit sequence as the operation ID within the partition. For recoverable rows preserve the complete value after applying patches, its identity, original version or append occurrence and all matching rule identities. Store one payload per recoverable occurrence outside ordinary reads and derived results. If the payload cannot be retained, abort the rewrite without publishing any deletion. Irreversible deletions keep only metadata needed for history and conflict checks.

**Recovery window.** Compute each rule's exclusive deadline from the UTC timestamp at the start of checkpoint publication plus its period. Recheck the shortest window under the publication lock after writing the new bank. Discard a candidate whose window already closed. For example, a deletion published on March 1 at 12:00 UTC with `30d` is recoverable until, but not including, March 31 at 12:00 UTC. Check the engine clock again at restore publication. An expired window cannot be reopened by a caller-supplied cutoff, a clock rollback after recorded expiry or a policy reload.

**Overlapping rules.** A row matching multiple rules is deleted once. Keep its one copy until the latest recovery deadline. A disabled rule grants no recovery right and does not cancel another rule's window. Restoring by rule requires that specific rule's window to remain open. Restoring by operation, key or occurrence requires at least one open window. Consume the recovery copy once for all matches.

| Operation | Scope and result |
| --- | --- |
| `history` | Page through partition events in ascending operation order. A cursor excludes the last operation seen. Report the policy revision, publication time, unique deletion count, retained bytes and individual rule counts and deadlines. Counts can overlap. |
| `restore` | Select one operation, one named rule at its recorded policy revision through an inclusive operation ID, a versioned key in an operation or an append occurrence by original commit and operation index in that operation. |
| `release_protection` | Explicitly allow the rules that deleted restored rows in the selected operation to match those rows again. Repeating the release has no further effect. |
| `purge_expired` | Retire expired recovery payloads using the engine clock. A later compaction can do the same. Never purge a live window or a restored row. |

**At restore.** Revalidate ownership, generation, schema compatibility and deletion history under the publication fence. Require the exact TTL deletion to remain authoritative. Skip a newer winner or a superseding explicit point or range deletion, including one issued while the row was hidden. Keep that evidence across intervening compactions. A missing key alone is insufficient proof. In append-only mode match the original occurrence, never an arbitrary duplicate.

Publish eligible rows and their consumed markers together as a new logical commit. Preserve the original application revision, issue a fresh version token and invalidate dependent caches. A pinned snapshot remains unchanged. Count each selected occurrence once, in priority order: previously restored, irreversible for this target, expired, conflicting or restored. A retry after restart or uncertain publication cannot duplicate a row or overwrite a later change. Missing or corrupt data for an open recovery window fails the operation with `Corrupt` before publication.

Persist protection on each restored version against **all** rules that matched it. Identify named rules by name across reloads and unnamed rules by their canonical bound expression. A distinct rule can still apply. Protection survives compaction and reopen until explicitly released or the restored version is superseded. Disabling a rule never clears protection. Retire a consumed copy only after recovery roots and pins permit reuse. Keep the event and outcome metadata separate from payload reclamation. Refuse sealing while any unconsumed recovery window is open.

### Column resets and planned actions

| Rule | Scope and result |
| --- | --- |
| `ResetColumn` | Column TTL uses NULL for nullable fields and the type default otherwise. Keep the row. Reject identity, sort, routing and revision fields. |
| `GROUP BY ... SET` (planned) | Roll up due survivors by a nonempty primary-key prefix. Assign aggregate expressions to named fields. For unspecified non-key fields take one representative row, the first in stable input order. |
| `RECOMPRESS CODEC(...)` (planned) | Rewrite a complete output part with the requested codec chain. |
| `TO DISK`, `TO VOLUME` (planned) | Relocate a complete output part to a named destination on a backend with atomic placement support. |

For example, `TTL ts + INTERVAL 1 MONTH GROUP BY venue, day SET volume = sum(volume)` requires a key beginning with `(venue, day)`. Keep mergeable aggregate state and coverage so retries and late rows contribute exactly once. Reject unsupported aggregates, ambiguous assignments, multiple rollup rules or mixing rollups with column resets. Reject a rollup if the profile cannot preserve identity, version or routing invariants.

For physical actions require every surviving row in a nonempty output part to be due. Select the last matching codec rule and the last matching placement rule independently. Never move a subset of a part. A single-file backend without placement support must reject moves.

### Compatibility

Require an explicit retention-capable profile with durable policy and revision metadata. A writer unable to preserve the policy must refuse the file. Require reader support for any new visibility metadata. Leave existing files, sealed archives and the [MPC1 format](../stages/1.7.0.md#compatibility-and-limits) unchanged. No existing option enables TTL implicitly.

The [MPT1 checkpoint](../../src/engine/checkpoint.rs) stores the policy, deletion history, protection and recovery bytes with the replacement rows. The live checkpoint must fit in 64 MiB, including history. Purge frees expired copies but keeps event metadata. Capacity pressure can defer a whole rewrite. Purging does not guarantee erasure of older bytes from disk. The current profile excludes sealing, sharding, schema transfer, compression, vertical passes and buffered ownership. Rewrite budgets count live row data, mutation markers and retained values as input. Policy and journal metadata count only toward output. A writable reopen validates and finishes an interrupted bank switch before allowing the next rewrite.

## Acceptance checks

Current coverage includes [typed and TOML expressions](../../src/engine/ttl/policy.tests.rs), [rollback and conflicts](../../src/engine/ttl.tests.rs), [automatic daily sweeps](../../tests/routing/ttl.rs) and [root publication faults](../../src/engine/disk/rewrite.tests.rs). The full release checklist follows.

- Bind the TOML examples and equivalent Rust rules. Compare candidate sets one nanosecond before, at and after the seventh anniversary of a leap-day timestamp. Null timestamps never qualify by age.
- Reject duplicate names, recovery without a name or period, periods on disabled rules, invalid units, overflow and recovery on non-delete actions. Check that the prior policy remains active.
- Match one row with irreversible, seven-day and 30-day rules. Check one payload, distinct per-rule deadlines, restore at both boundaries, exactly-once retries, protection through reload and explicit release.
- Race restore against a newer write, point delete, range delete and purge. Test identical append occurrences, stale rule revisions, exhausted storage and crashes before and after each publication. Reopen and compare history, visibility, protection and space reclamation.
- Reload while a compactor is active. Check inherited rules on old and new partitions, stale handles, invalid expressions, direct replacement, explicit disable and reopen. A legacy table must reject the TTL section.
- Test a flag, compound filters, nulls, two overlapping rules and duplicate append occurrences. Compare preview with the deleted occurrences at the same generation, revision and cutoff.
- Exercise one nanosecond before, at and after expiry, leap years, January 31 plus one month, negative offsets and overflow. Test a single run without new writes.
- Patch a winner or replace the policy between evaluation and publication. Reject the stale candidate. Replay an older revision after deletion and verify that it stays hidden.
- Pin a reader, expire all rows, interrupt each publication phase and reopen. Check both recovery slots, logical sequence, tokens, point reads, scans and aggregates against the selected root.
- Verify delete precedence, default resets, forbidden key resets, repeated rollups with late input, partial and complete part expiry, conflicting destinations and rejected capabilities. A rejected policy must leave the previous revision and contents intact.

Verified: [1.23.0 examples and tests](../stages/ttl.md#verification) | Assumptions: UTC and partition-local publication | Check before sharing: target workload and recovery capacity.
