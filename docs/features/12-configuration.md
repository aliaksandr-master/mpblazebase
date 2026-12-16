# Table configuration

[Rust contract](../../src/config.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.1.0](../stages/1.1.0.md) | Planned | Generate and validate table settings independently of single-file access. |
| [1.4.0](../stages/1.4.0.md) | Planned | Configure admission limits and sync scheduling. |
| [1.5.0](../stages/1.5.0.md) | Planned | Declare replacement semantics explicitly for new contracts. |
| [1.7.0](../stages/1.7.0.md) | Planned | Choose automatic or manual compaction. |
| [1.11.0](../stages/1.11.0.md) | Planned | Load versioned view definitions. |
| [1.15.0](../stages/1.15.0.md) | Planned | Coordinate contract changes with schema migration. |
| [1.16.0](../stages/1.16.0.md) | Planned | Enable qualified multi-process ownership explicitly. |

### Create a table description

The planned `mpblaze.toml` separates the persistent table contract, operational settings and versioned views. The canonical schema is embedded in each file. Views and operational settings require their own backup. Editing text cannot silently redefine identity or version semantics.

Start with a validated Rust descriptor. Call `config::Control::generate`, choose the table root, persist the complete settings atomically and pass them to `TableFactory`. The following draft uses append-only semantics. The `revision` column is ordinary data until replacement is explicitly enabled.

```toml
# Draft illustration, not a supported API
[table]
name = "trades"
partition_field = "trading_day"
path = "{year}/{month}/{day}.mpart"
sort = ["venue", "timestamp", "trade_id"]
key = ["venue", "trading_day", "trade_id"]

[storage]
access = "auto"
multi_process = false
durability = "strict"

[schema]
fields = [
  { id = 1, name = "venue", type = "utf8" },
  { id = 2, name = "trading_day", type = "date" },
  { id = 3, name = "trade_id", type = "u64" },
  { id = 4, name = "timestamp", type = "timestamp_ns" },
  { id = 5, name = "revision", type = "u64" },
  { id = 6, name = "price", type = "decimal(20,8)" },
  { id = 7, name = "volume", type = "u64" },
]
```

Given venue X, trading day 2026-01-02 and trade ID 42, opening this table selects `2026/01/02.mpart` under the root. When compaction becomes available, a `[compaction]` section can set `mode = "auto"` independently of the schema.

### Reload safely

Opening checks table and partition identity, schema and contract hashes. Unknown mandatory features fail explicitly. See [migration](13-migration.md) and [views](15-views.md).

Increase `Settings::version` for a new configuration and call `reload`. Validate the complete candidate before swapping bindings between queries. An active scan keeps the previous plan. Reject malformed input without replacing the last valid settings. Inspection can reconstruct physical descriptors from file headers. Keep a separate backup of policies and views.

### Forward-compatible settings

Keep advisory settings inside a dedicated namespace such as `[hints]`. A reader that lacks the requested prefetch optimization may select a slower equivalent path and list the ignored property. Reject unknown keys in required sections and unsupported changes to schema, identity, version order, durability or ownership. Preserve unrecognized optional fields when regenerating TOML. See [profile negotiation](../compatibility.md).

## Acceptance checks

- Generate, parse and regenerate a descriptor. Compare field IDs, parameters, hashes and the route for the example key.
- Reload a changed queue limit on a supporting engine. Verify the new policy and unchanged storage identity.
- Reload truncated TOML and then change the key. Both fail, and the previous configuration still serves queries.

## Implemented behavior

None yet.

Verified: interface scope | Assumptions: proposed behavior | Check before sharing: implementation status.
