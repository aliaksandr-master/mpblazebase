# Parameterized views

[Rust contract](../../src/views.rs) | [Roadmap](../../README.md)

## Planned behavior

| Target | Status | Observable behavior |
| --- | --- | --- |
| [1.11.0](../stages/1.11.0.md) | Planned | Bind named typed filters and projections to a snapshot. |
| [1.12.0](../stages/1.12.0.md) | Planned | Add grouping and order-sensitive aggregates. |
| [1.13.0](../stages/1.13.0.md) | Planned | Validate compiled and hybrid plans against the same dependencies. |

### Bind a query by name

Named views describe typed expressions, filters, projections, grouping and aggregates in TOML. Plans bind to a schema and view version. Invalid types or unavailable functions fail validation. Dynamic, compiled and hybrid execution share the same semantics and typed intermediate representation.

```toml
# Draft illustration only
[views.above_price]
parameters = { minimum = "decimal(20,8)" }
select = ["trade_id", "price"]
filter = "price > :minimum"
```

Register `above_price`, obtain its validated plan and pass a snapshot and encoded parameters to `Executor::execute`. Bind `minimum` as decimal `100.00000000`. For visible trades `(42, 100.00000000)` and `(43, 101.50000000)`, return only `(43, 101.50000000)`. A second call with `minimum = 102.00000000` reuses the plan and returns no rows.

The expression language is a constrained typed tree of field references, bound parameters, constants and registered calls. It does not evaluate arbitrary native code from TOML. Reject unknown functions, incompatible types and ambiguous null semantics before scanning. Cache plans by view version and compatible projected dependencies. Applications supply parameter values independently of the plan.

### Extend a view with grouping

Once aggregates are available, bind a positive interval in nanoseconds and group visible trades by venue and bucket. Use a deterministic order within each bucket.

```toml
[views.ohlcv]
parameters = { interval = "duration_ns" }
order = ["timestamp", "venue", "trading_day", "trade_id"]
group_by = ["venue", "time_bucket(timestamp, :interval)"]
select = ["open(price, timestamp)", "high(price)", "low(price)", "close(price, timestamp)", "sum(volume)"]
```

The typed plan and view hash include the full input order. For equal timestamps, the remaining key fields break ties for both interpreted and generated OHLCV aggregation. Compiled views validate hashes before use. See [code generation](17-codegen.md) and [aggregates](16-aggregates.md).

Where duplicate append-only rows can share every declared tie breaker, require a further deterministic ordering rule for an order-sensitive result.

## Acceptance checks

- Pass a missing parameter, an incompatible value and an unknown function. Reject each before reading pages.
- Run both minimum values concurrently on one plan. Neither invocation may inherit the other's bindings.
- Change the order of tied inputs and invalidate the affected plan hash. Compare interpreted and compiled results under the new definition.

## Implemented behavior

None yet.

Verified: interface scope | Assumptions: proposed behavior | Check before sharing: implementation status.
