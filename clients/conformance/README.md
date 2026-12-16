# Client conformance cases

[Client matrix](../README.md) · [Acceptance plan](../../docs/test-plan/TP-001-acceptance.md)

Planned home for small deterministic golden files, producer descriptors and expected logical records. No runtime fixtures exist yet. Keep the fixture version, schema, file profile, generating release, digest, expected rows and expected typed errors together. Never regenerate old fixtures in place.

| Case | Expected observation |
| --- | --- |
| Two raw rows with key 7 | Both rows survive the 1.0 append-only round trip. |
| ID 9007199254740993 and decimal 12.3400 | Preserve every bit and a scale of four. |
| Null and zero | Retain distinct validity bits in both bulk and row paths. |
| Snapshot held during an append | The previous result remains unchanged until a new snapshot is opened. |
| Unknown optional prefetch hint | Same logical rows, with an ignored-hint diagnostic. |
| Required unsupported tombstone | Reject before returning rows or modifying the file. |

## Versioned fixture

Use a separate replacing partition containing one trade with ID 9007199254740993, price 12.3400, timestamp 1700000000000000001 ns and initial token `(revision=4, commit_seq=1, op_index=0)`. On a fresh fixture, patch the price to 12.3500 at revision 5 with that token. The single successful next commit yields `(5, 2, 0)`. Reusing the old token returns a conflict. An append-only fixture rejects conditional updates with `Unsupported` before any mutation.

For each case, record which producer, consumer and core versions ran it and which compatibility profile they negotiated. An unsupported test is distinct from a passing one.

Verified: proposed cases only | Assumptions: future fixtures | Check before sharing: executable results.
