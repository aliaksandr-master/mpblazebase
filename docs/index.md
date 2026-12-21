---
id: INDEX
type: index
title: Knowledge base index
status: GENERATED
lang: en
template: index@1
---

# INDEX. Knowledge base index

<!-- This file is written and refreshed by `codeit-doc index`; manual edits will be overwritten. -->

Every document of the knowledge base by type, and the graph of their links.

## PRD

| ID | Title | Status | Open | Path |
|---|---|---|---|---|
| PRD-001 | Embedded storage requirements | DRAFT | 1 | [prd/PRD-001-embedded-storage.md](prd/PRD-001-embedded-storage.md) |

## Architecture

| ID | Title | Status | Open | Path |
|---|---|---|---|---|
| ARCH-001 | Partition storage architecture | DRAFT | 1 | [architecture/ARCH-001-partition-storage.md](architecture/ARCH-001-partition-storage.md) |
| ARCH-002 | Embedded multi-model database architecture | DRAFT | 2 | [architecture/ARCH-002-multi-model.md](architecture/ARCH-002-multi-model.md) |

## Behavior specs

| ID | Title | Status | Open | Path |
|---|---|---|---|---|
| BS-001 | Observable storage contracts | DRAFT | 1 | [behavior/BS-001-storage-contracts.md](behavior/BS-001-storage-contracts.md) |

## Test plans

| ID | Title | Status | Open | Path |
|---|---|---|---|---|
| TP-001 | Acceptance and failure testing | DRAFT | 1 | [test-plan/TP-001-acceptance.md](test-plan/TP-001-acceptance.md) |

## Glossary

| ID | Title | Status | Open | Path |
|---|---|---|---|---|
| GLOSSARY | Storage vocabulary | DRAFT | 0 | [glossary.md](glossary.md) |

## Implementation plans

| ID | Title | Status | Open | Path |
|---|---|---|---|---|
| PLAN-0001 | Multi-model database implementation plan | DRAFT | 0 | [plan/PLAN-0001-multi-model.md](plan/PLAN-0001-multi-model.md) |

## Link graph

- ARCH-001 -> PRD-001
- ARCH-002 -> ARCH-001
- ARCH-002 -> GLOSSARY
- ARCH-002 -> PRD-001
- BS-001 -> ARCH-001
- BS-001 -> PRD-001
- PLAN-0001 -> ARCH-002
- PLAN-0001 -> BS-001
- PLAN-0001 -> TP-001
- TP-001 -> BS-001
- TP-001 -> PRD-001
