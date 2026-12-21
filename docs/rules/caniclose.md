<!-- caniclose checklist v2 -->
# Close-out checklist

`/caniclose` reads this file on every full run and judges each item below
against the session: an item still open is a row of its report. Edit the
items to fit this project; the binary never rewrites this file.

The project's own full gate, the one command that checks the whole tree
(write it after the colon; left empty, no check command is declared):

check-command: make check

## Standard items

- Run the capture stage of `/caniclose` after the last commit, so what the
  session learned is in the knowledge base.
- Commit your own changes with `/git-commit`.
- When working in a linked worktree, land it with `/git-worktree-merge`.

Removing a standard line here does not disable the checks built into
caniclose: those always run.

## Project items

- Check the [roadmap](../../README.md), feature contracts and stage links.
  Record verified behavior with its version, example and tests. Follow the
  [compatibility rules](../compatibility.md) when changing a status.
- Run `make check` and `make links`. Keep AGENTS.md, CLAUDE.md and GEMINI.md
  identical. Keep public documentation in English and local notes in docs_ru/.
- For storage changes, check [failure and recovery cases](../test-plan/TP-001-acceptance.md)
  on real files and enforce the project's 95% coverage thresholds.
- For a release, follow the [release procedure](../development.md#release-procedure).
  Check one reviewed batch on dev, confirm approval before pushing, and verify
  the published archive checksum and branch alignment after release.
