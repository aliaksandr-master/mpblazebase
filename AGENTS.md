# MPBlazeBase

- Start with [the feature roadmap](README.md) and [the design documents](docs/index.md). Read the relevant feature and its acceptance criteria before changing a contract.
- Keep this stage interface-only. Add runtime behavior only when explicitly requested. Keep the Rust core independent of async runtimes and language bindings.
- Keep public files in English. Leave private research and local notes under the ignored `docs_ru/` directory.
- Follow the [compatibility and status rules](docs/compatibility.md). Link stages and features both ways. Move only verified behavior to Implemented with its version, example and tests.
- Keep adapters in [clients](clients/README.md). Run `make check` and check Markdown links.
- Keep AGENTS.md, CLAUDE.md and GEMINI.md identical. Never push without approval.
