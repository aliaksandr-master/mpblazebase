# MPBlazeBase

- Start with [the feature roadmap](README.md) and [the design documents](docs/index.md). Read the relevant feature and its acceptance criteria before changing a contract.
- Keep this stage interface-only. Add runtime behavior only when explicitly requested. Keep the Rust core independent of async runtimes and language bindings.
- Keep public files in English. Leave private research and local notes under the ignored `docs_ru/` directory.
- Follow the [compatibility and status rules](docs/compatibility.md). Link stages and features both ways. Move only verified behavior to Implemented with its version, example and tests.
- Keep adapters in [clients](clients/README.md). Run `make check` and check Markdown links.
- Develop and integrate changes on `dev`. Reserve `main` for reviewed releases. See the [release procedure](docs/development.md#release-procedure).
- Accumulate a substantial, coherent series of commits with a clear benefit to users. Keep planned features unversioned. Do not bump, merge into `main` or publish for each feature or commit.
- Review the cumulative diff since the last published crate, compatibility, tests and measurements. Update README and guides for the batch. Prepare one version on `dev` in a separate version commit.
- After approval and successful checks, merge the tested `dev` into `main`, push `main`, publish once from that clean commit and verify the registry digest. Bring the release back into `dev` before the next batch.
- Keep AGENTS.md, CLAUDE.md and GEMINI.md identical. Never push without approval.
