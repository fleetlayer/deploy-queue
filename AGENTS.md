# Deploy Queue: rules for AI agents

Read `README.md` first. This repository is public and open source (Apache-2.0), built in public: no private
hostnames, tokens, private repository names, customer data or any one project's settings go into it. A project's own
settings file lives in that project's private infrastructure repo.

- Everything project-specific is configuration (`src/config.rs`, `examples/deploy-queue.yaml`). Never add a project's
  job names, environments or wording to the code.
- The queue's rules live in `src/queue.rs`, each change in one SQLite transaction. Add a test in `tests/api.rs` for any
  rule you add or change.
- Where a holder is in its pipeline is `src/pipeline.rs`, from the settings' steps and CI's jobs. Test new step logic
  there with the example settings.
- Schema changes are a new `SCHEMA_Vn` step in `src/queue.rs`'s `migrate`, with a test that migrates the old schema.
  Existing databases must open and migrate in place: their history is kept.
- Agents' CLIs depend on the HTTP API. Keep changes backwards compatible, or say in the release notes what changed.
- A failed announcement is logged and never fails the request. A failed GitHub read leaves the entry as it was.
- Tokens: only their SHA-256 is stored (`src/auth.rs`). Never log a token or a request's `Authorization` header.
- Builds and tests run on a build server, never on a laptop or a small agents VM: `scripts/on-dev clippy|test|format`
  (the host goes in `.dev-host`, gitignored). Before every commit: `scripts/on-dev clippy` and `test`.
- Run `mise install && lefthook install` once per clone. The pre-commit hook formats staged Rust files
  (`scripts/format-rust`: local rustfmt, or the build server's over SSH), fixes typos and scans for secrets, and stages
  its fixes. CI never fails on formatting: don't add a `fmt --check` gate.
- `scripts/lint` runs what CI's Lint workflow runs, with the tools pinned in `mise.toml` (each release at least 7 days
  old): actionlint and zizmor (workflows; every action pinned to a commit SHA, `pinact run` pins a new one), typos,
  Betterleaks (secrets, the whole history), ShellCheck, hadolint, cargo-deny (advisories, licences, sources). The
  pre-push hook runs it. Each tool's exceptions are in its config at the root, each with its reason; fix what a check
  finds rather than adding one.
- Each image is pushed under its commit, then started (`scripts/smoke-image`), scanned (`scripts/scan-image`, Trivy:
  fixable HIGH and CRITICAL; exceptions in `.trivyignore.yaml` expire within 6 months) and attested before `:main`
  moves to it. Base images are pinned by digest; Dependabot proposes updates after a 7-day cooldown.
- Every commit is signed.
