# Deploy Queue: rules for AI agents

Read `README.md` first. This repository is public and source-available (FSL-1.1-ALv2), built in public: no private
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
- Builds and tests run on a build server, never on a laptop or a small agents VM: `scripts/on-dev clippy|test|fmt`
  (the host goes in `.dev-host`, gitignored). Before every commit: `scripts/on-dev fmt`, `clippy` and `test`.
- Every commit is signed.
