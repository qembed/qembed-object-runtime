# Qembed Object Runtime — Rust workspace

The Rust implementation of Qembed Object Runtime.

## Project status

See [RUST_PROJECT_REPORT.md](RUST_PROJECT_REPORT.md) for the current architecture, completed work, verified CI/test evidence, open gaps and next steps.

## Workspace

- `qembed-domain` — domain contracts and types
- `qembed-store` — PostgreSQL persistence and SQLx migrations
- `qembed-llm` — chat-provider adapters
- `qembed-tools` — tool adapters and execution
- `qembed-runtime` — orchestration and `qembed-eval` binary
- `qembed-api` — HTTP/API adapters and composition root

Do not add a seventh crate without an architecture decision.

## Local validation

The current CI baseline uses Rust 1.100.0 and PostgreSQL 19 / pgvector 0.8.7. From the repository root:

```bash
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
bash scripts/test-postgres.sh
```

See the project report for the exact latest CI run and compatibility caveats.
