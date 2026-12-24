# Contributing to QueueLens

Thanks for taking the time. This document is deliberately short and specific.

## Read first

1. [docs/PLAN.md](docs/PLAN.md) - the authoritative specification. It explains scope, architecture,
   milestones and what is explicitly out of scope.
2. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) - how the pieces fit together.
3. [docs/adr/](docs/adr/) - decisions that have already been argued about. Do not relitigate them
   without a new ADR.
4. [docs/phases/M5.md](docs/phases/M5.md) - rollups/alerts, dependency order and acceptance;
   ADR 0012 is accepted. Preserve the merged [M4 contract](docs/phases/M4.md);
   preserve the implemented [M3 contract](docs/phases/M3.md) and ADRs 0006–0010. ADR 0011 is accepted;
   [M4 validation](docs/testing/m4-dashboard.md) records local and CI acceptance.
5. [docs/DEVELOPMENT-TOOLS.md](docs/DEVELOPMENT-TOOLS.md) - CodeGraph freshness, static-analysis coverage
   and profiling appropriate to this repository's runtime.

## Ground rules

- Be decent. See [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
- Security issues never go in a public issue. See [SECURITY.md](SECURITY.md).
- One logical change per pull request. If the description needs "and also", split it.
- Do not invent benchmarks, screenshots or feature claims. If it is not measured, it is not stated.

## Development setup

```bash
git clone https://github.com/shellghostt/queuelens.git
cd QueueLens
make bootstrap   # install tooling and dependencies
make test        # unit tests
make lint        # formatting and static analysis
```

The integration suite needs real infrastructure. The BullMQ test compares the adapter's counts
against what BullMQ itself reports, so it needs Node 22 or newer and the fixture's dependencies:

```bash
make db-up       # postgres on 55433, redis on 56379
make fixture     # npm install in tests/integration/bullmq
make integration
```

Without the servers the integration tests skip themselves and say which environment variable is
missing. A skipped test is not a passing test: if you changed the adapter or the storage, make the
suite actually run.

## Code navigation

[CodeGraph](https://github.com/colbymchenry/codegraph) builds a local symbol index of this
repository. It is optional: neither the build nor CI depends on it.

```bash
codegraph init --yes .   # build the index once
codegraph status          # whether the index is current
codegraph sync            # refresh it after a change
```

The index lives in `.codegraph/`. Git ignores its database and temporary files; the
`.codegraph/.gitignore` that enforces that is tracked.

## JavaScript static analysis

The BullMQ fixture and TypeScript SDK contain JavaScript/TypeScript. The fixture is checked with
[MemGuard](https://www.npmjs.com/package/memguard), a static analyser for memory and resource
problems, pinned as a development dependency of the fixture:

```bash
make memory-check
```

The same pinned executable can analyze `sdk/typescript/src` manually; that SDK check is not a CI gate.
Static scope and runtime sampling evidence are recorded in [M3 validation](docs/testing/m3-lifecycle.md).

MemGuard requires Node 22 or newer, so the fixture's `package.json` says so and CI uses Node 22.

MemGuard reads source. It does not observe runtime behaviour, and a clean run is not evidence that
the fixture is free of memory problems.

## Commit messages

Conventional Commits, imperative mood, no trailing period:

```
feat(ingest): verify HMAC signature before persisting
fix(retry): honour Retry-After when it exceeds the base delay
docs(plan): record M2 acceptance criteria as met
```

Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `build`, `ci`, `chore`.

## Pull request process

1. Open an issue first for anything larger than a typo. It saves everyone time.
2. Branch from `main`: `feat/short-slug`, `fix/short-slug`.
3. Add tests. A pull request that reduces coverage needs a reason in the description.
4. Run `make lint` and `make test` locally before pushing.
5. Fill in the pull request template completely, including how you verified the change.
6. CI must be green. Reviewers are looking for correctness first, style second.

## Definition of done

A change is done when:

- it is implemented, not stubbed;
- it is covered by a test that fails without it;
- `docs/PLAN.md` status fields and `README.md` roadmap reflect the new reality;
- any user-visible behaviour is documented where a user would look for it;
- `api/openapi.yaml` lists the paths that exist, and only those;
- a performance claim comes with a committed report under `docs/benchmarks/`.

## Good first issues

Issues labelled `good first issue` are scoped to be completable in one sitting, with the relevant files
listed in the issue body. Claim one by commenting, then open a draft pull request early.

M5 checks: `make m5-bench` requires disposable PostgreSQL and keeps the 300 ms p95
budget unchanged. Notification tests use owned TLS receivers, never production channels.
See [M5 validation](docs/testing/m5-analytics.md) for the exact tested scope.
