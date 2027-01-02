# fabric-utils

Shared PySpark utility library for Microsoft Fabric notebooks, delivered as a wheel installed into a Fabric **Environment** item. Targets **Fabric Runtime 2.0 only** (Spark 4.1.1, Delta Lake 4.2, Python 3.13). Local development uses the same Python 3.13. The Spark-free core also installs on Python 3.12, the default kernel of Fabric Python notebooks.

This file is the single source of truth for coding agents. `CLAUDE.md` and `.github/copilot-instructions.md` only point here and hold tool-specific notes; put shared guidance in this file, not in them.

## Commands

The toolchain is Astral's: [uv](https://docs.astral.sh/uv/) manages Python, the environment and the lock file, ruff
lints and formats, ty type-checks. Install uv first; it installs everything else.

```sh
# Install for development: creates .venv with Python 3.13 (.python-version) and installs the versions in uv.lock
uv sync

# Lint + format (must pass before any PR; tests are linted too)
uv run ruff check src tests scripts noxfile.py
uv run ruff format --check src tests scripts noxfile.py

# Type check (must pass, 0 diagnostics; pyproject.toml lists the paths: src, scripts, noxfile.py)
uv run ty check

# Tests without Spark (~5s)
uv run pytest

# Spark-marked tests need Java 21 + Linux/WSL (Windows lacks winutils). CI runs them with
# FABRIC_UTILS_REQUIRE_SPARK=1 so a missing JVM fails instead of silently skipping.
# scripts/spark-test.sh serialises runs with flock (concurrent runs queue, they do not hang); run one at a time.
# It expects, inside WSL, JDK 21 at ~/jdk21 and a Python 3.13 venv at ~/fu-venv, built from the lock with
# `UV_PROJECT_ENVIRONMENT=~/fu-venv uv sync --locked` (scripts/setup.ps1 provisions both).
# The first run downloads the Delta jars (minutes). Run specific files rather than the whole suite.
# From Git Bash (MSYS_NO_PATHCONV=1 stops /mnt/c/... being rewritten):
MSYS_NO_PATHCONV=1 wsl -d Ubuntu -- bash /mnt/c/<path-to-repo>/scripts/spark-test.sh tests/unit/<file> -q -p no:cacheprovider

# Task runner (same sessions CI uses)
uv run nox -l

# Change a dependency: edit pyproject.toml (or `uv add <pkg>` / `uv add --group dev <pkg>`), then commit uv.lock too
uv lock

# Regenerate the tables in README.md / specs/conventions.md after changing autorun.FEATURES, spark_settings.SETTINGS
# or MetadataConfig (tests/scripts/test_docs_tables.py fails while they are stale)
uv run python scripts/docs_tables.py --write README.md
uv run python scripts/docs_tables.py --write specs/conventions.md

# Check the links and the navigation of the wiki pages built from docs/ and specs/ (--output DIR writes them)
uv run python scripts/build_wiki.py --check

# Build wheel
uv build --wheel

# Manual deploy of the local build to a Fabric workspace with the Fabric CLI (`--group deploy` installs it; needs
# `fab auth login`; creates the workspace, lakehouse and Environment when missing; --dry-run changes nothing)
uv run --group deploy python scripts/deploy_workspace.py --workspace <name> --capacity <capacity>

# Verified wheel for manual upload to a Fabric Environment (Windows; installs missing prereqs)
powershell -ExecutionPolicy Bypass -File scripts/build.ps1 [-SkipTests]
```

## Definition of done

Work is not done until every item that applies holds:

- `uv run nox` passes (default sessions `lint`, `typecheck`, `tests`; `uv run nox -s format` rewrites files).
- A change to the dependencies in `pyproject.toml` comes with the regenerated `uv.lock` (`uv lock`). CI installs with `--locked` and fails on a stale lock.
- The Spark suite passes for changes under `patterns/`, `lakehouse/` or `utils/frames.py`.
- A confirmed defect has a regression test named after it.
- A user-facing change has a PR title that reads as its changelog entry (see Commits and changelog). Never edit `CHANGELOG.md` or `.release-please-manifest.json` by hand; release-please writes both.
- A change to `autorun.FEATURES`, `spark_settings.SETTINGS` or `MetadataConfig` comes with regenerated doc tables.
- A changed user-facing error message is also changed in `docs/troubleshooting.md`, which quotes the messages verbatim.
- A new, renamed or removed file in `docs/` or `specs/` is also changed in `SECTIONS` in `scripts/build_wiki.py` and in `docs/README.md`, the wiki home page (`tests/scripts/test_build_wiki.py` checks both and every link).
- A change to `direct_interface/` has been run against a real DIRECT database (see Testing).
- A change that depends on Fabric behaviour has a row in `docs/verification.md`. Never report something as verified in Fabric unless it was run there; say what is still unverified instead.

## Architecture rules

- **`import fabric_utils` is Spark-free.** The root package, `result`, `metadata_conventions`, `nb_contract` and `autorun` do not import PySpark. Subpackages are reached through lazy `__getattr__` loaders. Never add a top-level `pyspark`, `delta`, `pyodbc`, `sqlalchemy` or `azure` import to any `__init__.py` or to those modules. `test_module_import_is_spark_free` (in `tests/unit/test_package_exports.py`) enforces this for every module in `SPARK_FREE_MODULES`; add a new Spark-free module there, and fix a failure by moving the import into the function that needs it.
- **`autorun.py` is the single entry point for notebooks.** Notebooks call `init(spark=spark)` then `inject(globals(), include={...})`. New notebook-facing functionality is registered as a feature in `autorun.FEATURES`, not wired ad hoc.
- **`metadata_conventions.MetadataConfig` is the single source of truth for naming and vocabulary.** Column names, layer prefixes, hashing parameters, current-flag and change-type vocabularies, and the display timezone live there. Never hard-code any of them.
- **`patterns/hashing.py` is the only hashing implementation.** Checksums, business keys and surrogate keys come from there; `patterns.transforms` calls it; no other module may compute a digest.
- **`result.Result[T]` is the standard failure envelope.** Any operation that can fail returns `Result`; never create alternative result types, never duck-type `hasattr(x, 'success')`.
- **`direct_interface/` is the SQL orchestrator.** Do not add a parallel SQL client.
- **Spark 4 / Spark Connect compatibility.** Never use `df.rdd`, `df._jdf`, `sparkContext`, `SparkContext._active_spark_context`, `input_file_name()`, or closures that mutate driver state inside `foreachBatch`. Use `try_to_timestamp` / `try_cast` where a parse failure must become NULL. `uuid()` is not deterministic across actions; keys come from `hashing.surrogate_key_expr`.
- **Delta 4.2 defaults are the baseline.** `spark_settings.py` lists only settings that change behaviour relative to Runtime 2.0; do not re-add runtime defaults or retired keys (`RETIRED_KEYS`).

## Code conventions

- **Python 3.12 is the syntax floor** (`X | Y`, PEP 695 generics, `datetime.UTC`, `zoneinfo`); ruff `target-version` and ty `python-version` are 3.12 so 3.13-only syntax and APIs are caught, and CI runs the non-Spark suite on 3.12. Develop on 3.13. Single quotes; 120-char lines (ruff format).
- **Docstrings on all public functions**, numpy convention (ruff D rules).
- **`from __future__ import annotations`** at the top of every module; type-only imports behind `if TYPE_CHECKING:`.
- **No `print()` in library code** (ruff T20). Use `logging.getLogger(__name__)`; notebook-facing rendering lives in `utils/print.py`.
- **PySpark aliases:** `F` for functions, `T` for types, `W` for window.
- **`__all__` lists sorted alphabetically** and kept in sync with each package's `_LAZY_ATTRS`.
- Do not add compatibility wrappers or aliases for APIs outside the release 1 surface.

## Dependency rules

- **`pyspark` and `delta-spark` are the `spark` extra only** (pinned to Runtime 2.0: `pyspark==4.1.1`, `delta-spark==4.2.0`; delta-spark 4.2 requires pyspark ≤ 4.1.1). Never add them to core dependencies.
- **uv is the only installer.** `uv.lock` is committed, and local work, the scripts and CI install from it (`uv sync --locked`). Never add `pip install`, `python -m venv` or `actions/setup-python` to a script, workflow or document. The lock pins development only: the wheel keeps the ranges in `[project.dependencies]`.
- **Development tooling lives in `[dependency-groups]`** (`lint`, `typecheck`, `test`, the default `dev` that includes them, and `deploy`), not in extras. Extras (`spark`, `keyvault`) are for users of the wheel.
- **The build backend stays setuptools with setuptools-scm**, because the version comes from git tags and `uv_build` cannot derive one. `uv build` drives it.
- **Core dependencies stay minimal** (`azure-identity`, `pandas`, `pyodbc`, `python-dateutil`, `requests`, `sqlalchemy`). The Environment resolves them from PyPI at publish time.
- **`zoneinfo.ZoneInfo` is the timezone API**; never reintroduce `pytz`. Human-readable times use `MetadataConfig.display_timezone`.
- Optional extra: `keyvault` (`azure-keyvault-secrets`).
- **The Fabric CLI (`ms-fabric-cli`) is the `deploy` dependency group only.** It is a tool for `scripts/deploy_workspace.py`, not a library dependency: nothing under `src/` imports it, and it stays out of `dev` so CI and the WSL Spark venv do not install it. A plain `uv sync` removes it again; `uv run --group deploy ...` puts it back.

## Testing

- Tests live in `tests/unit/`, named `test_<module>.py`; delivery-script tests live in `tests/scripts/`.
- `@pytest.mark.spark` for tests needing a real session (fixture `spark_session`, session-scoped, Delta + deletion vectors on, ANSI off, matching Runtime 2.0); `@pytest.mark.fabric` for tests needing `notebookutils`.
- Prefer mocking for anything that is not genuinely about Spark semantics; every confirmed defect gets a named regression test.
- `conftest.py` reuses the notebook's session inside Fabric and never stops it.
- `direct_interface` unit tests use a fake client and cannot catch transaction, autocommit or schema bugs. Verify changes there against a real DIRECT database (for example a local SQL Server instance with the DIRECT dacpac published) before calling them done.

## Commits and changelog

- Work on a branch (`feat/...`, `fix/...`, `docs/...`); never commit to `main` directly.
- **Conventional Commits.** The subject type maps to a Keep a Changelog heading: `feat:` → Added, `refactor:` → Changed, `deprecated:` → Deprecated, `removed:` → Removed, `fix:` → Fixed, `security:` → Security; `chore:`, `docs:`, `test:`, `ci:`, `build:` and `style:` are omitted from the changelog. `test:` is tests only, `ci:` is workflows, `build:` is packaging and scripts, and `style:` is formatting. Walkthrough and reference notebooks are `docs:`. Append `!` after the type/scope for breaking changes (`feat!:`).
- Subject under 72 characters including the prefix, imperative mood, no trailing period.
- **PRs are squash merged, so the PR title becomes the commit subject on `main`** and, for a type that maps to a heading, the changelog entry. Write it for users of the library. `pr-title.yml` checks the format.
- To say more than the title, or to list several changes, put the entries in the PR description between `BEGIN_COMMIT_OVERRIDE` and `END_COMMIT_OVERRIDE`, one Conventional Commit per paragraph. It works after the merge too, until the release PR is merged.
- The types are listed in `release-please-config.json`, `pr-title.yml` and the copilot file below; a test compares them.
- `.github/copilot-commit-message.instructions.md` repeats the commit rules because VS Code's commit-message generator reads only that file. Change both together.

## What not to do

- Don't add notebook-specific business logic; this is a utility library.
- Don't create new top-level modules without discussion. Current layout: modules `autorun`, `common_imports`, `metadata_conventions`, `result`, `spark_settings` plus subpackages `direct_interface`, `lakehouse`, `nb_contract`, `patterns`, `utils`.
- Don't import from `autorun` in other modules; it imports from them.
- Don't modify `_version.py` (generated by setuptools-scm from git tags; git-ignored).
- Don't reintroduce the OneLake ZIP / `addPyFile` loader; the wheel in the Environment is the install path.

## Versioning and release

Version comes from git tags via setuptools-scm (`git tag v0.3.0` → `0.3.0`; fallback `0.0.0`). The library stays on `0.y.z`: a minor release may change an API, and the changelog lists each such change under **BREAKING CHANGES**.

Flow: PR → CI → merge → `release-please.yml` opens or updates the release PR (version, `CHANGELOG.md`, `.release-please-manifest.json`) → a maintainer merges it → `release-please.yml` creates the tag `vX.Y.Z` and a draft GitHub Release → the tag starts `release.yml`, which re-runs CI on the tagged commit, builds the wheel, attaches it and publishes the draft. `feat` and breaking changes bump the minor part, every other listed type the patch part; a `Release-As: X.Y.Z` commit footer overrides.

`release-please.yml` acts as a GitHub App (variable `FABRIC_UTILS_BOT_CLIENT_ID`, secret `FABRIC_UTILS_BOT_PRIVATE_KEY`). Don't switch it to `GITHUB_TOKEN`: CI on the release PR would wait for approval and the tag would not start `release.yml`.

`deploy.yml` is an example for people who run their own copy of this repository; this project deploys nowhere and leaves `DEPLOY_ON_RELEASE` unset. When that variable is `true`, `release.yml` calls it as a reusable workflow to upload the wheel to the Fabric Environment per GitHub Environment (dev/test/prod) and publish it. It also has `workflow_dispatch` with a tag input for redeploys.

`wiki.yml` replaces the GitHub wiki with the output of `scripts/build_wiki.py` when `docs/` or `specs/` change on `main`. The wiki is a one-way copy; never edit it directly.

Local task runner: `uv run nox -l` lists lint, format, typecheck, tests, tests_spark, build, deploy_env, deploy_workspace. `scripts/deploy_workspace.py` is the manual path: it drives the Fabric CLI to set up a workspace and deploy the local build, and CI never runs it. Delivery scripts live in `scripts/` (Python, plus the Windows helpers `setup.ps1` and `build.ps1`), reference notebooks in `reference-notebooks/`. `README.md` documents the delivery setup (`.github/`, `scripts/`, `noxfile.py`, `reference-notebooks/`) in full.

## Further reading

Read the spec for the area you are changing before you change it.

- `specs/architecture.md` — module structure, deployment model, dependency direction
- `specs/conventions.md` — metadata naming contracts, hashing canonicalisation, vocabularies
- `specs/testing.md` — test patterns, mocking strategies, Spark suite, in-Fabric runner
- `specs/roadmap.md` — planned work after 0.1.0 in dependency order, the known gaps in released code, and what is deliberately not planned
- `docs/verification.md` — what has and has not been verified in a Fabric workspace; add a row for every change that depends on Fabric behaviour
- `docs/` — user documentation: `concepts.md`, `result.md`, `maintenance.md`, `delivery.md` (release and deploy pipeline in full), `troubleshooting.md`, `glossary.md`
- `CONTRIBUTING.md` — the short human version of these rules; keep it consistent with this file
