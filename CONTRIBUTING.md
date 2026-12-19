# Contributing

Bug reports and pull requests are welcome. For a new feature, open an issue first, so that the design can be agreed
before you write code: [specs/roadmap.md](specs/roadmap.md) lists what is planned and
[AGENTS.md](AGENTS.md#what-not-to-do) lists what the library does not take.

Please follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) in all project interactions.

[AGENTS.md](AGENTS.md) holds the rules for this repository (architecture, code conventions, dependencies, tests and
commits). They apply to people and to coding agents alike. This page is the short version.

## Set up

You need Python 3.13. The Spark tests also need Java 21 and Linux, macOS or WSL.

```sh
python -m venv .venv
.venv/Scripts/python -m pip install -e ".[dev]"   # .venv/bin/python on Linux and macOS
```

On Windows, `scripts/setup.ps1` does the same and installs what is missing; see [docs/delivery.md](docs/delivery.md).
Add the `deploy` extra (`".[dev,deploy]"`, which `setup.ps1` installs) for the Fabric CLI if you want to deploy a
local build to a workspace with `scripts/deploy_workspace.py`.

## Before you open a pull request

1. Work on a branch (`fix/...`, `feat/...`, `docs/...`), never on `main`.
2. Run the gate. All of it must pass:

   ```sh
   nox                    # ruff check, ruff format --check, pyright src, and the tests that need no JVM
   nox -s tests_spark     # when you changed patterns/, lakehouse/ or utils/frames.py
   ```

3. Add tests. Every fixed defect gets a regression test that is named after it. Use a mock for anything that is not
   about Spark semantics, and mark tests that need a session with `@pytest.mark.spark`.
   [specs/testing.md](specs/testing.md) has the patterns.
4. Add an entry under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md) for a change that users can see.
5. Regenerate the tables when you changed `autorun.FEATURES`, `spark_settings.SETTINGS` or `MetadataConfig`:

   ```sh
   python scripts/docs_tables.py --write README.md
   python scripts/docs_tables.py --write specs/conventions.md
   ```

6. Write the commit subject as a [Conventional Commit](AGENTS.md#commits-and-changelog): under 72 characters,
   imperative mood, for example `fix(patterns): escape backticks in transform column references`.

## What cannot be tested here

Local Spark and CI do not have `notebookutils`, OneLake, materialized lake views or the Fabric build of Delta. If
your change depends on one of them, say so in the pull request under a "Needs verification" heading and say what you
ran. Do not write that something was verified in Fabric unless you ran it there.
[docs/verification.md](docs/verification.md) lists what has been checked in a Fabric workspace and what has not.

## Reporting a bug

Open an issue with the library version (`fabric_utils.__version__`), the Fabric runtime, the smallest code that shows
the problem, and the full error. For a security problem, follow [SECURITY.md](SECURITY.md) and do not open a public
issue.
