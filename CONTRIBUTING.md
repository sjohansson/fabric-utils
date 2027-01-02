# Contributing

Bug reports and pull requests are welcome. For a new feature, open an issue first, so that the design can be agreed
before you write code: [specs/roadmap.md](specs/roadmap.md) lists what is planned and
[AGENTS.md](AGENTS.md#what-not-to-do) lists what the library does not take.

Please follow [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) in all project interactions.

[AGENTS.md](AGENTS.md) holds the rules for this repository (architecture, code conventions, dependencies, tests and
commits). They apply to people and to coding agents alike. This page is the short version.

## Set up

You need [uv](https://docs.astral.sh/uv/getting-started/installation/). It installs Python 3.13, creates `.venv`
and installs the versions pinned in `uv.lock`. The Spark tests also need Java 21 and Linux, macOS or WSL.

```sh
uv sync
```

Run every tool through `uv run` (`uv run nox`, `uv run pytest`), or activate `.venv`. On Windows,
`scripts/setup.ps1` does the same and installs what is missing; see [docs/delivery.md](docs/delivery.md).
To deploy a local build to a workspace, run `scripts/deploy_workspace.py` with `uv run --group deploy`: the `deploy`
dependency group holds the Fabric CLI, and `setup.ps1` installs it too.

When you change a dependency in `pyproject.toml`, run `uv lock` and commit `uv.lock` with it. To run the checks on
every commit, install the hooks once with `uvx pre-commit install`.

## Before you open a pull request

1. Work on a branch (`fix/...`, `feat/...`, `docs/...`), never on `main`.
2. Run the gate. All of it must pass:

   ```sh
   uv run nox                    # ruff check, ruff format --check, ty check, and the tests that need no JVM
   uv run nox -s tests_spark     # when you changed patterns/, lakehouse/ or utils/frames.py
   ```

3. Add tests. Every fixed defect gets a regression test that is named after it. Use a mock for anything that is not
   about Spark semantics, and mark tests that need a session with `@pytest.mark.spark`.
   [specs/testing.md](specs/testing.md) has the patterns.
4. Give the pull request a [Conventional Commit](AGENTS.md#commits-and-changelog) title, for example
   `fix(patterns): escape backticks in transform column references`. Pull requests are squash merged and
   release-please writes [CHANGELOG.md](CHANGELOG.md) from the titles, so do not edit that file.
5. Regenerate the tables when you changed `autorun.FEATURES`, `spark_settings.SETTINGS` or `MetadataConfig`:

   ```sh
   uv run python scripts/docs_tables.py --write README.md
   uv run python scripts/docs_tables.py --write specs/conventions.md
   ```

6. Change documentation in `docs/` and `specs/`, never in the wiki, which is generated from them. A new document also
   goes in `SECTIONS` in `scripts/build_wiki.py` and on the home page `docs/README.md`.
7. Write commit subjects in the same format: under 72 characters, imperative mood.

## What cannot be tested here

Local Spark and CI do not have `notebookutils`, OneLake, materialized lake views or the Fabric build of Delta. If
your change depends on one of them, say so in the pull request under a "Needs verification" heading and say what you
ran. Do not write that something was verified in Fabric unless you ran it there.
[docs/verification.md](docs/verification.md) lists what has been checked in a Fabric workspace and what has not.

## Reporting a bug

Open an issue with the library version (`fabric_utils.__version__`), the Fabric runtime, the smallest code that shows
the problem, and the full error. For a security problem, follow [SECURITY.md](SECURITY.md) and do not open a public
issue.
