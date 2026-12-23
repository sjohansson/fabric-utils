# Delivery: from a git tag to a working Fabric Environment

This page follows one release from `git tag` to a notebook that can `import fabric_utils`. It also describes the
local helper scripts (`setup.ps1`, `build.ps1`, `release.ps1`, `deploy_workspace.py`) and the GitHub workflows.

The authoritative sources are `scripts/*.ps1` (see `Get-Help .\scripts\<name>.ps1 -Full`),
`.github/workflows/release.yml`, `.github/workflows/deploy.yml`, `scripts/deploy_environment.py` and
`scripts/deploy_workspace.py --help`.

## Terms

- **Environment item.** A Fabric item in a workspace that holds a Spark runtime choice, compute settings and a list
  of libraries. Notebooks attached to it start sessions with those libraries installed. fabric-utils is delivered as a
  wheel (`.whl`, a Python package file) added to an Environment as a custom library.
- **Staging vs published.** Changes to an Environment (such as an uploaded wheel) first sit in *staging*. They take
  effect for notebooks only after **Publish**. An Environment accepts one publish at a time, and you cannot change
  libraries while a publish runs
  (<https://learn.microsoft.com/fabric/data-engineering/create-and-use-environment#save-and-publish-changes>).
- **Full vs Quick publish.** Full mode resolves dependencies and builds a stable snapshot; it typically takes 3 to 6
  minutes and Microsoft recommends it for pipelines and scheduled runs. Quick mode publishes in about 5 seconds and
  installs libraries when a notebook session starts, so it suits iteration
  (<https://learn.microsoft.com/fabric/data-engineering/environment-manage-library#select-publish-mode-for-libraries>).
  When you upload by hand in the portal you pick the mode. The scripts cannot pick it, because neither the
  Environment API nor the Fabric CLI has a publish-mode setting. A `fab import` of an Environment definition (used
  by `deploy_workspace.py` and `manual_deploy.ps1`) puts the wheel in Full mode; this was seen in a workspace with
  `manual_deploy.ps1`. `deploy_environment.py` uploads through the staging API instead, then calls
  `POST .../staging/publish` and waits for the operation. Which mode that path applies has not been verified
  (see [verification.md](verification.md)).
- **GitHub Environment.** A named deployment target in the GitHub repository settings (`dev`, `test`, `prod`). It
  holds that target's variables and secrets and can require reviewers.

## The whole path

```text
release.ps1 (local)  ->  git push tag vX.Y.Z  ->  release.yml  ->  deploy.yml (per GitHub Environment)
 CHANGELOG + tag         starts the workflow       CI, build,        upload wheel, publish, verify,
                                                   GitHub Release    optional test notebook
```

### `scripts/release.ps1`

Run on an up-to-date `main` with PowerShell 7. It:

1. Checks preflight conditions (branch `main`, no uncommitted tracked changes, up to date with `origin/main`).
2. Finds the highest `vX.Y.Z` tag reachable from `HEAD`. None means this is the first release, `v0.1.0`.
3. Takes release notes from the `[Unreleased]` section of `CHANGELOG.md`, or derives them from commit subjects since
   the last tag when that section is empty.
4. Picks the version. The library stays on `0.y.z`: minor when the notes have Added, Deprecated or Removed entries
   or a breaking change, patch otherwise. `-Bump minor|patch` overrides.
5. Rewrites the changelog (`## [X.Y.Z] - YYYY-MM-DD` above a fresh empty `[Unreleased]`) and checks the result with
   `scripts/changelog_section.py`, the same tool `release.yml` uses.
6. Commits `chore: release vX.Y.Z` and creates an annotated tag `vX.Y.Z`.
7. With `-Push`, pushes `main` and the tag atomically. Without it, prints the `git push --atomic origin main vX.Y.Z`
   command and the undo command.

Parameters: `-Bump auto|minor|patch`, `-NotesFrom auto|changelog|commits`, `-DryRun`, `-Push`, `-NoFetch`.

**`-DryRun`** prints the version and the release notes and changes nothing. Branch and clean-tree problems become
warnings instead of errors. It ends with a line saying it would commit `CHANGELOG.md` as `chore: release vX.Y.Z` and
create the tag, and that nothing was changed. It still fetches from `origin` unless you add `-NoFetch`. The sample
below is the first release, when no `vX.Y.Z` tag exists yet; dates and notes will differ.

```text
fabric-utils release (dry run)

== Preflight
  [ ok ] on main
  [ ok ] no uncommitted changes to tracked files
  [info] not fetching origin (-NoFetch)

== Last release
  [info] no vX.Y.Z tag reachable from HEAD; this is the first release (v0.1.0)

== Release notes
  [ ok ] using the [Unreleased] section of CHANGELOG.md

== Version
  [ ok ] v0.1.0 (first release)

== CHANGELOG
  [ ok ] changelog_section.py extract 0.1.0 succeeds, as release.yml requires

  ## [0.1.0] - 2026-12-17   (from CHANGELOG.md [Unreleased])

  ### Added
  - ...

== Dry run
  [info] would commit CHANGELOG.md as 'chore: release v0.1.0' and create the annotated tag v0.1.0
  [info] nothing was changed
```

### Release worked example: changelog and release body

Commit types map to changelog headings (the same table is in AGENTS.md):

| Commit type | Heading |
| --- | --- |
| `feat` | Added |
| `refactor` | Changed |
| `deprecated` | Deprecated |
| `removed` | Removed |
| `fix` | Fixed |
| `security` | Security |
| `chore`, `docs`, `test`, `ci`, `build`, `style` | omitted |

A `!` after the type (`feat!:`) or a `BREAKING CHANGE:` footer marks an entry as breaking. Subjects that are not
Conventional Commits are skipped and listed as skipped.

Suppose the last release is `v0.1.0` and `CHANGELOG.md` contains (sample):

```markdown
## [Unreleased]

### Added

- `inject(include={'keyvault'})` now provides `get_secret` and `SecretStr`.

### Fixed

- `vacuum_table` refuses a retention below the table's own setting.
```

`release.ps1` turns it into:

```markdown
## [Unreleased]

## [0.2.0] - 2027-01-15

### Added

- `inject(include={'keyvault'})` now provides `get_secret` and `SecretStr`.

### Fixed

- `vacuum_table` refuses a retention below the table's own setting.
```

There is an Added entry, so the bump is minor. The GitHub Release is named `v0.2.0` and its body is exactly the
`## [0.2.0]` section body, extracted by `scripts/changelog_section.py`:

```markdown
### Added

- `inject(include={'keyvault'})` now provides `get_secret` and `SecretStr`.

### Fixed

- `vacuum_table` refuses a retention below the table's own setting.
```

### `release.yml`

Triggered by a pushed tag matching `v[0-9]+.[0-9]+.[0-9]+`. Jobs, in order:

1. **ci**: runs `ci.yml` (lint, ty, tests including Spark) on the tagged commit. Nothing else runs unless it
   passes.
2. **build**: checks the tag is reachable from `origin/main`; extracts the changelog section (fails if missing);
   builds the wheel with the version derived from the tag; builds `fabric_utils_tests.zip`; installs the wheel in a
   clean venv and asserts `fabric_utils.__version__` equals the tag; writes `SHA256SUMS.txt`.
3. **release**: creates the GitHub Release with the wheel, the tests ZIP, the checksums and the notes.
4. **deploy**: calls `deploy.yml`, only when the repository variable `DEPLOY_ON_RELEASE` is `true`.

`deploy.yml` is called as a reusable workflow because a release created with `GITHUB_TOKEN` does not fire
`release: published`.

### `deploy.yml`

Reusable (`workflow_call`) and manual (`workflow_dispatch`). Inputs: `tag` (required, `vX.Y.Z`) and `environments`
(default `dev,test,prod`, deployed in order, one at a time, stopping at the first failure). To redeploy an existing
release: Actions, Deploy, *Run workflow*, enter the tag.

For each GitHub Environment it:

1. Downloads the wheel, tests ZIP and `SHA256SUMS.txt` from the GitHub Release and verifies the checksums.
2. Signs in to Azure with OIDC (`azure/login`), used for the OneLake upload.
3. Uploads `fabric_utils_tests.zip` to the OneLake folder in `FABRIC_TESTS_LAKEHOUSE_PATH`.
4. Runs `scripts/deploy_environment.py deploy`: waits for any running publish to finish, uploads the wheel to the
   Environment's staging libraries, deletes older staged `fabric_utils-*.whl` files, publishes, polls the operation
   (timeout 30 minutes) and checks that the published libraries list contains the new wheel. Fabric API tokens are
   minted from fresh GitHub OIDC tokens and renewed before they expire.
5. If `FABRIC_TEST_NOTEBOOK_ID` is set, runs that notebook with parameters `environment` and `expected_version`. The
   job fails if the notebook fails or reports another installed version.
6. Writes a summary to the job page.

## GitHub Environment configuration

Create `dev`, `test` and `prod` under *Settings, Environments*. Add required reviewers to `prod` (and `test` if you
want a gate). Set per environment:

| Kind | Name | Meaning |
| --- | --- | --- |
| Variable | `FABRIC_WORKSPACE_ID` | Workspace that holds the Environment item. |
| Variable | `FABRIC_ENVIRONMENT_ID` | The Environment item that receives the wheel. |
| Variable | `FABRIC_TESTS_LAKEHOUSE_PATH` | OneLake folder for the tests ZIP, such as `https://onelake.dfs.fabric.microsoft.com/<workspaceId>/<lakehouseId>/Files/python`. |
| Variable | `FABRIC_TEST_NOTEBOOK_ID` | Optional. Notebook to run after publishing (`reference-notebooks/test-runner.ipynb`). |
| Secret | `AZURE_CLIENT_ID` | Client id of the app registration. |
| Secret | `AZURE_TENANT_ID` | Entra tenant id. |
| Secret | `AZURE_SUBSCRIPTION_ID` | Subscription id used by `azure/login`. |

Repository-level variable: `DEPLOY_ON_RELEASE` (`true` to deploy after each release).

No client secret is stored. The test notebook needs a default lakehouse and must be attached to the Environment it
tests.

### The federated credential

Create it once per GitHub Environment. The subject is `repo:<owner>/<repo>:environment:<name>`, the audience is
`api://AzureADTokenExchange` and the issuer is GitHub's token service. Save this as `credential-dev.json`:

```json
{
  "name": "fabric-utils-dev",
  "issuer": "https://token.actions.githubusercontent.com",
  "subject": "repo:<owner>/<repo>:environment:dev",
  "description": "fabric-utils deploy to dev",
  "audiences": ["api://AzureADTokenExchange"]
}
```

Then run:

```sh
az ad app federated-credential create --id <app-object-id-or-client-id> --parameters credential-dev.json
```

Repeat with `test` and `prod`. The `az` option names follow Microsoft's federated credential how-to
(<https://learn.microsoft.com/entra/workload-id/workload-identity-federation-create-trust>); confirm them with
`az ad app federated-credential create --help`.

### Workspace role

Give the app registration's service principal the **Contributor** role on each Fabric workspace
(from the comments in `deploy.yml`).

## What a good deploy log looks like

`deploy_environment.py` writes lines prefixed `[deploy_environment]` to stderr. A healthy run shows, in order, the
messages below. This is **illustrative**, built from the messages in the script; values will differ.

```text
[deploy_environment] acquired a Fabric token via GitHub OIDC (valid 3599s)
[deploy_environment] uploading fabric_utils-0.2.0-py3-none-any.whl (123456 bytes)
[deploy_environment] deleting staged library fabric_utils-0.1.0-py3-none-any.whl
[deploy_environment] publishing environment
[deploy_environment] environment publish: Running
[deploy_environment] environment publish: Succeeded
[deploy_environment] publish succeeded
```

(The exact label before the colon on polling lines is chosen in the script and may read differently.) The command
then prints a JSON result with `uploaded`, `deleted`, `published` and `verified`. The job summary lists the wheel,
Environment id and tests ZIP path.

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `release.yml` does not start | Tag does not match `vX.Y.Z`, or only the commit was pushed | Push the tag: `git push --atomic origin main vX.Y.Z`. |
| "Tag ... is not reachable from origin/main" | Tag points at a commit not on `main` | Tag the merge commit on `main`. |
| Release fails at "Extract CHANGELOG section" | No `## [X.Y.Z]` section or it is empty | Use `release.ps1`, or write the section and retag. |
| Release is created but nothing deploys | `DEPLOY_ON_RELEASE` is not `true` | Set the repository variable, or run Deploy by hand with the tag. |
| Azure login fails with an audience or subject error | Federated credential subject does not match `repo:<owner>/<repo>:environment:<name>`, or missing for this environment | Create the credential for that exact environment name. |
| Fabric API returns 401 or 403 | Service principal lacks the Contributor role on the workspace | Add the role on that workspace. |
| "another publish is in progress" | A previous publish never finished within the timeout | Wait, or cancel it in the Environment's publish banner, then rerun Deploy. |
| "did not finish within 30 minutes" | Publish is slow; the script requested `cancelPublish` | Rerun Deploy; check the Environment in the portal. |
| "published Environment does not contain uploaded wheel" | Publish ended without the wheel in the published list | Open the Environment, check Custom libraries, rerun Deploy. |
| "installed fabric_utils X != expected Y" | Test notebook is not attached to the Environment, or session used a stale snapshot | Attach the notebook to the Environment and rerun. |
| SHA256 check fails on download | Release assets were replaced after the build | Rebuild from a new tag. |
| Publish fails resolving a dependency from PyPI | The workspace has outbound access protection, so the Environment cannot reach PyPI | Install offline: see below. |

### Installing without PyPI access

The Runtime 2.0 image already ships every core dependency at a version above the library's floor (checked on
2026-11-14; see "Dependency policy" in `specs/architecture.md`), so a publish normally needs nothing from PyPI. If
it still tries to resolve a package, for example after a floor was raised, download the wheels on a machine with
internet access and upload them as custom libraries next to `fabric_utils`:

```sh
uvx pip download --only-binary=:all: --python-version 3.13 --platform manylinux2014_x86_64   --dest wheels fabric_utils-X.Y.Z-py3-none-any.whl
```

Upload only the wheels the publish log names as missing; uploading the whole folder replaces packages that the
image provides.

## Local helper scripts

These are optional and CI does not use them. The `.ps1` scripts run on Windows (`manual_deploy.ps1`
and `manual_deploy_direct.ps1` need PowerShell 7); `deploy_workspace.py` runs anywhere.

### `scripts/setup.ps1`: set up a development machine

Safe to re-run: every step checks first and changes only what is missing or stale. Steps:

1. **Repository**: git checkout, runner script line endings, long paths, OneDrive.
2. **Shell**: execution policy and environment variables that silently change behaviour.
3. **Python**: finds uv or installs it with winget. When uv is older than `required-version` in `pyproject.toml`, it
   runs `uv self update`, then `winget upgrade` if that was not enough. Then runs `uv sync --locked --group deploy`:
   uv installs Python 3.13, creates `.venv` and installs the versions in `uv.lock`. Verifies the Runtime 2.0 pins.
   The `deploy` dependency group is the Fabric CLI (`ms-fabric-cli`), which `deploy_workspace.py` drives.
4. **Tooling**: VS Code extensions the workspace depends on, the ODBC driver, the Fabric CLI (installed, signed in or
   not), optional CLIs.
5. **Gates**: nox lint, typecheck and tests, plus a wheel build.
6. **Spark (WSL)**: installs uv in the distro, or updates it when it is older than the same minimum (`uv self update`,
   then the standalone installer). The Windows and WSL copies of uv are separate. Then syncs `~/fu-venv` from
   `uv.lock`, provisions `~/jdk21` and runs a live Spark and Delta smoke test.

There is no dev container. Spark-marked tests run in a WSL distro through `scripts/spark-test.sh`, because PySpark
does not run natively on Windows without winutils.

To leave `.venv` activated in your shell, dot-source it: `. .\scripts\setup.ps1`. A plain run cannot activate your
shell and prints the activation command. The exit code is 0 unless a check failed; warnings do not fail.

| Parameter | Effect |
| --- | --- |
| `-CheckOnly` | Report state, install or update nothing. An outdated uv, `.venv` or `~/fu-venv` fails, with the command that updates it. Gates and the smoke test still run. |
| `-Recreate` | Delete and rebuild `.venv` and `~/fu-venv`; replace `~/jdk21` if it is not JDK 21. |
| `-SkipWsl` | Skip the WSL section (Spark tests then cannot run locally). |
| `-SkipTests` | Skip the gates and the Spark smoke test. |
| `-WslDistro` | WSL distribution to use. Default `Ubuntu`. |

If execution policy blocks the script: `powershell -ExecutionPolicy Bypass -File scripts\setup.ps1`.

### `scripts/build.ps1`: build a verified wheel

Builds a wheel you can upload to an Environment by hand. Safe to re-run from any directory. It checks prerequisites
and installs or repairs what is missing, so a fresh Windows machine with only PowerShell gets a working wheel.

1. **Preflight**: repo layout, git, environment variables that silently change a build.
2. **uv and Python 3.13**: finds uv or installs it with winget; uv then finds Python 3.13 or installs it.
3. **Build tools**: a private venv with the build-system requirements in `%LOCALAPPDATA%\fabric-utils`; it never
   touches `.venv`.
4. **Gates**: ruff, ty and the non-Spark unit tests in `.venv`, the same nox sessions CI runs. `uv sync --locked`
   brings `.venv` in line with `uv.lock` first.
5. **Version**: `vX.Y.Z` when `HEAD` is exactly on a release tag with a clean tree, otherwise a unique
   `X.Y.Z.devYYYYMMDDHHMMSS` so each manual upload is distinguishable.
6. **Build**: removes stale setuptools output, then builds into a staging folder.
7. **Verify**: checks wheel contents and RECORD hashes, installs it with its runtime dependencies into a throw-away
   venv, imports the Spark-free modules and byte-compiles every module.
8. **Publish**: copies the wheel, `fabric_utils_tests.zip` and `SHA256SUMS.txt` to the output folder (`dist\`).

Nothing reaches the output folder unless every step passed. Spark-marked tests are not run. Run the script; do not
dot-source it. Exit code 0 means the wheel was built and verified.

| Parameter | Effect |
| --- | --- |
| `-Version` | Force the version (public PEP 440, no `+local` part), e.g. `0.2.0rc1`. |
| `-OutDir` | Output folder. Default `dist` in the repo. Only earlier fabric_utils wheels, the tests ZIP and checksums are replaced. |
| `-SkipTests` | Skip lint, type check and unit tests. Avoids creating `.venv`, which downloads PySpark. |
| `-SkipVerify` | Skip the throw-away venv install (use offline). Content checks still run. |
| `-NoInstall` | Never install uv or Python and leave `.venv` as it is; fail with a fix instead. |
| `-Clean` | Delete and rebuild the private build-tools venv first. |

Then upload the wheel in the portal (open the Environment, add it under **Custom libraries**, and publish), or let
`deploy_workspace.py` do it.

### `scripts/deploy_workspace.py`: deploy a local build by hand

Sets up a Fabric workspace from your machine with the [Fabric CLI](https://microsoft.github.io/fabric-cli/) (`fab`)
and puts the current local build into it. Use it to try a build in Fabric before a release, or to create the
workspace that `deploy.yml` later deploys to. CI does not use it. It runs on any OS; `setup.ps1` installs the CLI
into `.venv` on Windows, and `uv run --group deploy` does the same anywhere. The CLI is in the `deploy` dependency
group, so a plain `uv sync` removes it again; keep `--group deploy` on these commands.

```sh
powershell -ExecutionPolicy Bypass -File scripts/build.ps1          # or: uv run nox -s build
uv run --group deploy fab auth login                                 # once; the script starts it when needed
uv run --group deploy python scripts/deploy_workspace.py --workspace fabric-utils-dev --capacity <capacity-name>
```

Every step checks first, so the same command refreshes an existing workspace after the next build:

1. **Sign-in**: reads `fab auth status`. From a terminal it starts `fab auth login` when you are not signed in.
2. **Workspace**: creates `<workspace>` on `--capacity` when it does not exist. Without `--capacity` it uses the
   CLI setting `default_capacity` (`fab config set default_capacity <name>`) and stops, listing the capacities you
   can see, when there is none. An existing workspace keeps its capacity.
3. **Lakehouse**: creates a schema-enabled lakehouse (`--lakehouse`, default `fabric_utils`). It becomes the
   default lakehouse of every notebook.
4. **Tests ZIP and wheel**: uploads `dist/fabric_utils_tests.zip` to `Files/python/` of that lakehouse, where
   `test-setup.ipynb` reads it, and the wheel beside it. The copy of the wheel is for Python notebooks, which
   cannot use an Environment: `walkthrough-python.ipynb` installs the newest wheel in that folder with `%pip`.
5. **Environment**: imports an Environment (`--environment`, default `fabric_utils`) whose definition holds the
   newest `dist/fabric_utils-*.whl` as its only custom library. `fab import` publishes it and waits. The script
   then polls until the published library list contains the wheel and checks that the published runtime is 2.0.
   An existing Environment staged on another runtime is set to 2.0 before the import.
6. **Notebooks**: imports every `reference-notebooks/*.ipynb` under its file name, with the lakehouse as default
   lakehouse and the Environment attached. Existing notebooks are overwritten. A notebook whose metadata names the
   Python kernel (`kernel_info.name` is `jupyter`, as in `walkthrough-python.ipynb`) keeps that kernel and gets the
   lakehouse only.
7. **Tests**: with `--run-tests`, runs `test-runner` through `fab job run` with `expected_version` set to the
   wheel's version, and fails when the job does.

It ends by printing a JSON summary to stdout. Its `githubEnvironmentVariables` object holds the four values of
the [GitHub Environment configuration](#github-environment-configuration) for this workspace. Progress goes to
stderr, prefixed `[deploy_workspace]`.

| Option | Effect |
| --- | --- |
| `--workspace` | Workspace display name. Required. |
| `--capacity` | Capacity name for a new workspace. |
| `--lakehouse`, `--environment` | Item names. Default `fabric_utils` for both. Lakehouse names take letters, digits and underscores only. |
| `--wheel`, `--tests-zip` | Files to deploy instead of the ones in `dist/`. |
| `--notebooks` | Folder of `.ipynb` files to import. Default `reference-notebooks/`. |
| `--skip-tests-zip`, `--skip-notebooks` | Leave that step out. |
| `--run-tests` | Run the `test-runner` notebook at the end. `--label` sets the environment label in its report. |
| `--publish-timeout-minutes`, `--test-timeout-minutes` | Limits for the publish check (45) and the test job (60). |
| `--dry-run` | Log the commands that would change Fabric and run none of them. It still reads, so sign in first. |
| `--no-login` | Fail instead of starting `fab auth login`. |
| `--fab` | Path of the `fab` executable. Default: beside the running Python, then `PATH`. |

Things to know:

- **The script owns the Environment.** Each run replaces its definition, so libraries added in the portal are
  removed and older `fabric_utils` wheels disappear with them.
- **Old wheels stay in the lakehouse.** Each deploy adds its wheel to `Files/python/` and removes none.
  `walkthrough-python.ipynb` takes the newest file; delete the others when the folder grows.
- **It builds nothing.** It deploys what is in `dist/`. A wheel built by `uv build` carries a `+local`
  version part; `build.ps1` builds a public `X.Y.Z.devYYYYMMDDHHMMSS` version instead, which is the one to upload.
- **What it does not create**: the Variable Library and Key Vault that the Direct interface and Key Vault
  walkthroughs need (`manual_deploy.ps1` and `manual_deploy_direct.ps1` do create the Variable Library), the CSV
  files for `walkthrough-patterns.ipynb`, and workspace role assignments. The service principal of `deploy.yml` still needs the Contributor role (see [Workspace role](#workspace-role)).
- **Not yet run against Fabric.** The command lines are tested against a fake CLI, and the CLI's behaviour was read
  from the source of `ms-fabric-cli` 1.9.0. See the Delivery rows in [verification.md](verification.md).

`python -m nox -s deploy_workspace -- --workspace <name>` runs the same script.

### `scripts/manual_deploy.ps1`: the same deploy from PowerShell

A PowerShell 7 (`pwsh`) version of `deploy_workspace.py` without the test run, for people who would rather not
call Python. It drives the same `fab` commands, with other default names: workspace `fabric-utils`, Environment
`default`, lakehouse `storage`.

```powershell
.\scripts\manual_deploy.ps1 -Capacity <capacity-name>                     # first run: creates the workspace
.\scripts\manual_deploy.ps1 -Build -TenantId contoso.onmicrosoft.com      # rebuild, sign in to that tenant, redeploy
```

It signs in with `fab auth login` (pass `-TenantId` to choose the tenant, `-ForceLogin` to sign in again). Next it
creates the workspace, its workspace identity and the Environment, then stages the Environment's Spark compute:

- Runtime 2.0.
- The native execution engine, through the Spark property `spark.native.enabled=true`. The Environment API has no
  field for the **Acceleration** checkbox, and Microsoft Learn names this property as the other way to enable the
  engine for an Environment. The checkbox in the portal may therefore stay clear. `-NoNativeEngine` leaves the
  setting alone.
- Dynamic executor allocation limited to 1 to 3 executors (`-MinExecutors`, `-MaxExecutors`). Fabric rejects a
  maximum at or above the pool's node limit, which is low on small capacities.

It imports the wheel as the Environment's only custom library and publishes. Afterwards it compares the published
Spark compute with these settings. If the import dropped them, it stages them again and publishes a second time.
Then it creates the schema-enabled lakehouse, uploads the tests ZIP and the wheel to `Files/python/`, creates an
empty Variable Library named `variables` when there is none, and imports the notebooks attached to the lakehouse and
the Environment. The Python notebook `walkthrough-python.ipynb` gets the lakehouse only and installs the wheel from
`Files/python/`, because a Python notebook cannot use an Environment.
It never changes an existing Variable Library; `manual_deploy_direct.ps1` fills it.
`Get-Help .\scripts\manual_deploy.ps1 -Full` lists every parameter.

The [workspace identity](https://learn.microsoft.com/fabric/security/workspace-identity) is a service principal that
Fabric manages and names after the workspace. The script creates it when the workspace has none and gives it no
workspace role and no access to data; grant those yourself where you need them. Creating it needs the Admin role in the
workspace. Without that role the script prints a warning and continues, because nothing else in the deploy uses the
identity. `-NoWorkspaceIdentity` skips it.

The wheel lands in the Environment's **Full mode** custom libraries, as it does with `deploy_workspace.py`. Every
deploy therefore waits minutes for the publish, and each new notebook session spends 1 to 3 minutes installing the
snapshot. The script cannot choose Quick mode: the public Environment API and `fab` 1.9 have no publish-mode
setting.

#### Quick mode by hand

While you iterate on builds, uploading the wheel by hand in Quick mode may be worth it, until the API or `fab`
lets the scripts choose the mode. A Quick-mode publish takes about 5 seconds, and the wheel installs when the
notebook session starts.

1. Run `manual_deploy.ps1` once. It creates the workspace, the lakehouse and the notebooks, and puts a Full-mode
   copy of the wheel in the Environment as the baseline.
2. For each new build, open the Environment in the portal and go to **Libraries** > **Custom libraries**. Upload the
   new wheel in **Quick** mode, then publish.
3. Start a new notebook session. Quick-mode packages install on top of the Full-mode snapshot when the first Python
   cell runs. A `fabric_utils` wheel in Quick mode replaces the Full-mode one, for that session only.

Limits, from
[Microsoft Learn](https://learn.microsoft.com/fabric/data-engineering/environment-manage-library#select-publish-mode-for-libraries):

- Quick mode works only in notebooks, not in Spark job definitions. Keep Full mode, which the script sets up, for
  scheduled or shared runs.
- The installation log is in Monitoring, not in the notebook.
- A library cannot be moved from one mode to the other. Remove it from one mode and upload it to the other.

Not verified: whether the script's next run, which replaces the Environment definition, also removes a wheel
uploaded in Quick mode. After a run, check the Quick-mode list and remove stale `fabric_utils` wheels by hand.

### `scripts/manual_deploy_direct.ps1`: deploy the DIRECT database

Deploys the latest release of [DIRECT](https://github.com/data-engine-thinking/DIRECT), the orchestration database
that `direct_interface` uses, to a SQL database in an existing workspace. Run `manual_deploy.ps1` first when the
workspace does not exist. It needs PowerShell 7, the Fabric CLI and SqlPackage
(`dotnet tool install --global Microsoft.SqlPackage`).

```powershell
.\scripts\manual_deploy_direct.ps1                                       # workspace fabric-utils, database direct
.\scripts\manual_deploy_direct.ps1 -Workspace <name> -Release v2.2.3     # another workspace, a fixed release
```

It downloads `Direct_Framework.dacpac` and `master.dacpac` from the GitHub release and checks their SHA-256 digests.
It creates the SQL database (`-Database`, default `direct`) when it is missing, then publishes the dacpac. A second
run upgrades the database in place: SqlPackage stops on possible data loss and does not drop objects that are not in
the dacpac.

- **Two sign-ins.** `fab` does not hand out its token, so SqlPackage signs in to the database itself, in a browser.
  `-Authentication Default` uses the Azure credential chain instead, for example an `az login` session.
- **Collation.** A new database gets the dacpac's case-sensitive collation. The Fabric default is case-insensitive
  and cannot be changed later, so the script warns when an existing database differs.
- **Version.** The procedure wrappers target the DIRECT version named in the
  [Direct interface readme](../src/fabric_utils/direct_interface/readme.md#direct-compatibility). Pass `-Release` to
  deploy exactly that one.
- **Variable Library.** The script stores the connection settings in the default value set of the Variable Library
  `variables`, which it creates when missing. Every run sets `direct_control_server` and `direct_control_database`. The
  other settings that auth mode `default` reads (auth mode, authority host, timeouts, retry attempts, interactive
  flag) are added only when missing, so your changes, your own variables and your own value sets are kept. The
  service principal settings are left out, because Fabric does not save a variable without a value.
- **Running the walkthrough.** `variables` is the library name that `direct_interface` looks for, so
  `walkthrough-direct-interface.ipynb` and your own notebooks need no further configuration when the account that
  deployed the database runs them. Give any other account access to the database first.
