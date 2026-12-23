#Requires -Version 5.1
<#
.SYNOPSIS
    Sets up and validates everything needed to work on fabric-utils from Windows.

.DESCRIPTION
    Safe to re-run: every step checks first and only changes what is missing or stale.

      1. Repository   git checkout, runner script line endings, long paths, OneDrive
      2. Shell        execution policy, environment variables that silently change behaviour
      3. Python       finds or installs uv, updates it when it is older than required-version in
                      pyproject.toml, runs "uv sync --locked --group deploy" (uv installs Python
                      3.13 and creates .venv from uv.lock), verifies the Runtime 2.0 pins
      4. Tooling      VS Code extensions the workspace depends on, ODBC driver, the Fabric CLI, optional CLIs
      5. Gates        nox lint, typecheck and tests, plus a wheel build
      6. Spark (WSL)  installs or updates the distro's own uv, provisions ~/fu-venv and ~/jdk21, then
                      runs a live Spark + Delta smoke test

    The repo has no dev container: Spark-marked tests run in a WSL distro through scripts/spark-test.sh,
    because PySpark does not run natively on Windows without winutils.

    To leave .venv activated in your current shell, dot-source the script:

        . .\scripts\setup.ps1

    A plain .\scripts\setup.ps1 runs in a child scope that cannot activate your shell, so it prints
    the activation command instead. Exit code is 0 unless a check failed; warnings do not fail.

.PARAMETER CheckOnly
    Report the current state and install or update nothing. An outdated uv, .venv or ~/fu-venv is a
    failure, with the command that updates it. Gates and the smoke test still run.

.PARAMETER Recreate
    Delete and rebuild .venv and ~/fu-venv, and replace ~/jdk21 if it is not JDK 21.

.PARAMETER SkipWsl
    Skip the WSL section. Spark-marked tests cannot run locally without it.

.PARAMETER SkipTests
    Skip the gates and the Spark smoke test; set up and check the environment only.

.PARAMETER WslDistro
    WSL distribution holding the Spark test environment. Default: Ubuntu.

.EXAMPLE
    . .\scripts\setup.ps1

    Full setup, leaving .venv activated in this shell.

.EXAMPLE
    .\scripts\setup.ps1 -CheckOnly

    Diagnose an existing setup without changing it.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\setup.ps1

    First run on a machine whose execution policy blocks unsigned scripts.
#>
[CmdletBinding()]
param(
    [switch]$CheckOnly,
    [switch]$Recreate,
    [switch]$SkipWsl,
    [switch]$SkipTests,
    [string]$WslDistro = 'Ubuntu'
)

$fuDotSourced = $MyInvocation.InvocationName -eq '.'
$fuRoot = Split-Path -Parent $PSScriptRoot

# Everything runs inside this block so that a dot-sourced run does not leak StrictMode, the error
# preference, helper functions or a changed working directory into the caller's session.
$fuExitCode = & {
    Set-StrictMode -Version 3.0
    $ErrorActionPreference = 'Stop'

    # -- Settings --------------------------------------------------------------
    $repoRoot = $fuRoot
    $venvDir = Join-Path $repoRoot '.venv'
    $venvPython = Join-Path $venvDir 'Scripts\python.exe'
    $minPythonMinor = 13  # requires-python in pyproject.toml
    $maxPythonMinor = 13  # Fabric Runtime 2.0; nothing newer is tested
    $sparkSmokeTest = 'tests/unit/test_lakehouse_maintenance_spark.py::test_optimize_then_table_health'
    $vsCodeExtensions = @(
        'charliermarsh.ruff', # [python] default formatter in .vscode/settings.json
        'DavidAnson.vscode-markdownlint', # [markdown] default formatter
        'ms-python.debugpy', # .vscode/launch.json
        'ms-python.python', # interpreter, test explorer
        'astral-sh.ty' # language server and type checker (python.languageServer is None in settings.json)
    )
    # Each of these changes how the toolchain behaves without any visible error at the point of use.
    $suspectVariables = [ordered]@{
        FABRIC_UTILS_REQUIRE_SPARK     = 'turns the Spark tests that Windows must skip into strict xfails'
        HADOOP_HOME                    = 'makes tests/conftest.py attempt native Spark on Windows instead of skipping'
        PYSPARK_DRIVER_PYTHON          = 'pins the Spark driver to another interpreter'
        PYSPARK_PYTHON                 = 'pins Spark workers to another interpreter'
        PYTHONHOME                     = 'breaks virtual environments'
        PYTHONPATH                     = 'can shadow the installed packages'
        SETUPTOOLS_SCM_PRETEND_VERSION = 'overrides the version derived from git tags'
        SPARK_HOME                     = 'makes PySpark use that install instead of the pinned wheel'
        UV_PROJECT_ENVIRONMENT         = 'makes uv sync and uv run use an environment other than .venv'
        UV_PYTHON                      = 'overrides the Python version in .python-version'
    }

    # Shared by the Windows and WSL environments. Prints LEVEL|message|fix lines; argv[1] is the repo root,
    # argv[2] the WSL distro (passed only inside WSL).
    $verifyPython = @'
import importlib
import importlib.metadata as metadata
import pathlib
import re
import sys
import tomllib

root = pathlib.Path(sys.argv[1]).resolve()
wsl_distro = sys.argv[2] if len(sys.argv) > 2 else ''
project = tomllib.loads((root / 'pyproject.toml').read_text(encoding='utf-8'))['project']


def report(level, message, fix=''):
    print(f'{level}|{message}|{fix}')


for requirement in project['optional-dependencies']['spark']:
    pin = re.fullmatch(r'([\w.-]+)==(\S+)', requirement)
    if pin is None:
        continue
    name, wanted = pin.groups()
    try:
        found = metadata.version(name)
    except metadata.PackageNotFoundError:
        found = 'not installed'
    if found == wanted:
        report('OK', f'{name} {found} matches the pyproject.toml pin')
    else:
        report('FAIL', f'{name} is {found}, pyproject.toml pins {wanted}', 'Run setup without -CheckOnly')

modules = (
    'azure.identity',
    'azure.keyvault.secrets',
    'dateutil',
    'delta',
    'pandas',
    'pyodbc',
    'pyspark',
    'requests',
    'sqlalchemy',
)
broken = []
imported = 0
for module in modules:
    try:
        importlib.import_module(module)
        imported += 1
    except Exception as exc:
        if 'libodbc' in str(exc):
            # Supported on a bare Linux image: the tests stub pyodbc, only real SQL connections need it.
            install = 'sudo apt-get install -y unixodbc'
            if wsl_distro:
                report(
                    'WARN',
                    'pyodbc cannot load libodbc in WSL; only SQL connections made from WSL need it',
                    f'Optional: wsl -d {wsl_distro} -- {install}',
                )
            else:
                report('WARN', 'pyodbc cannot load the system libodbc; real SQL connections fail here', install)
        else:
            broken.append(f'{module} ({type(exc).__name__}: {exc})'.replace('|', '/'))
if broken:
    report('FAIL', 'cannot import: ' + ', '.join(broken), 'Run setup with -Recreate')
else:
    report('OK', f'{imported} of {len(modules)} runtime dependencies import')

try:
    import fabric_utils
except Exception as exc:
    report('FAIL', f'fabric_utils does not import ({type(exc).__name__})', 'Run setup with -Recreate')
else:
    location = pathlib.Path(fabric_utils.__file__).resolve()
    version = metadata.version('fabric-utils')
    if location.is_relative_to(root / 'src'):
        report('OK', f'fabric_utils {version} is an editable install of this checkout')
    else:
        report('FAIL', f'fabric_utils resolves to {location}, not this checkout', 'Run setup with -Recreate')
'@

    # Runs inside WSL. PowerShell prepends REPO, DISTRO, UV_MIN, CHECK_ONLY, RECREATE, SMOKE and SMOKE_TEST.
    $wslProvision = @'
set -u
export PATH="$HOME/.local/bin:$PATH"
export PYTHONDONTWRITEBYTECODE=1
VENV="$HOME/fu-venv"   # both paths are fixed by scripts/spark-test.sh
JDK="$HOME/jdk21"
RUNNER="$REPO/scripts/spark-test.sh"

report() { printf '%s|%s|%s\n' "$1" "$2" "${3:-}"; }
jdk_major() { "$JDK/bin/java" -version 2>&1 | sed -n '1s/.*version "\([0-9]*\).*/\1/p'; }
venv_minor() { "$VENV/bin/python" -c 'import sys; print("%d.%d" % sys.version_info[:2])' 2>/dev/null; }

uv_version() { uv --version 2>/dev/null | sed -n 's/^uv \([0-9][0-9.]*\).*/\1/p'; }
# UV_MIN is empty when pyproject.toml declares no minimum; any uv that runs is then good enough.
uv_current() {
  local found
  found="$(uv_version)"
  [ -n "$found" ] && [ "$(printf '%s\n' "${UV_MIN:-0}" "$found" | sort -V | head -n 1)" = "${UV_MIN:-0}" ]
}

install_uv() {
  curl -LsSf https://astral.sh/uv/install.sh | UV_NO_MODIFY_PATH=1 sh >/dev/null
  hash -r
  command -v uv >/dev/null
}

update_uv() {
  local out
  report STEP "updating uv $(uv_version) in WSL (uv self update)"
  out="$(uv self update 2>&1)" || printf '%s\n' "$out" | tail -5
  uv_current && return 0
  # self update only works for the standalone build; that installer writes to ~/.local/bin, first on PATH here.
  report STEP 'uv self update was not enough; running the standalone installer'
  install_uv
  uv_current
}

install_jdk() {
  local arch tmp url wanted
  case "$(uname -m)" in
    x86_64) arch=x64 ;;
    aarch64) arch=aarch64 ;;
    *) report FAIL "no Microsoft JDK build for $(uname -m)" 'Install JDK 21 into ~/jdk21 by hand'; return 1 ;;
  esac
  url="https://aka.ms/download-jdk/microsoft-jdk-21-linux-$arch.tar.gz"
  tmp="$(mktemp -d)"
  report STEP 'downloading Microsoft OpenJDK 21 (about 200 MB)'
  if curl -fLsS --retry 3 -o "$tmp/jdk.tar.gz" "$url" \
    && wanted="$(curl -fLsS --retry 3 "$url.sha256sum.txt" | cut -d' ' -f1)" \
    && [ -n "$wanted" ] \
    && echo "$wanted  $tmp/jdk.tar.gz" | sha256sum -c --quiet - \
    && mkdir -p "$tmp/jdk" \
    && tar -xzf "$tmp/jdk.tar.gz" -C "$tmp/jdk" --strip-components=1 \
    && rm -rf "$JDK" \
    && mv "$tmp/jdk" "$JDK"; then
    rm -rf "$tmp"
    return 0
  fi
  rm -rf "$tmp"
  report FAIL 'JDK download or checksum verification failed' "Check network access to $url"
  return 1
}

# -- Prerequisites --
[ "$(id -u)" != 0 ] || report WARN "${WSL_DISTRO_NAME:-WSL} runs as root" 'Create a normal default user; ~/fu-venv is per user'
missing=''
for tool in curl flock sed sha256sum tar; do
  command -v "$tool" >/dev/null || missing="$missing $tool"
done
if [ -n "$missing" ]; then
  report FAIL "missing in WSL:$missing" 'sudo apt-get update && sudo apt-get install -y coreutils curl sed tar util-linux'
  exit 0
fi
if [ ! -f "$REPO/pyproject.toml" ]; then
  report FAIL "repo not visible from WSL at $REPO" 'Check that the drive is mounted under /mnt in WSL'
  exit 0
fi

avail_kb="$(df -Pk "$HOME" | awk 'NR==2 {print $4}')"
[ "${avail_kb:-0}" -ge 3145728 ] || report WARN 'less than 3 GB free in the WSL home' 'Free disk space before installing PySpark and the JDK'
mem_kb="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
[ "${mem_kb:-0}" -ge 4194304 ] || report WARN 'WSL has less than 4 GB RAM' 'Raise memory in %UserProfile%\.wslconfig; Spark tests may fail'

# -- Runner script --
runner_ok=1
if grep -q "$(printf '\r')" "$RUNNER"; then
  report FAIL 'scripts/spark-test.sh has CRLF line endings' 'Convert it to LF; bash cannot run it otherwise'
  runner_ok=0
else
  report OK 'scripts/spark-test.sh has LF line endings'
fi

# -- JDK --
jdk_ok=1
if [ "$(jdk_major)" != 21 ]; then
  if [ "$CHECK_ONLY" = 1 ]; then
    report FAIL '~/jdk21 is missing or is not JDK 21' 'Run setup without -CheckOnly'
    jdk_ok=0
  elif [ -e "$JDK" ] && [ "$RECREATE" != 1 ]; then
    report FAIL '~/jdk21 exists but is not a working JDK 21' 'Run setup with -Recreate to replace it'
    jdk_ok=0
  else
    install_jdk || jdk_ok=0
  fi
fi
if [ "$jdk_ok" = 1 ]; then
  if [ "$(jdk_major)" = 21 ]; then
    report OK "JDK $("$JDK/bin/java" -version 2>&1 | sed -n '1s/.*version "\([^"]*\)".*/\1/p') in ~/jdk21"
  else
    report FAIL 'the installed JDK does not run' 'Run setup with -Recreate'
    jdk_ok=0
  fi
fi

# -- uv: before the venv, so that -Recreate never deletes a venv that cannot be rebuilt --
uv_ok=1
if ! command -v uv >/dev/null; then
  if [ "$CHECK_ONLY" = 1 ]; then
    report WARN 'uv is not installed in WSL; skipped the uv.lock and dependency conflict checks' 'Run setup without -CheckOnly'
    uv_ok=0
  else
    report STEP 'installing uv'
    if ! install_uv; then
      report FAIL 'could not install uv' 'Install it by hand: https://docs.astral.sh/uv/'
      exit 0
    fi
  fi
fi
if [ "$uv_ok" = 1 ] && ! uv_current; then
  if [ "$CHECK_ONLY" = 1 ] || ! update_uv; then
    report FAIL "uv $(uv_version) in WSL is older than $UV_MIN, the minimum in pyproject.toml ($(command -v uv))" \
      "wsl -d $DISTRO -- $(command -v uv) self update (or update it with the package manager that installed it)"
    uv_ok=0
    [ "$CHECK_ONLY" = 1 ] || exit 0
  fi
fi
[ "$uv_ok" != 1 ] || report OK "uv $(uv_version) in WSL${UV_MIN:+ (minimum $UV_MIN)}"

# -- Python 3.13 virtual environment, synced from uv.lock --
if [ "$RECREATE" = 1 ] && [ "$CHECK_ONLY" != 1 ]; then
  report STEP 'removing ~/fu-venv'
  rm -rf "$VENV"
fi
if [ "$CHECK_ONLY" = 1 ]; then
  if [ "$(venv_minor)" != 3.13 ]; then
    report FAIL '~/fu-venv is missing or is not Python 3.13' 'Run setup without -CheckOnly'
    exit 0
  fi
  if [ "$uv_ok" = 1 ]; then
    if sync_out="$(UV_PROJECT_ENVIRONMENT="$VENV" uv sync --check --locked --project "$REPO" 2>&1)"; then
      report OK '~/fu-venv matches uv.lock'
    else
      printf '%s\n' "$sync_out" | tail -15
      report FAIL '~/fu-venv does not match uv.lock' 'Run setup without -CheckOnly'
    fi
  fi
else
  if [ -e "$VENV" ] && [ "$(venv_minor)" != 3.13 ]; then
    report FAIL '~/fu-venv exists but is not a working Python 3.13 venv' 'Run setup with -Recreate'
    exit 0
  fi
  # UV_PROJECT_ENVIRONMENT keeps this Linux environment out of the repo, where .venv is the Windows one.
  report STEP 'uv sync --locked into ~/fu-venv (minutes on the first run)'
  if ! UV_PROJECT_ENVIRONMENT="$VENV" uv sync --quiet --locked --project "$REPO"; then
    report FAIL 'uv sync --locked into ~/fu-venv failed' 'See the uv error above (uv lock when uv.lock is out of date)'
    exit 0
  fi
fi
report OK "$("$VENV/bin/python" --version) in ~/fu-venv"

"$VENV/bin/python" - "$REPO" "$DISTRO" <<'VERIFY_PY'
@@VERIFY_PYTHON@@
VERIFY_PY

if [ "$uv_ok" != 1 ]; then
  : # reported above; an outdated uv refuses to run in this project
elif pip_out="$(uv pip check --python "$VENV/bin/python" 2>&1)"; then
  report OK 'uv pip check found no conflicts in ~/fu-venv'
else
  report FAIL "uv pip check failed in ~/fu-venv: $(printf '%s' "$pip_out" | head -1 | tr '|' '/')" 'Run setup with -Recreate'
fi

# -- Live Spark + Delta smoke test --
[ "$SMOKE" = 1 ] || exit 0
if [ "$runner_ok" != 1 ] || [ "$jdk_ok" != 1 ]; then
  report WARN 'Spark smoke test skipped because of the failures above'
  exit 0
fi
# Two local Spark sessions in this repo share a Derby metastore and hang, so never queue behind one.
if ! flock -n "${FU_SPARK_LOCK:-/tmp/fabric-utils-spark.lock}" true; then
  report WARN 'Spark smoke test skipped: another Spark run holds the lock' 'Re-run when it has finished'
  exit 0
fi
report STEP 'running the Spark + Delta smoke test (the first run also downloads Delta jars)'
smoke_out="$(FABRIC_UTILS_REQUIRE_SPARK=1 bash "$RUNNER" "$SMOKE_TEST" -p no:cacheprovider 2>&1)"
smoke_rc=$?
# Exit code alone is not enough: with no Spark the tests become xfails and pytest still exits 0.
if [ "$smoke_rc" = 0 ] && printf '%s' "$smoke_out" | grep -q 'executed against a live session'; then
  report OK "live Spark + Delta session works ($(printf '%s\n' "$smoke_out" | tail -1))"
else
  printf '%s\n' "$smoke_out" | tail -20
  report FAIL "Spark smoke test failed (pytest exit $smoke_rc)" "Re-run: bash $RUNNER $SMOKE_TEST"
fi
'@

    # -- Reporting -------------------------------------------------------------
    $results = [System.Collections.Generic.List[object]]::new()

    function Write-Section([string]$Title) {
        Write-Host ''
        Write-Host "== $Title" -ForegroundColor Cyan
    }

    function Add-Result([string]$Level, [string]$Message, [string]$Fix = '') {
        $style = @{
            OK   = @('[ ok ]', 'Green')
            INFO = @('[info]', 'Gray')
            WARN = @('[warn]', 'Yellow')
            FAIL = @('[FAIL]', 'Red')
        }[$Level]
        Write-Host "  $($style[0]) $Message" -ForegroundColor $style[1]
        if ($Fix) {
            Write-Host "         fix: $Fix" -ForegroundColor DarkGray
        }
        $results.Add([pscustomobject]@{ Level = $Level; Message = $Message; Fix = $Fix })
    }

    function Write-Step([string]$Message) {
        Write-Host "  ...... $Message" -ForegroundColor DarkCyan
    }

    # -- Native command helpers ------------------------------------------------
    # Native tools write ordinary output to stderr; with 'Stop' in effect Windows PowerShell 5.1
    # would turn the first such line into a terminating error, so both helpers relax it locally.
    function Invoke-Capture([string]$File, [string[]]$Arguments = @()) {
        $previous = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        try {
            $lines = @(& $File @Arguments 2>&1 | ForEach-Object { "$_" })
            [pscustomobject]@{ Code = $LASTEXITCODE; Output = ($lines -join "`n") -replace "`0", '' }
        } catch {
            [pscustomobject]@{ Code = -1; Output = "$_" }
        } finally {
            $ErrorActionPreference = $previous
        }
    }

    # Streams output as it arrives. LEVEL|message|fix lines become results, anything else is echoed.
    function Invoke-Reporting([string]$File, [string[]]$Arguments = @(), [string]$Stdin = '') {
        $previous = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        $handleLine = {
            $line = "$_" -replace "`0", ''
            if ($line -match '^(OK|INFO|WARN|FAIL)\|') {
                $parts = $line -split '\|', 3
                Add-Result $parts[0] $parts[1] $parts[2]
            } elseif ($line -match '^STEP\|') {
                Write-Step ($line -split '\|', 3)[1]
            } elseif ($line.Trim()) {
                Write-Host "         $line" -ForegroundColor DarkGray
            }
        }
        try {
            if ($Stdin) {
                $Stdin | & $File @Arguments 2>&1 | ForEach-Object $handleLine
            } else {
                & $File @Arguments 2>&1 | ForEach-Object $handleLine
            }
            $LASTEXITCODE
        } catch {
            Add-Result 'FAIL' "$File could not run: $_"
            -1
        } finally {
            $ErrorActionPreference = $previous
        }
    }

    function Test-Command([string]$Name) {
        [bool](Get-Command $Name -ErrorAction SilentlyContinue)
    }

    function Write-Tail([string]$Output, [int]$Lines = 25) {
        $Output -split "`n" | Select-Object -Last $Lines | ForEach-Object {
            Write-Host "         $_" -ForegroundColor DarkGray
        }
    }

    # -- 1. Repository ---------------------------------------------------------
    function Test-Repository {
        Write-Section 'Repository'

        if (-not (Test-Path (Join-Path $repoRoot 'pyproject.toml'))) {
            Add-Result 'FAIL' "pyproject.toml not found in $repoRoot" 'Keep this script in the scripts folder of the repo'
            return $false
        }
        if (-not (Test-Command 'git')) {
            Add-Result 'FAIL' 'git is not on PATH' 'winget install --id Git.Git'
            return $false
        }
        $topLevel = Invoke-Capture 'git' @('-C', $repoRoot, 'rev-parse', '--show-toplevel')
        if ($topLevel.Code -ne 0) {
            # Includes "dubious ownership", which would also make setuptools-scm fall back to 0.0.0.
            Add-Result 'FAIL' "git cannot read this repo: $($topLevel.Output)" 'Fix the git error, then re-run'
            return $false
        }
        Add-Result 'OK' "git checkout at $repoRoot"

        $describe = Invoke-Capture 'git' @('-C', $repoRoot, 'describe', '--tags', '--abbrev=0')
        if ($describe.Code -eq 0) {
            Add-Result 'INFO' "latest tag $($describe.Output); setuptools-scm derives the version from it"
        } else {
            Add-Result 'INFO' 'no git tags yet, so setuptools-scm reports a 0.1.devN version'
        }

        $runner = Join-Path $repoRoot 'scripts/spark-test.sh'
        if (-not (Test-Path $runner)) {
            Add-Result 'FAIL' 'scripts/spark-test.sh is missing' 'Restore it from git; it runs the Spark tests in WSL'
        }

        if ($repoRoot -match 'OneDrive') {
            Add-Result 'WARN' 'repo is inside OneDrive; sync locks .venv files and makes Spark tests slow' `
                'Move the clone to a local folder such as C:\repos'
        }

        $longPaths = Get-ItemProperty 'HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem' -Name LongPathsEnabled `
            -ErrorAction SilentlyContinue
        if ($longPaths -and $longPaths.LongPathsEnabled -eq 1) {
            Add-Result 'OK' 'Windows long paths are enabled'
        } else {
            Add-Result 'WARN' 'Windows long paths are disabled; deep package paths in .venv can fail to install' `
                'As admin: Set-ItemProperty HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem LongPathsEnabled 1'
        }
        return $true
    }

    # -- 2. Shell --------------------------------------------------------------
    function Test-Shell {
        Write-Section 'Shell and environment variables'
        Add-Result 'INFO' "PowerShell $($PSVersionTable.PSVersion)"

        $blocking = @('AllSigned', 'Restricted')
        $policyFix = 'Set-ExecutionPolicy -Scope CurrentUser RemoteSigned'
        $policy = "$(Get-ExecutionPolicy)"
        if ($blocking -contains $policy) {
            Add-Result 'WARN' "execution policy is $policy, which blocks Activate.ps1 in this shell" $policyFix
        } else {
            Add-Result 'OK' "execution policy is $policy"
        }
        if ($PSVersionTable.PSEdition -eq 'Core' -and (Test-Command 'powershell.exe')) {
            # Windows PowerShell keeps its own policy, and it is what some terminals still open.
            $legacy = Invoke-Capture 'powershell.exe' @('-NoProfile', '-Command', 'Get-ExecutionPolicy')
            if ($legacy.Code -eq 0 -and $blocking -contains $legacy.Output.Trim()) {
                Add-Result 'WARN' "Windows PowerShell 5.1 policy is $($legacy.Output.Trim()); venv activation fails there" `
                    'Use pwsh, or from a powershell.exe prompt run: Set-ExecutionPolicy -Scope CurrentUser RemoteSigned'
            }
        }

        $clean = $true
        foreach ($name in $suspectVariables.Keys) {
            $value = [Environment]::GetEnvironmentVariable($name)
            if ($value) {
                $clean = $false
                Add-Result 'WARN' "$name is set: it $($suspectVariables[$name])" "Remove-Item Env:$name (and from your profile)"
            }
        }
        if ($env:JAVA_HOME -and -not (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) {
            $clean = $false
            Add-Result 'WARN' "JAVA_HOME points at $env:JAVA_HOME, which has no bin\java.exe" 'Correct or unset JAVA_HOME'
        }
        if ($env:VIRTUAL_ENV -and ($env:VIRTUAL_ENV -ne $venvDir)) {
            $clean = $false
            Add-Result 'WARN' "another virtual environment is active: $env:VIRTUAL_ENV" 'Run deactivate first'
        }
        if ($env:CONDA_PREFIX) {
            $clean = $false
            Add-Result 'WARN' "a conda environment is active: $env:CONDA_PREFIX" 'Run conda deactivate first'
        }
        if ($clean) {
            Add-Result 'OK' 'no environment variables that interfere with the toolchain'
        }
    }

    # -- 3. Python -------------------------------------------------------------
    function Get-PythonInfo([string]$File, [string[]]$Prefix = @()) {
        $probe = "import sys; print(sys.version_info[0], sys.version_info[1], getattr(sys, '_base_executable', sys.executable))"
        $result = Invoke-Capture $File (@($Prefix) + @('-c', $probe))
        # The Microsoft Store alias prints an install hint and exits non-zero, so it never matches.
        if ($result.Code -ne 0 -or $result.Output -notmatch '^(\d+) (\d+) (.+)$') {
            return $null
        }
        [pscustomobject]@{ Major = [int]$Matches[1]; Minor = [int]$Matches[2]; Path = $Matches[3].Trim() }
    }

    function Test-SupportedPython($Info) {
        $Info -and $Info.Major -eq 3 -and $Info.Minor -ge $minPythonMinor -and $Info.Minor -le $maxPythonMinor
    }

    # The minimum uv version comes from tool.uv.required-version, which uv itself enforces and CI installs from.
    function Get-MinimumUvVersion {
        $pyproject = Get-Content (Join-Path $repoRoot 'pyproject.toml') -Raw -Encoding UTF8
        if ($pyproject -match '(?m)^required-version\s*=\s*"\s*>=\s*(\d+(?:\.\d+){1,2})') {
            return $Matches[1]
        }
        return ''
    }

    function Get-UvVersion {
        $result = Invoke-Capture 'uv' @('--version')
        if ($result.Code -eq 0 -and $result.Output -match '(?m)^uv (\d+\.\d+\.\d+)') {
            return $Matches[1]
        }
        return ''
    }

    function Test-UvCurrent([string]$Minimum) {
        $found = Get-UvVersion
        [bool]$found -and (-not $Minimum -or [version]$found -ge [version]$Minimum)
    }

    # Installers update PATH in the registry, not in this process.
    function Update-ProcessPath {
        $machine = [Environment]::GetEnvironmentVariable('Path', 'Machine')
        $user = [Environment]::GetEnvironmentVariable('Path', 'User')
        $env:Path = (@($machine, $user, $env:Path) | Where-Object { $_ }) -join ';'
    }

    function Update-Uv([string]$Minimum) {
        Write-Step "updating uv $(Get-UvVersion) on Windows (uv self update)"
        $updated = Invoke-Capture 'uv' @('self', 'update')
        if ($updated.Code -ne 0) {
            Write-Tail $updated.Output 5
        }
        if (Test-UvCurrent $Minimum) {
            return $true
        }
        # self update only works for the standalone build; setup itself installs uv with winget.
        if (Test-Command 'winget') {
            Write-Step 'uv self update was not enough; trying winget upgrade'
            $upgraded = Invoke-Capture 'winget' @('upgrade', '--id', 'astral-sh.uv', '--exact', '--silent',
                '--accept-package-agreements', '--accept-source-agreements', '--disable-interactivity')
            if ($upgraded.Code -ne 0) {
                Write-Tail $upgraded.Output 5
            }
            Update-ProcessPath
        }
        return (Test-UvCurrent $Minimum)
    }

    # uv is required: it installs Python 3.13, creates .venv and installs the versions pinned in uv.lock.
    function Initialize-Uv {
        if (-not (Test-Command 'uv')) {
            # The uv installer puts uv here and adds the folder to PATH only for new terminals.
            $localBin = Join-Path $env:USERPROFILE '.local\bin'
            if (Test-Path (Join-Path $localBin 'uv.exe')) {
                $env:Path = "$localBin;$env:Path"
            }
        }
        if (-not (Test-Command 'uv') -and -not $CheckOnly -and (Test-Command 'winget')) {
            Write-Step 'installing uv with winget (per user, no admin rights needed)'
            $installed = Invoke-Capture 'winget' @('install', '--id', 'astral-sh.uv', '--exact', '--silent',
                '--accept-package-agreements', '--accept-source-agreements', '--disable-interactivity')
            if ($installed.Code -ne 0) {
                Write-Tail $installed.Output 10
            }
            Update-ProcessPath
        }
        if (-not (Test-Command 'uv')) {
            Add-Result 'FAIL' 'uv is not installed' 'winget install --id astral-sh.uv (https://docs.astral.sh/uv/getting-started/installation/)'
            return $false
        }

        $minimum = Get-MinimumUvVersion
        if (-not $minimum) {
            Add-Result 'WARN' 'no minimum uv version found in pyproject.toml; skipped the uv version check' `
                'Set required-version = ">=X.Y" under [tool.uv]'
        }
        if (-not (Test-UvCurrent $minimum) -and ($CheckOnly -or -not (Update-Uv $minimum))) {
            $source = (Get-Command 'uv').Source
            $found = Get-UvVersion
            if ($found) {
                Add-Result 'FAIL' "uv $found is older than $minimum, the minimum in pyproject.toml ($source)" `
                    'uv self update (or, when winget installed it: winget upgrade --id astral-sh.uv)'
            } else {
                Add-Result 'FAIL' "uv does not run ($source)" 'Reinstall it: winget install --id astral-sh.uv --force'
            }
            return $false
        }
        Add-Result 'OK' "uv $(Get-UvVersion)$(if ($minimum) { " (minimum $minimum)" })"
        return $true
    }

    function Initialize-Python {
        Write-Section 'Python virtual environment (.venv, managed by uv)'

        if (-not (Initialize-Uv)) {
            return $false
        }

        if ($Recreate -and (Test-Path $venvDir)) {
            Write-Step 'removing .venv'
            try {
                Remove-Item $venvDir -Recurse -Force
            } catch {
                Add-Result 'FAIL' "could not remove .venv: $_" 'Close VS Code and terminals using it, then re-run'
                return $false
            }
        }

        if ($CheckOnly) {
            if (-not (Test-Path $venvDir)) {
                Add-Result 'FAIL' '.venv does not exist' 'Run scripts\setup.ps1 without -CheckOnly'
                return $false
            }
            $lock = Invoke-Capture 'uv' @('lock', '--check', '--project', $repoRoot)
            if ($lock.Code -eq 0) {
                Add-Result 'OK' 'uv.lock matches pyproject.toml'
                $sync = Invoke-Capture 'uv' @('sync', '--check', '--locked', '--group', 'deploy', '--project', $repoRoot)
                if ($sync.Code -eq 0) {
                    Add-Result 'OK' '.venv matches uv.lock'
                } else {
                    Write-Tail $sync.Output 15
                    Add-Result 'FAIL' '.venv does not match uv.lock' 'Run scripts\setup.ps1 without -CheckOnly'
                }
            } else {
                Write-Tail $lock.Output 5
                Add-Result 'FAIL' 'uv.lock does not match pyproject.toml' 'uv lock'
            }
        } else {
            # uv installs Python 3.13 (.python-version) when it is missing and rebuilds a .venv that no longer runs.
            # The deploy group adds the Fabric CLI (fab) for scripts/deploy_workspace.py; the WSL venv does not get it.
            Write-Step 'uv sync --locked --group deploy (minutes on the first run: PySpark is a large download)'
            $syncArgs = @('sync', '--quiet', '--locked', '--group', 'deploy', '--project', $repoRoot)
            if ((Invoke-Reporting 'uv' $syncArgs) -ne 0) {
                Add-Result 'FAIL' 'uv sync --locked --group deploy failed' 'See the uv error above (uv lock when uv.lock is out of date)'
                return $false
            }
        }

        $info = Get-PythonInfo $venvPython
        if (-not (Test-SupportedPython $info)) {
            # Base interpreter uninstalled, venv built by WSL, or a Python other than 3.13.
            Add-Result 'FAIL' '.venv has no working Python 3.13' 'Re-run with -Recreate'
            return $false
        }
        Add-Result 'OK' ".venv runs Python $($info.Major).$($info.Minor) (base: $($info.Path))"

        [void](Invoke-Reporting $venvPython @('-', $repoRoot) -Stdin $verifyPython)

        $pipCheck = Invoke-Capture 'uv' @('pip', 'check', '--python', $venvPython)
        if ($pipCheck.Code -eq 0) {
            Add-Result 'OK' 'uv pip check found no dependency conflicts'
        } else {
            Write-Tail $pipCheck.Output
            Add-Result 'FAIL' 'uv pip check found dependency conflicts' 'Re-run with -Recreate'
        }

        # Console-script launchers embed an absolute interpreter path, so they break when a clone moves.
        $launcher = Invoke-Capture (Join-Path $venvDir 'Scripts\nox.exe') @('--version')
        if ($launcher.Code -eq 0) {
            Add-Result 'OK' 'console scripts in .venv work (nox, ruff, pytest, ty)'
        } else {
            Add-Result 'FAIL' 'console scripts in .venv do not run; the clone may have moved' 'Re-run with -Recreate'
        }
        return $true
    }

    # -- 4. Tooling ------------------------------------------------------------
    function Test-Tooling {
        Write-Section 'Editor and supporting tools'

        if (Test-Command 'code') {
            $listed = Invoke-Capture 'code' @('--list-extensions')
            $installed = @($listed.Output -split "`n" | ForEach-Object { $_.Trim() })
            $extensionsReady = $true
            foreach ($extension in $vsCodeExtensions) {
                if ($installed -contains $extension) {
                    continue
                }
                if ($CheckOnly) {
                    $extensionsReady = $false
                    Add-Result 'WARN' "VS Code extension $extension is missing" "code --install-extension $extension"
                    continue
                }
                Write-Step "installing VS Code extension $extension"
                if ((Invoke-Capture 'code' @('--install-extension', $extension)).Code -ne 0) {
                    $extensionsReady = $false
                    Add-Result 'WARN' "could not install VS Code extension $extension" "code --install-extension $extension"
                }
            }
            if ($extensionsReady) {
                Add-Result 'OK' 'VS Code extensions used by the workspace are installed'
            }
        } else {
            Add-Result 'INFO' 'VS Code CLI (code) is not on PATH; skipped the extension check'
        }

        $drivers = Get-ItemProperty 'HKLM:\SOFTWARE\ODBC\ODBCINST.INI\ODBC Drivers' -ErrorAction SilentlyContinue
        if ($drivers -and $drivers.PSObject.Properties.Name -contains 'ODBC Driver 18 for SQL Server') {
            Add-Result 'OK' 'ODBC Driver 18 for SQL Server is installed'
        } else {
            Add-Result 'WARN' 'ODBC Driver 18 for SQL Server is missing; direct_interface cannot connect locally' `
                'winget install --id Microsoft.msodbcsql.18'
        }

        # The Fabric CLI comes from the deploy dependency group, so it lives in .venv rather than on PATH.
        $fab = Join-Path $venvDir 'Scripts\fab.exe'
        $fabVersion = if (Test-Path $fab) { Invoke-Capture $fab @('--version') } else { $null }
        if ($fabVersion -and $fabVersion.Code -eq 0 -and $fabVersion.Output -match 'fab version (\S+)') {
            Add-Result 'OK' "Fabric CLI $($Matches[1]) (fab) is installed in .venv"
            $fabStatus = Invoke-Capture $fab @('auth', 'status', '--output_format', 'json')
            if ($fabStatus.Output -match '"logged_in":\s*true') {
                Add-Result 'INFO' 'Fabric CLI is signed in'
            } else {
                Add-Result 'INFO' 'Fabric CLI is not signed in; run fab auth login before scripts\deploy_workspace.py'
            }
        } else {
            $fabFix = if ($CheckOnly) { 'Run scripts\setup.ps1 without -CheckOnly' } else { 'uv sync --locked --group deploy' }
            Add-Result 'WARN' 'Fabric CLI (fab) is missing from .venv; scripts\deploy_workspace.py cannot run' $fabFix
        }

        $optional = [ordered]@{
            az = 'deploy_environment.py --refresh-token-with-az'
            gh = 'releases and pull requests'
        }
        foreach ($name in $optional.Keys) {
            if (-not (Test-Command $name)) {
                Add-Result 'INFO' "$name is not installed (optional: $($optional[$name]))"
            }
        }
    }

    # -- 5. Gates --------------------------------------------------------------
    function Invoke-Gates {
        Write-Section 'Gates (same nox sessions as CI)'

        foreach ($session in 'lint', 'typecheck', 'tests') {
            Write-Step "nox -s $session"
            $gate = Invoke-Capture $venvPython @('-m', 'nox', '-s', $session)
            if ($gate.Code -eq 0) {
                $summary = ''
                if ($gate.Output -match '(?m)^(.*\d+ passed.*)$') {
                    $summary = " ($($Matches[1].Trim()))"
                }
                Add-Result 'OK' "nox -s $session passed$summary"
            } else {
                Write-Tail $gate.Output
                Add-Result 'FAIL' "nox -s $session failed" "Run: uv run nox -s $session"
            }
        }

        # A temp outdir rather than nox -s build, which starts by deleting dist/.
        $outDir = Join-Path ([IO.Path]::GetTempPath()) "fabric-utils-setup-$PID"
        Write-Step 'uv build --wheel'
        try {
            $wheel = Invoke-Capture 'uv' @('build', '--wheel', '--out-dir', $outDir, $repoRoot)
            $built = @(Get-ChildItem $outDir -Filter '*.whl' -ErrorAction SilentlyContinue)
            if ($wheel.Code -eq 0 -and $built.Count -eq 1) {
                Add-Result 'OK' "wheel builds: $($built[0].Name)"
            } else {
                Write-Tail $wheel.Output
                Add-Result 'FAIL' 'wheel build failed' 'Run: uv build --wheel'
            }
        } finally {
            Remove-Item $outDir -Recurse -Force -ErrorAction SilentlyContinue
        }
    }

    # -- 6. Spark (WSL) --------------------------------------------------------
    function Initialize-Wsl {
        Write-Section "Spark test environment (WSL: $WslDistro)"
        $installFix = "As admin: wsl --install -d $WslDistro, or pass -SkipWsl"

        if (-not (Test-Command 'wsl.exe')) {
            Add-Result 'FAIL' 'WSL is not available' $installFix
            return
        }

        # wsl.exe prints its own messages as UTF-16 unless told otherwise.
        $previousUtf8 = $env:WSL_UTF8
        $env:WSL_UTF8 = '1'
        try {
            $listing = Invoke-Capture 'wsl.exe' @('--list', '--verbose')
            $distro = [regex]::Escape($WslDistro)
            if ($listing.Code -ne 0 -or $listing.Output -notmatch "(?m)^\s*\*?\s*$distro\s+\S+\s+(\d)\s*$") {
                Add-Result 'FAIL' "WSL distro '$WslDistro' is not installed" $installFix
                return
            }
            if ($Matches[1] -eq '2') {
                Add-Result 'OK' "$WslDistro is installed on WSL 2"
            } else {
                Add-Result 'WARN' "$WslDistro runs on WSL 1; Spark is much slower there" "wsl --set-version $WslDistro 2"
            }

            $wslPath = Invoke-Capture 'wsl.exe' @('-d', $WslDistro, '--exec', 'wslpath', '-a', $repoRoot)
            if ($wslPath.Code -ne 0) {
                Add-Result 'FAIL' "$WslDistro did not start: $($wslPath.Output)" 'Try: wsl --shutdown, then re-run'
                return
            }
            $repoPath = $wslPath.Output.Trim()

            # Values go into the script text and the script travels as base64, so no quoting layer
            # between PowerShell, wsl.exe and bash can mangle it. Process substitution keeps it off
            # stdin, where a child process could otherwise consume the rest of the script.
            $flags = @(
                "REPO='$($repoPath.Replace("'", "'\''"))'"
                "DISTRO='$($WslDistro.Replace("'", "'\''"))'"
                "UV_MIN='$(Get-MinimumUvVersion)'"
                "CHECK_ONLY=$([int][bool]$CheckOnly)"
                "RECREATE=$([int][bool]$Recreate)"
                "SMOKE=$([int](-not $SkipTests))"
                "SMOKE_TEST='$sparkSmokeTest'"
            ) -join "`n"
            $script = "$flags`n" + $wslProvision.Replace('@@VERIFY_PYTHON@@', $verifyPython)
            $encoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($script.Replace("`r`n", "`n")))
            $code = Invoke-Reporting 'wsl.exe' @('-d', $WslDistro, '--exec', 'bash', '-c', "bash <(echo $encoded | base64 -d) </dev/null")
            if ($code -ne 0) {
                Add-Result 'FAIL' "the WSL setup script exited with code $code"
            }
        } finally {
            $env:WSL_UTF8 = $previousUtf8
        }
    }

    # -- Summary ---------------------------------------------------------------
    function Write-Summary {
        $failed = @($results | Where-Object { $_.Level -eq 'FAIL' })
        $warned = @($results | Where-Object { $_.Level -eq 'WARN' })
        $passed = @($results | Where-Object { $_.Level -eq 'OK' })

        Write-Section 'Summary'
        foreach ($item in $failed + $warned) {
            $color = if ($item.Level -eq 'FAIL') { 'Red' } else { 'Yellow' }
            Write-Host "  $($item.Level): $($item.Message)" -ForegroundColor $color
            if ($item.Fix) {
                Write-Host "        fix: $($item.Fix)" -ForegroundColor DarkGray
            }
        }
        $color = if ($failed.Count) { 'Red' } elseif ($warned.Count) { 'Yellow' } else { 'Green' }
        Write-Host "  ok: $($passed.Count)   warnings: $($warned.Count)   failed: $($failed.Count)" -ForegroundColor $color

        if (-not $failed.Count) {
            Write-Host ''
            Write-Host '  Next:' -ForegroundColor Cyan
            if (-not $fuDotSourced) {
                Write-Host '    .\.venv\Scripts\Activate.ps1      activate .venv in this shell'
            }
            Write-Host '    python -m nox                     lint, typecheck and non-Spark tests'
            Write-Host '    python scripts\deploy_workspace.py --workspace <name> --capacity <capacity>'
            Write-Host '                                      build first (scripts\build.ps1), then deploy to Fabric by hand'
            if (-not $SkipWsl) {
                $drive = $repoRoot.Substring(0, 1).ToLower()
                $runner = "/mnt/$drive$($repoRoot.Substring(2).Replace([char]92, '/'))/scripts/spark-test.sh"
                Write-Host "    wsl -d $WslDistro -- bash $runner tests/unit/<file> -q"
            }
        }
        return [int][bool]$failed.Count
    }

    # -- Run -------------------------------------------------------------------
    if ($CheckOnly -and $Recreate) {
        Write-Host 'Use either -CheckOnly or -Recreate, not both.' -ForegroundColor Red
        return 2
    }

    Write-Host "fabric-utils setup $(if ($CheckOnly) { '(check only, nothing is installed)' })" -ForegroundColor Cyan
    Push-Location $repoRoot
    try {
        if (Test-Repository) {
            Test-Shell
            $pythonReady = Initialize-Python
            Test-Tooling
            if ($pythonReady -and -not $SkipTests) {
                Invoke-Gates
            }
            if (-not $SkipWsl) {
                Initialize-Wsl
            }
        }
        Write-Summary
    } catch {
        Write-Host "Setup stopped on an unexpected error: $_" -ForegroundColor Red
        Write-Host $_.ScriptStackTrace -ForegroundColor DarkGray
        1
    } finally {
        Pop-Location
    }
} | Select-Object -Last 1

$fuActivate = Join-Path $fuRoot '.venv\Scripts\Activate.ps1'
if ($fuDotSourced -and -not $CheckOnly -and (Test-Path $fuActivate)) {
    try {
        & $fuActivate
        Write-Host ''
        Write-Host '  .venv is active in this shell.' -ForegroundColor Green
    } catch {
        Write-Host "  Could not activate .venv: $_" -ForegroundColor Yellow
    }
}

if ($fuDotSourced) {
    # exit here would close the caller's shell.
    $global:LASTEXITCODE = $fuExitCode
    Remove-Variable fuActivate, fuDotSourced, fuExitCode, fuRoot, CheckOnly, Recreate, SkipWsl, SkipTests, WslDistro `
        -ErrorAction SilentlyContinue
    return
}
exit $fuExitCode
