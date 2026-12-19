#Requires -Version 5.1
<#
.SYNOPSIS
    Builds a verified fabric-utils wheel that you can upload to a Fabric Environment by hand.

.DESCRIPTION
    Safe to re-run from any directory. The script checks every prerequisite first and installs or
    repairs whatever is missing, so a fresh Windows machine with only PowerShell gets a working wheel.

      1. Preflight     repo layout, git, environment variables that silently change a build
      2. Python 3.13   finds one (py launcher, PATH, uv) or installs it (uv, then winget)
      3. Build tools   a private venv with "build" and the build-system requirements of
                       pyproject.toml, in %LOCALAPPDATA%\fabric-utils (it never touches .venv)
      4. Gates         ruff, pyright and the non-Spark unit tests in .venv, the same nox
                       sessions CI runs; .venv is created if it is missing (skip with -SkipTests)
      5. Version       vX.Y.Z when HEAD is exactly on a release tag with a clean tree, otherwise a
                       unique X.Y.Z.devYYYYMMDDHHMMSS so each manual upload is distinguishable
      6. Build         removes stale setuptools output, then builds the wheel into a staging folder
      7. Verify        checks the wheel contents and RECORD hashes, installs it with its runtime
                       dependencies into a throw-away venv, imports the Spark-free modules and
                       byte-compiles every module (skip the install with -SkipVerify)
      8. Publish       copies the wheel, fabric_utils_tests.zip (for the in-Fabric test runner)
                       and SHA256SUMS.txt into the output folder

    Nothing reaches the output folder unless every step passed, so a failed run never leaves a
    half-built wheel next to a good one. Spark-marked tests are not run: they need WSL (see
    scripts\setup.ps1), and the Fabric runtime provides PySpark and Delta anyway.

    Run the script; do not dot-source it. Exit code is 0 when the wheel was built and verified.

.PARAMETER Version
    Force the wheel version, for example 1.4.0rc1 or 1.4.0.dev7. Must be a public PEP 440 version
    (no "+local" part). By default the version comes from git as described above.

.PARAMETER OutDir
    Folder that receives the wheel. Default: dist in the repo. Only earlier fabric_utils wheels,
    fabric_utils_tests.zip and SHA256SUMS.txt are replaced there; other files are left alone.

.PARAMETER SkipTests
    Do not run lint, type check and unit tests before building. Avoids creating .venv, which
    downloads PySpark (several hundred MB) on its first run.

.PARAMETER SkipVerify
    Do not install the wheel into a throw-away venv. The content checks still run. Use this
    offline: the install pulls the runtime dependencies from PyPI.

.PARAMETER NoInstall
    Never install Python or packages system-wide (no uv or winget); fail with a fix instead.

.PARAMETER Clean
    Delete and rebuild the private build-tools venv before building.

.EXAMPLE
    .\scripts\build.ps1

    Full run: gates, build, verify. The wheel lands in dist\.

.EXAMPLE
    .\scripts\build.ps1 -SkipTests -Version 1.2.0rc1

    Quick build with a chosen version, for example to hand a release candidate to a tester.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\build.ps1

    First run on a machine whose execution policy blocks unsigned scripts.
#>
[CmdletBinding()]
param(
    [string]$Version = '',
    [string]$OutDir = '',
    [switch]$SkipTests,
    [switch]$SkipVerify,
    [switch]$NoInstall,
    [switch]$Clean
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

# -- Settings ------------------------------------------------------------------
$repoRoot = Split-Path -Parent $PSScriptRoot
$pythonMinor = 13  # Fabric Runtime 2.0 and requires-python in pyproject.toml
$devVenvPython = Join-Path $repoRoot '.venv\Scripts\python.exe'
$toolsHome = if ($env:LOCALAPPDATA) { Join-Path $env:LOCALAPPDATA 'fabric-utils' } else { Join-Path ([IO.Path]::GetTempPath()) 'fabric-utils' }
$toolsVenv = Join-Path $toolsHome 'build-tools-venv'
$toolsPython = Join-Path $toolsVenv 'Scripts\python.exe'
$work = Join-Path ([IO.Path]::GetTempPath()) ('fabric-utils-build-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
$stage = Join-Path $work 'dist'
if (-not $OutDir) {
    $OutDir = Join-Path $repoRoot 'dist'
}
$OutDir = [IO.Path]::GetFullPath($OutDir)

# Child processes inherit these, and each one changes what gets built or where pip installs.
$scrubbedVariables = @('PIP_PREFIX', 'PIP_TARGET', 'PIP_USER', 'PYTHONHOME', 'PYTHONPATH', 'PYTHONSTARTUP')
$forcedVariables = [ordered]@{
    PIP_DISABLE_PIP_VERSION_CHECK = '1'
    PIP_NO_INPUT                  = '1'
    PYTHONDONTWRITEBYTECODE       = '1'  # keeps __pycache__ out of src
    PYTHONUTF8                    = '1'  # file reads do not depend on the Windows code page
}

# Python side of the checks. ASCII only; written to a temp file and run with -I so neither the
# current directory nor PYTHONPATH can shadow a module. Prints LEVEL|message and VALUE|key|value.
$helperSource = @'
import argparse
import base64
import compileall
import csv
import datetime
import hashlib
import importlib
import importlib.metadata as metadata
import io
import pathlib
import re
import subprocess
import sys
import tomllib
import zipfile
from email.parser import Parser


def report(level, message):
    print(f'{level}|{message}'.replace('\n', ' '))


def value(key, val):
    print(f'VALUE|{key}|{val}')


def load_pyproject(root):
    return tomllib.loads((root / 'pyproject.toml').read_text(encoding='utf-8'))


def cmd_requires(args):
    for requirement in load_pyproject(pathlib.Path(args.root))['build-system']['requires']:
        value('requires', requirement)
    return 0


def cmd_version(args):
    from packaging.version import InvalidVersion, Version

    root = pathlib.Path(args.root)
    if args.override:
        try:
            version = Version(args.override)
        except InvalidVersion:
            report('FAIL', f'-Version {args.override!r} is not a valid PEP 440 version')
            return 1
        if version.local:
            report('FAIL', f'-Version {args.override!r} has a local part (+...); use a public version')
            return 1
        report('INFO', f'version forced to {version} with -Version')
        value('version', version)
        return 0

    stamp = datetime.datetime.now(datetime.UTC).strftime('%Y%m%d%H%M%S')
    proc = subprocess.run([sys.executable, '-I', '-m', 'setuptools_scm'], cwd=root, capture_output=True, text=True)
    lines = proc.stdout.strip().splitlines()
    raw = lines[-1].strip() if proc.returncode == 0 and lines else ''
    try:
        scm = Version(raw) if raw else None
    except InvalidVersion:
        scm = None
    if scm is None or str(scm) == '0.0.0':
        detail = (proc.stderr.strip().splitlines() or ['no version'])[-1]
        report('WARN', f'setuptools-scm could not derive a version from git ({detail}); using 0.0.0.dev')
        version = Version(f'0.0.0.dev{stamp}')
    elif scm.is_devrelease or scm.local:
        # Commits after the tag or a dirty tree. The "+local" part setuptools-scm adds is dropped:
        # it is not a public version, and the timestamp keeps every manual build distinct.
        version = Version(f'{scm.base_version}.dev{stamp}')
        report('INFO', f'not exactly on a clean vX.Y.Z tag (setuptools-scm: {raw}); building {version}')
    else:
        version = scm
        report('OK', f'HEAD is tagged v{version} and the tree is clean; building the release version')
    value('version', version)
    return 0


def cmd_inspect(args):
    from packaging.requirements import Requirement
    from packaging.specifiers import SpecifierSet

    wheel = pathlib.Path(args.wheel)
    root = pathlib.Path(args.root)
    expected = args.version
    project = load_pyproject(root)['project']
    problems = []

    wanted_name = f'fabric_utils-{expected}-py3-none-any.whl'
    if wheel.name != wanted_name:
        problems.append(f'wheel is named {wheel.name}, expected {wanted_name}')

    dist_info = f'fabric_utils-{expected}.dist-info'
    with zipfile.ZipFile(wheel) as zf:
        corrupt = zf.testzip()
        if corrupt:
            problems.append(f'corrupt member in the archive: {corrupt}')
        names = set(zf.namelist())

        unexpected_roots = sorted({n.split('/', 1)[0] for n in names} - {'fabric_utils', dist_info})
        if unexpected_roots:
            problems.append(f'unexpected top-level entries: {unexpected_roots}')
        stray = sorted(n for n in names if '__pycache__' in n or n.endswith(('.pyc', '.pyo')))
        if stray:
            problems.append(f'byte-code in the wheel: {stray[:5]}')

        package = root / 'src' / 'fabric_utils'
        sources = {
            'fabric_utils/' + p.relative_to(package).as_posix()
            for p in package.rglob('*')
            if p.is_file() and '__pycache__' not in p.parts and p.suffix not in {'.pyc', '.pyo'}
        }
        modules = {n for n in sources if n.endswith('.py')}
        required = modules | {'fabric_utils/py.typed', 'fabric_utils/_version.py'}
        missing = sorted(required - names)
        if missing:
            problems.append(f'missing from the wheel: {missing[:10]}')
        leftovers = sorted(n for n in names if n.startswith('fabric_utils/') and n not in sources | required)
        if leftovers:
            problems.append(f'files that are not in src (stale build output?): {leftovers[:10]}')

        if 'fabric_utils/_version.py' in names:
            text = zf.read('fabric_utils/_version.py').decode('utf-8')
            if f"'{expected}'" not in text:
                problems.append(f'_version.py in the wheel does not carry {expected}')

        meta_name = f'{dist_info}/METADATA'
        if meta_name not in names:
            problems.append('METADATA is missing')
        else:
            meta = Parser().parsestr(zf.read(meta_name).decode('utf-8'))
            if meta['Name'] != project['name']:
                problems.append(f'METADATA Name is {meta["Name"]}')
            if meta['Version'] != expected:
                problems.append(f'METADATA Version is {meta["Version"]}')
            if SpecifierSet(meta['Requires-Python'] or '') != SpecifierSet(project['requires-python']):
                problems.append(f'METADATA Requires-Python is {meta["Requires-Python"]}')
            core = []
            for spec in meta.get_all('Requires-Dist') or []:
                requirement = Requirement(spec)
                if requirement.marker is None or 'extra' not in str(requirement.marker):
                    core.append(requirement.name)
            wanted_core = sorted(Requirement(r).name for r in project['dependencies'])
            if sorted(core) != wanted_core:
                problems.append(f'core dependencies are {sorted(core)}, pyproject.toml lists {wanted_core}')
            if {'pyspark', 'delta-spark'} & set(core):
                problems.append('pyspark or delta-spark is a core dependency; it must stay in the spark extra')

        record_name = f'{dist_info}/RECORD'
        if record_name not in names:
            problems.append('RECORD is missing')
        else:
            listed = set()
            for row in csv.reader(io.StringIO(zf.read(record_name).decode('utf-8'))):
                if not row:
                    continue
                path, digest = row[0], row[1]
                listed.add(path)
                if not digest:
                    continue
                algorithm, encoded = digest.split('=', 1)
                actual = base64.urlsafe_b64encode(hashlib.new(algorithm, zf.read(path)).digest()).rstrip(b'=')
                if actual.decode('ascii') != encoded:
                    problems.append(f'RECORD hash mismatch for {path}')
            unlisted = sorted(names - listed)
            if unlisted:
                problems.append(f'not listed in RECORD: {unlisted[:5]}')

    for problem in problems:
        report('FAIL', problem)
    if not problems:
        report('OK', f'wheel contents check out: {len(modules)} modules, metadata, RECORD hashes')
    return 1 if problems else 0


def cmd_smoke(args):
    expected = args.version
    repo = pathlib.Path(args.root).resolve()
    problems = []

    import fabric_utils

    location = pathlib.Path(fabric_utils.__file__).resolve()
    if location.is_relative_to(repo):
        problems.append(f'fabric_utils was imported from the checkout ({location}), not the wheel')
    if fabric_utils.__version__ != expected:
        problems.append(f'fabric_utils.__version__ is {fabric_utils.__version__}, expected {expected}')
    if metadata.version('fabric-utils') != expected:
        problems.append(f'installed distribution reports {metadata.version("fabric-utils")}')

    for module in ('fabric_utils.result', 'fabric_utils.metadata_conventions', 'fabric_utils.nb_contract',
                   'fabric_utils.autorun'):
        try:
            importlib.import_module(module)
        except Exception as exc:
            problems.append(f'{module} does not import: {type(exc).__name__}: {exc}')
    try:
        from fabric_utils import DEFAULT_CONFIG, MetadataConfig, Result  # noqa: F401
    except Exception as exc:
        problems.append(f'top-level lazy exports fail: {type(exc).__name__}: {exc}')

    spark = sorted(m for m in sys.modules if m.split('.')[0] in {'delta', 'py4j', 'pyspark'})
    if spark:
        problems.append(f'the Spark-free modules imported {spark[:5]}')
    for name in ('pyspark', 'delta-spark'):
        try:
            metadata.version(name)
            problems.append(f'{name} was installed as a core dependency')
        except metadata.PackageNotFoundError:
            pass

    # Spark-dependent subpackages cannot import without PySpark, so at least prove they compile on 3.13.
    if not compileall.compile_dir(str(location.parent), quiet=2, force=True):
        problems.append('some installed modules do not byte-compile')

    for problem in problems:
        report('FAIL', problem)
    if not problems:
        report('OK', f'installs and imports cleanly as fabric_utils {expected} on Python {sys.version.split()[0]}')
    return 1 if problems else 0


parser = argparse.ArgumentParser()
sub = parser.add_subparsers(dest='command', required=True)
p = sub.add_parser('requires')
p.add_argument('--root', required=True)
p = sub.add_parser('version')
p.add_argument('--root', required=True)
p.add_argument('--override', default='')
p = sub.add_parser('inspect')
p.add_argument('--root', required=True)
p.add_argument('--wheel', required=True)
p.add_argument('--version', required=True)
p = sub.add_parser('smoke')
p.add_argument('--root', required=True)
p.add_argument('--version', required=True)
parsed = parser.parse_args()
sys.exit({'requires': cmd_requires, 'version': cmd_version, 'inspect': cmd_inspect, 'smoke': cmd_smoke}[parsed.command](parsed))
'@

# -- Output --------------------------------------------------------------------
$warnings = [System.Collections.Generic.List[string]]::new()

function Write-Section([string]$Title) {
    Write-Host ''
    Write-Host "== $Title" -ForegroundColor Cyan
}

function Write-Line([string]$Level, [string]$Message) {
    $style = @{
        OK   = @('[ ok ]', 'Green')
        INFO = @('[info]', 'Gray')
        WARN = @('[warn]', 'Yellow')
        FAIL = @('[FAIL]', 'Red')
        STEP = @('......', 'DarkCyan')
    }[$Level]
    Write-Host "  $($style[0]) $Message" -ForegroundColor $style[1]
    if ($Level -eq 'WARN') {
        $warnings.Add($Message)
    }
}

function Write-Tail([string]$Output, [int]$Lines = 30) {
    $Output -split "`n" | Where-Object { $_.Trim() } | Select-Object -Last $Lines | ForEach-Object {
        Write-Host "         $_" -ForegroundColor DarkGray
    }
}

# Stops the build. Caught once at the bottom, which prints the fix and exits 1.
function Stop-Build([string]$Message, [string]$Fix = '') {
    $exception = [System.Exception]::new($Message)
    $exception.Data['Fix'] = $Fix
    throw $exception
}

# -- Native command helpers ----------------------------------------------------
# Native tools write ordinary progress to stderr; with 'Stop' in effect Windows PowerShell 5.1
# would turn the first such line into a terminating error, so the preference is relaxed locally.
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

# Runs a subcommand of the Python helper; prints its report lines and returns its VALUE lines.
function Invoke-Helper([string]$Python, [string[]]$Arguments, [string]$FailMessage, [string]$Fix = '') {
    $result = Invoke-Capture $Python (@('-I', $helperPath) + $Arguments)
    $values = @{}
    $reported = $false
    foreach ($line in $result.Output -split "`n") {
        if ($line -match '^(OK|INFO|WARN|FAIL)\|(.*)$') {
            Write-Line $Matches[1] $Matches[2]
            $reported = $true
        } elseif ($line -match '^VALUE\|([^|]+)\|(.*)$') {
            if (-not $values.ContainsKey($Matches[1])) {
                $values[$Matches[1]] = [System.Collections.Generic.List[string]]::new()
            }
            $values[$Matches[1]].Add($Matches[2].Trim())
        }
    }
    if ($result.Code -ne 0) {
        if (-not $reported) {
            Write-Tail $result.Output
        }
        Stop-Build $FailMessage $Fix
    }
    return $values
}

function Test-Command([string]$Name) {
    [bool](Get-Command $Name -ErrorAction SilentlyContinue)
}

function Remove-Tree([string]$Path) {
    if (Test-Path -LiteralPath $Path) {
        Remove-Item -LiteralPath $Path -Recurse -Force
    }
}

function Update-SessionPath {
    # Installers update the registry, not this process; pick up their PATH changes.
    $machine = [Environment]::GetEnvironmentVariable('Path', 'Machine')
    $user = [Environment]::GetEnvironmentVariable('Path', 'User')
    $env:Path = (@($machine, $user, $env:Path) | Where-Object { $_ }) -join ';'
}

# -- 1. Preflight --------------------------------------------------------------
function Initialize-Preflight {
    Write-Section 'Preflight'
    foreach ($required in 'pyproject.toml', 'src\fabric_utils\__init__.py', 'scripts\build_tests_zip.py') {
        if (-not (Test-Path (Join-Path $repoRoot $required))) {
            Stop-Build "$required not found under $repoRoot" 'Keep build.ps1 in the scripts folder of a complete checkout'
        }
    }
    Write-Line 'OK' "repo at $repoRoot"
    Write-Line 'INFO' "PowerShell $($PSVersionTable.PSVersion) ($($PSVersionTable.PSEdition))"

    foreach ($name in $scrubbedVariables) {
        $current = [Environment]::GetEnvironmentVariable($name)
        if ($current) {
            $script:savedEnvironment[$name] = $current
            [Environment]::SetEnvironmentVariable($name, $null)
            Write-Line 'INFO' "ignoring $name for this build (it redirects or shadows Python packages)"
        }
    }
    foreach ($item in Get-ChildItem Env: | Where-Object { $_.Name -like 'SETUPTOOLS_SCM_*' }) {
        $script:savedEnvironment[$item.Name] = $item.Value
        Remove-Item "Env:$($item.Name)"
        Write-Line 'INFO' "ignoring $($item.Name) for this build; use -Version to force a version"
    }
    foreach ($name in $forcedVariables.Keys) {
        if (-not $script:savedEnvironment.Contains($name)) {
            $script:savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name)
        }
        [Environment]::SetEnvironmentVariable($name, $forcedVariables[$name])
    }

    if (-not (Test-Command 'git')) {
        Write-Line 'WARN' 'git is not on PATH, so the version cannot come from git tags (winget install --id Git.Git)'
        return
    }
    $topLevel = Invoke-Capture 'git' @('-C', $repoRoot, 'rev-parse', '--show-toplevel')
    if ($topLevel.Code -ne 0 -and $topLevel.Output -match 'dubious ownership') {
        # Trust the repo for this process only (git 2.31+); nothing is written to the git config.
        $index = 0
        if ($env:GIT_CONFIG_COUNT) {
            $index = [int]$env:GIT_CONFIG_COUNT
        }
        foreach ($name in "GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_$index", "GIT_CONFIG_VALUE_$index") {
            if (-not $script:savedEnvironment.Contains($name)) {
                $script:savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name)
            }
        }
        [Environment]::SetEnvironmentVariable("GIT_CONFIG_KEY_$index", 'safe.directory')
        [Environment]::SetEnvironmentVariable("GIT_CONFIG_VALUE_$index", ($repoRoot -replace '\\', '/'))
        [Environment]::SetEnvironmentVariable('GIT_CONFIG_COUNT', "$($index + 1)")
        Write-Line 'INFO' 'git flags this repo as dubious ownership; trusting it for this build only'
        $topLevel = Invoke-Capture 'git' @('-C', $repoRoot, 'rev-parse', '--show-toplevel')
    }
    if ($topLevel.Code -ne 0) {
        Write-Line 'WARN' "git cannot read this repo, so the version falls back to 0.0.0.dev: $($topLevel.Output)"
        return
    }
    $head = (Invoke-Capture 'git' @('-C', $repoRoot, 'rev-parse', '--short', 'HEAD')).Output.Trim()
    $dirty = (Invoke-Capture 'git' @('-C', $repoRoot, 'status', '--porcelain', '--untracked-files=no')).Output.Trim()
    $state = if ($dirty) { 'with uncommitted changes' } else { 'clean' }
    Write-Line 'OK' "git checkout at $head ($state)"
    $script:gitHead = $head
}

# -- 2. Python 3.13 ------------------------------------------------------------
function Get-PythonInfo([string]$File, [string[]]$Prefix = @()) {
    $probe = "import sys; print(sys.version_info[0], sys.version_info[1], getattr(sys, '_base_executable', sys.executable))"
    $result = Invoke-Capture $File (@($Prefix) + @('-I', '-c', $probe))
    # The Microsoft Store alias prints an install hint and exits non-zero, so it never matches.
    if ($result.Code -ne 0 -or $result.Output -notmatch '(?m)^(\d+) (\d+) (.+)$') {
        return $null
    }
    [pscustomobject]@{ Major = [int]$Matches[1]; Minor = [int]$Matches[2]; Path = $Matches[3].Trim() }
}

function Test-TargetPython($Info) {
    $Info -and $Info.Major -eq 3 -and $Info.Minor -eq $pythonMinor -and (Test-Path -LiteralPath $Info.Path)
}

function Find-Python {
    $launchers = @('py.exe', (Join-Path $env:LOCALAPPDATA 'Programs\Python\Launcher\py.exe'), (Join-Path $env:WINDIR 'py.exe'))
    foreach ($launcher in $launchers) {
        if ($launcher -and ((Test-Command $launcher) -or (Test-Path -LiteralPath $launcher))) {
            $info = Get-PythonInfo $launcher @("-3.$pythonMinor")
            if (Test-TargetPython $info) {
                return $info.Path
            }
        }
    }
    $candidates = @('python.exe', 'python3.exe', "python3.$pythonMinor.exe",
        (Join-Path $env:LOCALAPPDATA "Programs\Python\Python3$pythonMinor\python.exe"),
        (Join-Path $env:ProgramFiles "Python3$pythonMinor\python.exe"))
    foreach ($candidate in $candidates) {
        if ($candidate -and ((Test-Command $candidate) -or (Test-Path -LiteralPath $candidate))) {
            $info = Get-PythonInfo $candidate
            if (Test-TargetPython $info) {
                return $info.Path
            }
        }
    }
    if (Test-Command 'uv') {
        $found = Invoke-Capture 'uv' @('python', 'find', '--no-project', "3.$pythonMinor")
        if ($found.Code -eq 0) {
            $info = Get-PythonInfo ($found.Output -split "`n" | Select-Object -Last 1).Trim()
            if (Test-TargetPython $info) {
                return $info.Path
            }
        }
    }
    return $null
}

function Initialize-Python {
    Write-Section "Python 3.$pythonMinor"
    $python = Find-Python
    if (-not $python -and -not $NoInstall) {
        if (Test-Command 'uv') {
            Write-Line 'STEP' "no Python 3.$pythonMinor found; installing it with uv"
            $installed = Invoke-Capture 'uv' @('python', 'install', "3.$pythonMinor")
            if ($installed.Code -ne 0) {
                Write-Tail $installed.Output 10
            }
            $python = Find-Python
        }
        if (-not $python -and (Test-Command 'winget')) {
            Write-Line 'STEP' "installing Python 3.$pythonMinor with winget (per user, no admin rights needed)"
            $installed = Invoke-Capture 'winget' @('install', '--id', "Python.Python.3.$pythonMinor", '--exact', '--scope', 'user',
                '--silent', '--accept-package-agreements', '--accept-source-agreements', '--disable-interactivity')
            if ($installed.Code -ne 0) {
                Write-Tail $installed.Output 10
            }
            Update-SessionPath
            $python = Find-Python
        }
    }
    if (-not $python) {
        Stop-Build "no Python 3.$pythonMinor found" "winget install --id Python.Python.3.$pythonMinor (or https://www.python.org/downloads/), then re-run"
    }
    Write-Line 'OK' "using $python"
    return $python
}

# -- 3. Build tools ------------------------------------------------------------
function Initialize-BuildTools([string]$BasePython) {
    Write-Section 'Build tools'
    if ($Clean -and (Test-Path -LiteralPath $toolsVenv)) {
        Write-Line 'STEP' 'removing the build-tools venv (-Clean)'
        Remove-Tree $toolsVenv
    }
    if (Test-Path -LiteralPath $toolsVenv) {
        # A venv whose base interpreter was uninstalled or upgraded no longer runs; rebuild it.
        if (-not (Test-TargetPython (Get-PythonInfo $toolsPython))) {
            Write-Line 'STEP' 'the build-tools venv is broken or not Python 3.13; rebuilding it'
            Remove-Tree $toolsVenv
        }
    }
    if (-not (Test-Path -LiteralPath $toolsVenv)) {
        Write-Line 'STEP' "creating $toolsVenv"
        New-Item -ItemType Directory -Force -Path $toolsHome | Out-Null
        $created = Invoke-Capture $BasePython @('-m', 'venv', $toolsVenv)
        if ($created.Code -ne 0 -or -not (Test-Path -LiteralPath $toolsPython)) {
            Write-Tail $created.Output
            Stop-Build 'could not create the build-tools venv' "Check that $BasePython has the venv module, or reinstall Python 3.$pythonMinor"
        }
    }
    $pip = Invoke-Capture $toolsPython @('-I', '-m', 'pip', '--version')
    if ($pip.Code -ne 0) {
        Write-Line 'STEP' 'pip is missing from the build-tools venv; restoring it with ensurepip'
        $ensure = Invoke-Capture $toolsPython @('-I', '-m', 'ensurepip', '--upgrade')
        if ($ensure.Code -ne 0) {
            Write-Tail $ensure.Output
            Stop-Build 'pip is not available in the build-tools venv' 'Re-run with -Clean'
        }
    }

    $requires = @((Invoke-Helper $BasePython @('requires', '--root', $repoRoot) 'could not read build-system.requires from pyproject.toml').requires)
    $packages = @('pip>=24', 'build>=1.2', 'packaging>=24') + $requires
    Write-Line 'STEP' "installing $($packages -join ', ')"
    # Without --upgrade pip never contacts the index once everything is satisfied, so re-runs work offline.
    $install = Invoke-Capture $toolsPython (@('-I', '-m', 'pip', 'install', '--quiet') + $packages)
    if ($install.Code -ne 0) {
        Write-Tail $install.Output
        Stop-Build 'could not install the build tools' 'Check network access to pypi.org (or your pip index), then re-run; -Clean rebuilds the venv'
    }
    $versions = Invoke-Capture $toolsPython @('-I', '-c', "import importlib.metadata as m; print(', '.join(f'{p} {m.version(p)}' for p in ('build', 'setuptools', 'setuptools-scm')))")
    Write-Line 'OK' "build tools ready ($($versions.Output.Trim()))"
}

# -- 4. Gates ------------------------------------------------------------------
function Invoke-Gates([string]$BasePython) {
    Write-Section 'Gates (lint, typecheck, unit tests)'
    $devInfo = if (Test-Path -LiteralPath $devVenvPython) { Get-PythonInfo $devVenvPython } else { $null }
    if ((Test-Path (Join-Path $repoRoot '.venv')) -and -not (Test-TargetPython $devInfo)) {
        Stop-Build '.venv exists but has no working Python 3.13' 'Run scripts\setup.ps1 -Recreate -SkipWsl, or build with -SkipTests'
    }
    if (-not $devInfo) {
        Write-Line 'STEP' 'creating .venv for the test run'
        $created = Invoke-Capture $BasePython @('-m', 'venv', (Join-Path $repoRoot '.venv'))
        if ($created.Code -ne 0) {
            Write-Tail $created.Output
            Stop-Build 'could not create .venv' 'Build with -SkipTests, or run scripts\setup.ps1 -SkipWsl'
        }
    }
    $hasNox = (Invoke-Capture $devVenvPython @('-I', '-c', 'import nox, pytest, ruff, pyright')).Code -eq 0
    if (-not $hasNox -or -not $devInfo) {
        if ($NoInstall) {
            Stop-Build '.venv lacks the dev tools and -NoInstall is set' 'Run scripts\setup.ps1 -SkipWsl, or build with -SkipTests'
        }
        Write-Line 'STEP' 'installing ".[dev]" into .venv (minutes on the first run: PySpark is a large download)'
        $install = Invoke-Capture $devVenvPython @('-I', '-m', 'pip', 'install', '--quiet', '-e', "$repoRoot[dev]")
        if ($install.Code -ne 0) {
            Write-Tail $install.Output
            Stop-Build 'pip install -e ".[dev]" failed' 'Fix the pip error above, or build with -SkipTests'
        }
    }
    foreach ($session in 'lint', 'typecheck', 'tests') {
        Write-Line 'STEP' "nox -s $session"
        $gate = Invoke-Capture $devVenvPython @('-m', 'nox', '-s', $session)
        if ($gate.Code -ne 0) {
            Write-Tail $gate.Output 40
            Stop-Build "nox -s $session failed; the wheel was not built" "Fix the failures (.venv\Scripts\python -m nox -s $session), or build with -SkipTests"
        }
        $summary = ''
        if ($gate.Output -match '(?m)^\s*=*\s*(\d+ passed[^=\r\n]*)') {
            $summary = " ($($Matches[1].Trim()))"
        }
        Write-Line 'OK' "nox -s $session passed$summary"
    }
}

# -- 5-6. Version and build ----------------------------------------------------
function Invoke-Build {
    Write-Section 'Version'
    $helperArgs = @('version', '--root', $repoRoot)
    if ($Version) {
        $helperArgs += @('--override', $Version)
    }
    $resolved = (Invoke-Helper $toolsPython $helperArgs 'could not determine the version').version[0]

    Write-Section 'Build'
    # setuptools reuses build\lib, so a module deleted from src would otherwise reappear in the wheel.
    foreach ($stale in @(Get-ChildItem -LiteralPath (Join-Path $repoRoot 'build') -Directory -ErrorAction SilentlyContinue |
            Where-Object { $_.Name -eq 'lib' -or $_.Name -like 'bdist.*' })) {
        Write-Line 'STEP' "removing stale setuptools output build\$($stale.Name)"
        Remove-Tree $stale.FullName
    }
    foreach ($stale in @(Get-ChildItem -LiteralPath (Join-Path $repoRoot 'src') -Directory -Filter '*.egg-info' -ErrorAction SilentlyContinue)) {
        Write-Line 'STEP' "removing stale metadata src\$($stale.Name)"
        Remove-Tree $stale.FullName
    }

    Write-Line 'STEP' "building fabric_utils $resolved"
    # setuptools-scm rewrites src\fabric_utils\_version.py during the build. Put the original back
    # afterwards so an editable .venv install keeps reporting its own version, not this build's.
    $versionFile = Join-Path $repoRoot 'src\fabric_utils\_version.py'
    $versionFileBefore = $null
    if (Test-Path -LiteralPath $versionFile) {
        $versionFileBefore = [IO.File]::ReadAllBytes($versionFile)
    }
    $env:SETUPTOOLS_SCM_PRETEND_VERSION_FOR_FABRIC_UTILS = $resolved
    Push-Location $repoRoot
    try {
        # --no-isolation uses the build-tools venv, which already satisfies build-system.requires,
        # so the build does not download setuptools again and works offline after the first run.
        $built = Invoke-Capture $toolsPython @('-I', '-m', 'build', '--wheel', '--no-isolation', '--outdir', $stage, $repoRoot)
    } finally {
        Pop-Location
        Remove-Item Env:SETUPTOOLS_SCM_PRETEND_VERSION_FOR_FABRIC_UTILS -ErrorAction SilentlyContinue
        if ($null -ne $versionFileBefore) {
            [IO.File]::WriteAllBytes($versionFile, $versionFileBefore)
        }
    }
    $wheels = @(Get-ChildItem -LiteralPath $stage -Filter '*.whl' -ErrorAction SilentlyContinue)
    if ($built.Code -ne 0 -or $wheels.Count -ne 1) {
        Write-Tail $built.Output 40
        Stop-Build 'python -m build --wheel failed' 'See the build output above; re-run with -Clean if the build tools look broken'
    }
    Write-Line 'OK' "built $($wheels[0].Name)"
    return [pscustomobject]@{ Version = $resolved; Wheel = $wheels[0] }
}

# -- 7. Verify -----------------------------------------------------------------
function Test-Wheel($Build, [string]$BasePython) {
    Write-Section 'Verify'
    [void](Invoke-Helper $toolsPython @('inspect', '--root', $repoRoot, '--wheel', $Build.Wheel.FullName, '--version', $Build.Version) 'the wheel failed its content checks')

    if ($SkipVerify) {
        Write-Line 'WARN' 'install check skipped (-SkipVerify); the wheel was not test-installed'
        return
    }
    $verifyVenv = Join-Path $work 'verify-venv'
    $verifyPython = Join-Path $verifyVenv 'Scripts\python.exe'
    Write-Line 'STEP' 'installing the wheel and its runtime dependencies into a clean venv'
    $created = Invoke-Capture $BasePython @('-m', 'venv', $verifyVenv)
    if ($created.Code -ne 0) {
        Write-Tail $created.Output
        Stop-Build 'could not create the verification venv'
    }
    $install = Invoke-Capture $verifyPython @('-I', '-m', 'pip', 'install', '--quiet', $Build.Wheel.FullName)
    if ($install.Code -ne 0) {
        Write-Tail $install.Output
        Stop-Build 'the wheel does not install with its dependencies' 'Check network access to pypi.org; use -SkipVerify to build offline'
    }
    $check = Invoke-Capture $verifyPython @('-I', '-m', 'pip', 'check')
    if ($check.Code -ne 0) {
        Write-Tail $check.Output
        Stop-Build 'pip check found conflicting dependencies after installing the wheel'
    }
    Write-Line 'OK' 'installs with its runtime dependencies; pip check is clean'
    Push-Location $work
    try {
        [void](Invoke-Helper $verifyPython @('smoke', '--root', $repoRoot, '--version', $Build.Version) 'the installed wheel failed its import checks')
    } finally {
        Pop-Location
    }
}

# -- 8. Publish ----------------------------------------------------------------
function Publish-Output($Build) {
    Write-Section 'Output'
    $testsZip = Join-Path $stage 'fabric_utils_tests.zip'
    $zip = Invoke-Capture $toolsPython @('-I', (Join-Path $repoRoot 'scripts\build_tests_zip.py'), '--root', $repoRoot, '--output', $testsZip)
    if ($zip.Code -ne 0) {
        Write-Tail $zip.Output
        Stop-Build 'could not build fabric_utils_tests.zip'
    }

    New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
    $previous = @(Get-ChildItem -LiteralPath $OutDir -File | Where-Object {
            $_.Name -like 'fabric_utils-*.whl' -or $_.Name -in 'fabric_utils_tests.zip', 'SHA256SUMS.txt' })
    foreach ($old in $previous) {
        try {
            Remove-Item -LiteralPath $old.FullName -Force
        } catch {
            Stop-Build "could not replace $($old.FullName): $_" 'Close whatever holds the file open, then re-run'
        }
    }
    $sums = foreach ($artifact in $Build.Wheel, (Get-Item -LiteralPath $testsZip)) {
        Copy-Item -LiteralPath $artifact.FullName -Destination $OutDir -Force
        $hash = (Get-FileHash -LiteralPath (Join-Path $OutDir $artifact.Name) -Algorithm SHA256).Hash.ToLowerInvariant()
        "$hash  $($artifact.Name)"
    }
    # LF line endings and no BOM, matching the release's sha256sum output on every PowerShell version.
    [IO.File]::WriteAllText((Join-Path $OutDir 'SHA256SUMS.txt'), (($sums -join "`n") + "`n"), [Text.UTF8Encoding]::new($false))
    if ($previous.Count) {
        Write-Line 'INFO' "replaced $($previous.Count) earlier build file(s) in $OutDir"
    }
    return (Join-Path $OutDir $Build.Wheel.Name)
}

# -- Run -----------------------------------------------------------------------
$script:savedEnvironment = [ordered]@{}
$script:gitHead = ''
$exitCode = 1
Write-Host 'fabric-utils wheel build' -ForegroundColor Cyan
try {
    New-Item -ItemType Directory -Force -Path $stage | Out-Null
    $helperPath = Join-Path $work 'fu_build_helper.py'
    [IO.File]::WriteAllText($helperPath, $helperSource.Replace("`r`n", "`n"), [Text.UTF8Encoding]::new($false))

    Initialize-Preflight
    $basePython = Initialize-Python
    Initialize-BuildTools $basePython
    if ($SkipTests) {
        Write-Section 'Gates (lint, typecheck, unit tests)'
        Write-Line 'WARN' 'skipped (-SkipTests); the code in this wheel was not tested'
    } else {
        Invoke-Gates $basePython
    }
    $build = Invoke-Build
    Test-Wheel $build $basePython
    $wheelPath = Publish-Output $build
    $wheelHash = (Get-FileHash -LiteralPath $wheelPath -Algorithm SHA256).Hash.ToLowerInvariant()
    $wheelSize = '{0:N0} KB' -f [math]::Ceiling((Get-Item -LiteralPath $wheelPath).Length / 1KB)

    Write-Section 'Done'
    Write-Host "  wheel    $wheelPath" -ForegroundColor Green
    Write-Host "  version  $($build.Version)$(if ($script:gitHead) { "  (git $($script:gitHead))" })"
    Write-Host "  size     $wheelSize"
    Write-Host "  sha256   $wheelHash"
    Write-Host "  also     fabric_utils_tests.zip and SHA256SUMS.txt in $OutDir"
    foreach ($warning in $warnings) {
        Write-Host "  warning  $warning" -ForegroundColor Yellow
    }
    Write-Host ''
    Write-Host '  Upload to a Fabric Environment:' -ForegroundColor Cyan
    Write-Host '    1. Open the Environment item (Runtime 2.0), Libraries > Custom libraries.'
    Write-Host '       Remove any older fabric_utils-*.whl there, then upload the wheel above.'
    Write-Host '    2. Publish the Environment and wait for publishing to finish.'
    Write-Host "    3. In a notebook attached to it: import fabric_utils; fabric_utils.__version__  ->  '$($build.Version)'"
    Write-Host '  Session-only alternative: add the wheel to the notebook Resources pane, then run'
    Write-Host "    %pip install builtin/$(Split-Path -Leaf $wheelPath)"
    $exitCode = 0
} catch {
    $fix = ''
    if ($_.Exception.Data.Contains('Fix')) {
        $fix = [string]$_.Exception.Data['Fix']
    }
    Write-Host ''
    Write-Line 'FAIL' $_.Exception.Message
    if ($fix) {
        Write-Host "         fix: $fix" -ForegroundColor DarkGray
    }
    if (-not $_.Exception.Data.Contains('Fix')) {
        # Not a Stop-Build: an unexpected error, so show where it happened.
        Write-Host $_.ScriptStackTrace -ForegroundColor DarkGray
    }
    Write-Host '  No wheel was written to the output folder.' -ForegroundColor Red
} finally {
    foreach ($name in $script:savedEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($name, $script:savedEnvironment[$name])
    }
    Remove-Item Env:SETUPTOOLS_SCM_PRETEND_VERSION_FOR_FABRIC_UTILS -ErrorAction SilentlyContinue
    Remove-Tree $work
}
exit $exitCode
