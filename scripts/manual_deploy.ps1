<#
.SYNOPSIS
    Sets up a Fabric workspace for fabric-utils with the Fabric CLI (fab) and deploys the local build to it.

.DESCRIPTION
    Each step creates what is missing and refreshes what exists, so the script is safe to re-run after every
    local build.

      1. Sign in      fab auth login (interactive, in the browser) to the tenant you choose; skipped when the CLI
                      is already signed in there
      2. Workspace    created on -Capacity when it does not exist (default name: fabric-utils). A workspace identity
                      is created when the workspace has none; it gets no workspace role and no access to data. That
                      needs the Admin role, so without it the script warns and carries on
      3. Environment  created when missing (default name: default). Its Spark compute is staged with Runtime 2.0,
                      the native execution engine (spark.native.enabled=true) and dynamic executor allocation
                      limited to 1-3 executors. The local wheel is imported as its custom library and the
                      Environment is published. fab import waits for the publish, then the script checks that the
                      published library list holds the wheel and the published Spark compute matches; when it
                      does not, it stages the settings again and publishes once more
      4. Lakehouse    schema-enabled (default name: storage); dist\fabric_utils_tests.zip is copied to
                      Files/python, where reference-notebooks\test-setup.ipynb reads it. The wheel is copied there
                      too, for Python notebooks: they cannot use an Environment, so walkthrough-python.ipynb
                      installs it from the lakehouse with %pip
      5. Variables    an empty Variable Library named variables, created when missing. An existing one is never changed;
                      scripts\manual_deploy_direct.ps1 fills it with the connection settings of the DIRECT database
      6. Notebooks    every reference-notebooks\*.ipynb, attached to the lakehouse (as default lakehouse) and to
                      the Environment; an existing notebook of the same name is overwritten. A Python notebook
                      (kernel_info.name is jupyter) is attached to the lakehouse only

    Publish mode. The wheel lands in the Environment's Full-mode custom libraries (observed in a workspace on
    2026-12-22). Full mode resolves dependencies, so the publish takes minutes, and each new notebook session spends
    1 to 3 minutes installing the snapshot. A script cannot choose Quick mode: neither the public Environment REST
    API nor fab 1.9 has a publish-mode setting. The only programmatic upload paths are the staging upload API and
    the Environment definition (Libraries/CustomLibraries), and fab api sends JSON bodies only. While you iterate on
    builds, a manual Quick-mode upload may be worth it until the tooling lets the script pick the mode; see
    "Quick mode by hand" in docs/delivery.md.

    The Environment's custom libraries are replaced on every run: fab import sends the whole definition, so a
    library added by hand is removed.

    The wheel and the tests ZIP come from dist\ (build them with scripts\build.ps1, or pass -Build). Install the
    CLI with pip install -e ".[dev,deploy]" or scripts\setup.ps1. scripts\deploy_workspace.py is the Python
    equivalent, with other default names.

.PARAMETER Workspace
    Workspace display name. Created when it does not exist. Default: fabric-utils.

.PARAMETER Environment
    Environment name. Created when it does not exist. Default: default.

.PARAMETER Lakehouse
    Lakehouse name: letters, digits and underscores, starting with a letter. Default: storage.

.PARAMETER Capacity
    Capacity name for a new workspace. Without it the CLI setting default_capacity is used. Ignored when the
    workspace exists.

.PARAMETER TenantId
    Tenant to sign in to (GUID or domain, for example contoso.onmicrosoft.com). Without it the CLI signs in to
    your home tenant. A GUID is compared with the current sign-in; a domain cannot be, so it signs in every run.

.PARAMETER Wheel
    Wheel to deploy. Default: the newest dist\fabric_utils-*.whl.

.PARAMETER TestsZip
    Tests archive to upload. Default: dist\fabric_utils_tests.zip.

.PARAMETER NotebookDir
    Folder of .ipynb files to import. Default: reference-notebooks.

.PARAMETER MinExecutors
    Minimum executors for dynamic allocation in the Environment. Default: 1.

.PARAMETER MaxExecutors
    Maximum executors for dynamic allocation. Default: 3. Fabric requires it to be below the pool's maximum node
    count, so a small capacity may reject a larger value.

.PARAMETER NoNativeEngine
    Leave the Environment's native execution engine setting as it is. By default the script sets the Spark property
    spark.native.enabled=true. The API has no field for the Acceleration checkbox in the portal, so that checkbox
    may stay clear even though the engine is on.

.PARAMETER NoWorkspaceIdentity
    Do not create a workspace identity. By default the script creates one, which adds a service principal and an app
    registration with the workspace's name to Microsoft Entra ID.

.PARAMETER Build
    Run scripts\build.ps1 -SkipTests first, so the wheel and the tests ZIP are fresh.

.PARAMETER ForceLogin
    Sign in again even when the CLI is already signed in.

.PARAMETER Fab
    Path of the fab executable. Default: the one in .venv, then fab on PATH.

.EXAMPLE
    .\scripts\manual_deploy.ps1 -Capacity mycapacity

    First run: signs in, creates workspace fabric-utils on mycapacity, and deploys dist\ to it.

.EXAMPLE
    .\scripts\manual_deploy.ps1 -Build -TenantId contoso.onmicrosoft.com -Workspace fabric-utils-test

    Builds, signs in to the contoso tenant and deploys to the existing workspace fabric-utils-test.
#>
# Below the help block: Get-Help finds a script's help only when nothing but comments precedes it.
#Requires -Version 7.2
[CmdletBinding()]
param(
    [string]$Workspace = 'fabric-utils',
    [string]$Environment = 'default',
    [string]$Lakehouse = 'storage',
    [string]$Capacity = '',
    [string]$TenantId = '',
    [string]$Wheel = '',
    [string]$TestsZip = '',
    [string]$NotebookDir = '',
    [ValidateRange(1, 1000)][int]$MinExecutors = 1,
    [ValidateRange(1, 1000)][int]$MaxExecutors = 3,
    [switch]$NoNativeEngine,
    [switch]$NoWorkspaceIdentity,
    [switch]$Build,
    [switch]$ForceLogin,
    [string]$Fab = ''
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
# fab writes progress to stderr; failures are detected from the exit code and the JSON envelope instead.
$PSNativeCommandUseErrorActionPreference = $false

$RuntimeVersion = '2.0'
# reference-notebooks/test-setup.ipynb reads /lakehouse/default/Files/python/fabric_utils_tests.zip, and
# walkthrough-python.ipynb installs the newest fabric_utils wheel it finds in the same folder.
$TestsFolder = 'Files/python'
# kernel_info.name of a Fabric Python notebook (no Spark). Such a notebook cannot use an Environment.
$PythonKernel = 'jupyter'
$TestsZipName = 'fabric_utils_tests.zip'
# The name fabric_utils.direct_interface looks for by default; scripts/manual_deploy_direct.ps1 fills the library.
$VariableLibrary = 'variables'
$RepoRoot = Split-Path -Parent $PSScriptRoot
$Dist = Join-Path $RepoRoot 'dist'
$PollSeconds = 15
$PublishedListAttempts = 8
$PublishTimeoutMinutes = 45
# The Environment API has no field for the Acceleration checkbox; Microsoft Learn names this Spark property as the
# other way to enable the native execution engine for an Environment.
$NativeEngineKey = 'spark.native.enabled'
# Staged with one PATCH. Spark properties are merged, so the Environment's other properties are kept.
$script:ComputeBody = @{
    runtimeVersion            = $RuntimeVersion
    dynamicExecutorAllocation = @{ enabled = $true; minExecutors = $MinExecutors; maxExecutors = $MaxExecutors }
}
if (-not $NoNativeEngine) { $script:ComputeBody.sparkProperties = @(@{ key = $NativeEngineKey; value = 'true' }) }
$script:ComputeSummary = "Runtime $RuntimeVersion, executors $MinExecutors-$MaxExecutors" +
    $(if ($NoNativeEngine) { '' } else { ', native execution engine on' })

function Write-Step([string]$Message) {
    Write-Host "[manual_deploy] $Message" -ForegroundColor Cyan
}

function Get-Field($Object, [string]$Name) {
    # Strict mode throws on a missing property; JSON from fab omits empty fields.
    if ($null -ne $Object -and $Object.PSObject.Properties[$Name]) { return $Object.$Name }
    return $null
}

function Invoke-Fab([string[]]$Arguments) {
    # Runs fab with JSON output and returns the envelope's result object; throws when the command fails.
    $stdout = & $script:FabExe @Arguments --output_format json
    $exitCode = $LASTEXITCODE
    $text = ($stdout | Out-String).Trim()
    $envelope = $null
    $start = $text.IndexOf('{')
    $end = $text.LastIndexOf('}')
    if ($start -ge 0 -and $end -gt $start) {
        try { $envelope = $text.Substring($start, $end - $start + 1) | ConvertFrom-Json -Depth 100 } catch { $envelope = $null }
    }
    $result = Get-Field $envelope 'result'
    if ($exitCode -ne 0 -or (Get-Field $envelope 'status') -eq 'Failure') {
        $detail = Get-Field $result 'message'
        if (-not $detail) { $detail = if ($text) { $text } else { 'no output' } }
        $code = Get-Field $result 'error_code'
        $codeText = if ($code) { " [$code]" } else { '' }
        throw "fab $($Arguments -join ' ') failed$codeText (exit $exitCode): $detail"
    }
    return $result
}

function Test-FabPath([string]$Path) {
    return ([string](Get-Field (Invoke-Fab @('exists', $Path)) 'message')).Trim() -ieq 'true'
}

function Get-FabId([string]$Path) {
    $data = @(Get-Field (Invoke-Fab @('get', $Path, '-q', 'id')) 'data')
    if ($data.Count -eq 0 -or $data[0] -isnot [string]) { throw "fab get $Path -q id returned no id" }
    return $data[0]
}

function Invoke-FabApi([string]$Endpoint, [string]$Method = 'get', [hashtable]$Body = $null, [bool]$Ga = $true) {
    # beta=False selects the GA contract of the Environment API. It goes through -P because fab api drops a
    # query string written into the endpoint.
    $arguments = @('api', '-X', $Method, $Endpoint)
    if ($Ga) { $arguments += @('-P', 'beta=False') }
    if ($null -ne $Body) {
        # fab api reads a .json path as the body, which avoids quoting JSON on a native command line.
        $bodyFile = Join-Path $script:Stage "body-$([guid]::NewGuid().ToString('N')).json"
        $Body | ConvertTo-Json -Depth 20 -Compress | Set-Content -LiteralPath $bodyFile -Encoding utf8NoBOM
        $arguments += @('-i', $bodyFile)
    }
    $data = @(Get-Field (Invoke-Fab $arguments) 'data')
    $response = if ($data.Count -gt 0) { $data[0] } else { $null }
    $status = Get-Field $response 'status_code'
    if (-not $status) { $status = 200 }
    if ([int]$status -ge 400) {
        $text = (Get-Field $response 'text') | ConvertTo-Json -Depth 10 -Compress
        throw "$($Method.ToUpper()) $Endpoint returned HTTP $($status): $text"
    }
    return Get-Field $response 'text'
}

function Get-AuthStatus {
    try {
        $data = @(Get-Field (Invoke-Fab @('auth', 'status')) 'data')
    } catch {
        $data = @()
    }
    $status = if ($data.Count -gt 0) { $data[0] } else { $null }
    return [pscustomobject]@{
        LoggedIn = (Get-Field $status 'logged_in') -eq $true
        Account  = [string](Get-Field $status 'account')
        TenantId = [string](Get-Field $status 'tenant_id')
    }
}

function Get-SparkComputeDrift($Compute) {
    # Lists each Spark compute setting in $Compute that differs from what this script sets; empty when none does.
    $drift = @()
    $runtime = [string](Get-Field $Compute 'runtimeVersion')
    if ($runtime -ne $RuntimeVersion) { $drift += "Runtime $(if ($runtime) { $runtime } else { 'unset' })" }
    $allocation = Get-Field $Compute 'dynamicExecutorAllocation'
    $enabled = (Get-Field $allocation 'enabled') -eq $true
    $min = [int](Get-Field $allocation 'minExecutors')
    $max = [int](Get-Field $allocation 'maxExecutors')
    if (-not $enabled -or $min -ne $MinExecutors -or $max -ne $MaxExecutors) {
        $drift += "executors $min-$max ($(if ($enabled) { 'dynamic' } else { 'dynamic allocation off' }))"
    }
    if (-not $NoNativeEngine) {
        $native = @(Get-Field $Compute 'sparkProperties') |
            Where-Object { (Get-Field $_ 'key') -eq $NativeEngineKey } |
            ForEach-Object { [string](Get-Field $_ 'value') } | Select-Object -First 1
        if ($native -ne 'true') { $drift += "$NativeEngineKey=$(if ($native) { $native } else { 'unset' })" }
    }
    return $drift
}

function Wait-EnvironmentPublish([string]$EnvApi) {
    $deadline = (Get-Date).AddMinutes($PublishTimeoutMinutes)
    while ($true) {
        # The item GET is not part of the Environment API's beta/GA split, so no beta parameter.
        $details = Get-Field (Get-Field (Invoke-FabApi $EnvApi -Ga $false) 'properties') 'publishDetails'
        $state = ([string](Get-Field $details 'state')).ToLowerInvariant()
        if ($state -eq 'success') { return }
        if ($state -in @('failed', 'cancelled')) {
            throw "Environment publish $state; open the Environment in Fabric for the publish log"
        }
        if ((Get-Date) -ge $deadline) {
            throw "the Environment publish did not finish within $PublishTimeoutMinutes minutes (state: $state)"
        }
        Write-Step "waiting for the Environment publish (state: $(if ($state) { $state } else { 'unknown' }))"
        Start-Sleep -Seconds $PollSeconds
    }
}

function ConvertTo-JsonNode($Value) {
    # The comma keeps PowerShell from unrolling the JsonObject (an enumerable of key/value pairs) on return.
    return , [System.Text.Json.Nodes.JsonNode]::Parse(($Value | ConvertTo-Json -Depth 20 -Compress))
}

$exitCode = 0
$originalEncoding = [Console]::OutputEncoding
$script:Stage = Join-Path ([IO.Path]::GetTempPath()) "fabric-utils-deploy-$([guid]::NewGuid().ToString('N'))"
try {
    # fab prints arrows and check marks; UTF-8 on both sides keeps them from breaking the captured JSON.
    $env:PYTHONUTF8 = '1'
    $env:PYTHONIOENCODING = 'utf-8'
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
    New-Item -ItemType Directory -Path $script:Stage | Out-Null

    # ── Inputs ─────────────────────────────────────────────────────────────
    foreach ($name in @(@('-Workspace', $Workspace), @('-Environment', $Environment))) {
        if ([string]::IsNullOrWhiteSpace($name[1]) -or $name[1] -match '[/\\]') {
            throw "$($name[0]) '$($name[1])' must be a non-empty name without slashes"
        }
    }
    if ($MinExecutors -gt $MaxExecutors) {
        throw "-MinExecutors $MinExecutors is greater than -MaxExecutors $MaxExecutors"
    }
    if ($Lakehouse -cnotmatch '^[A-Za-z][A-Za-z0-9_]*$') {
        throw "-Lakehouse '$Lakehouse' may hold letters, digits and underscores only, starting with a letter"
    }

    if ($Build) {
        Write-Step 'building the wheel and the tests ZIP with scripts\build.ps1 -SkipTests'
        & (Join-Path $PSScriptRoot 'build.ps1') -SkipTests
        if ($LASTEXITCODE -ne 0) { throw "scripts\build.ps1 failed with exit code $LASTEXITCODE" }
    }

    $wheelFile = if ($Wheel) {
        Get-Item -LiteralPath $Wheel -ErrorAction SilentlyContinue
    } else {
        Get-ChildItem -Path $Dist -Filter 'fabric_utils-*.whl' -File -ErrorAction SilentlyContinue |
            Sort-Object LastWriteTime | Select-Object -Last 1
    }
    if (-not $wheelFile -or $wheelFile.Extension -ne '.whl') {
        throw "no wheel found ($(if ($Wheel) { $Wheel } else { "$Dist\fabric_utils-*.whl" })); run scripts\build.ps1 or pass -Build"
    }
    $zipPath = if ($TestsZip) { $TestsZip } else { Join-Path $Dist $TestsZipName }
    $zipFile = Get-Item -LiteralPath $zipPath -ErrorAction SilentlyContinue
    if (-not $zipFile) { throw "tests ZIP not found: $zipPath; run scripts\build.ps1 or pass -Build" }
    if ($zipFile.LastWriteTime -lt $wheelFile.LastWriteTime.AddHours(-1)) {
        Write-Warning "$($zipFile.Name) is more than an hour older than $($wheelFile.Name); it may be from another build"
    }
    $notebookRoot = if ($NotebookDir) { $NotebookDir } else { Join-Path $RepoRoot 'reference-notebooks' }
    $notebooks = @(Get-ChildItem -Path $notebookRoot -Filter '*.ipynb' -File -ErrorAction SilentlyContinue | Sort-Object Name)
    if ($notebooks.Count -eq 0) { throw "no .ipynb files in $notebookRoot" }

    $venvFab = if ($IsWindows) { Join-Path $RepoRoot '.venv\Scripts\fab.exe' } else { Join-Path $RepoRoot '.venv/bin/fab' }
    $script:FabExe = if ($Fab) {
        if (-not (Test-Path -LiteralPath $Fab -PathType Leaf)) { throw "-Fab $Fab does not exist" }
        $Fab
    } elseif (Test-Path -LiteralPath $venvFab -PathType Leaf) {
        $venvFab
    } else {
        $onPath = Get-Command fab -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
        if (-not $onPath) {
            throw 'the Fabric CLI (fab) is not installed; run pip install -e ".[dev,deploy]" or scripts\setup.ps1'
        }
        $onPath.Source
    }

    # ── 1. Sign in ─────────────────────────────────────────────────────────
    $auth = Get-AuthStatus
    $tenantGuid = [guid]::Empty
    $tenantIsGuid = $TenantId -and [guid]::TryParse($TenantId, [ref]$tenantGuid)
    $wrongTenant = $tenantIsGuid -and $auth.LoggedIn -and $auth.TenantId -ne $tenantGuid.ToString()
    if ($ForceLogin -or -not $auth.LoggedIn -or $wrongTenant -or ($TenantId -and -not $tenantIsGuid)) {
        if ($wrongTenant) { Write-Step "signed in to tenant $($auth.TenantId), not $TenantId; signing in again" }
        $login = @('auth', 'login')
        if ($TenantId) { $login += @('-t', $TenantId) }
        Write-Step 'starting fab auth login: choose "Interactive with a web browser" and sign in'
        # No capture: the login flow prompts on the terminal and opens a browser.
        & $script:FabExe @login
        if ($LASTEXITCODE -ne 0) { throw "fab auth login failed with exit code $LASTEXITCODE" }
        $auth = Get-AuthStatus
        if (-not $auth.LoggedIn) { throw 'not signed in to Fabric after fab auth login' }
        if ($tenantIsGuid -and $auth.TenantId -ne $tenantGuid.ToString()) {
            throw "signed in to tenant $($auth.TenantId), not $TenantId"
        }
    }
    Write-Step "signed in as $($auth.Account) (tenant $($auth.TenantId)); deploying $($wheelFile.Name)"

    # ── 2. Workspace ───────────────────────────────────────────────────────
    $wsPath = "$Workspace.Workspace"
    if (Test-FabPath $wsPath) {
        Write-Step "workspace $Workspace exists"
        if ($Capacity) { Write-Step "-Capacity $Capacity is ignored: it applies only when the workspace is created" }
    } else {
        $mkdir = @('mkdir', $wsPath)
        if ($Capacity) {
            $mkdir += @('-P', "capacityname=$Capacity")
        } elseif (-not (@(Get-Field (Invoke-Fab @('config', 'get', 'default_capacity')) 'data') -join '')) {
            $capacities = try {
                @(Get-Field (Invoke-Fab @('ls', '.capacities')) 'data') | ForEach-Object { Get-Field $_ 'name' }
            } catch { @() }
            $list = if ($capacities) { ($capacities | Sort-Object) -join ', ' } else { 'none visible to this account' }
            throw "workspace $Workspace does not exist and no capacity was given; pass -Capacity <name> (capacities: $list)"
        }
        Write-Step "creating workspace $Workspace"
        Invoke-Fab $mkdir | Out-Null
    }
    $wsId = Get-FabId $wsPath

    # Nothing below uses the identity, so a failure (for example no Admin role) does not stop the deploy.
    $identity = 'not created (-NoWorkspaceIdentity)'
    if (-not $NoWorkspaceIdentity) {
        try {
            $current = Get-Field (Invoke-FabApi "workspaces/$wsId" -Ga $false) 'workspaceIdentity'
            if ($current) {
                Write-Step 'workspace identity exists'
            } else {
                Write-Step 'creating the workspace identity'
                # Fabric names the identity after the workspace and ignores the name in the path.
                Invoke-Fab @('mkdir', "$wsPath/.managedidentities/$Workspace.ManagedIdentity") | Out-Null
                $current = Get-Field (Invoke-FabApi "workspaces/$wsId" -Ga $false) 'workspaceIdentity'
            }
            $identity = "$Workspace (application id $(Get-Field $current 'applicationId'))"
        } catch {
            Write-Warning "no workspace identity: $($_.Exception.Message). Creating one needs the Admin role in the workspace"
            $identity = 'not created, see the warning above'
        }
    }

    # ── 3. Environment ─────────────────────────────────────────────────────
    $envPath = "$wsPath/$Environment.Environment"
    if (-not (Test-FabPath $envPath)) {
        Write-Step "creating Environment $Environment"
        Invoke-Fab @('mkdir', $envPath) | Out-Null
    }
    $envId = Get-FabId $envPath
    $envApi = "workspaces/$wsId/environments/$envId"

    $stagedDrift = @(Get-SparkComputeDrift (Invoke-FabApi "$envApi/staging/sparkcompute"))
    if ($stagedDrift.Count -gt 0) {
        Write-Step "staging Spark compute in Environment $Environment ($script:ComputeSummary); was: $($stagedDrift -join ', ')"
        Invoke-FabApi "$envApi/staging/sparkcompute" 'patch' $script:ComputeBody | Out-Null
    }

    $definition = Join-Path $script:Stage "environment\$Environment.Environment"
    $libraries = Join-Path $definition 'Libraries\CustomLibraries'
    New-Item -ItemType Directory -Path $libraries -Force | Out-Null
    Copy-Item -LiteralPath $wheelFile.FullName -Destination $libraries
    Write-Step "uploading $($wheelFile.Name) to Environment $Environment and publishing; this takes minutes"
    # fab import updates the definition, publishes the Environment and waits for the publish to finish.
    Invoke-Fab @('import', $envPath, '-i', $definition, '-f') | Out-Null

    # Read the published state rather than trusting the exit code. The list can lag the publish briefly.
    $published = @()
    for ($attempt = 1; $attempt -le $PublishedListAttempts; $attempt++) {
        try {
            $page = Invoke-FabApi "$envApi/libraries"
            $published = @(Get-Field $page 'libraries' | ForEach-Object { [string](Get-Field $_ 'name') })
        } catch {
            $published = @()
        }
        if ($published -contains $wheelFile.Name) { break }
        if ($attempt -lt $PublishedListAttempts) {
            Write-Step "waiting for the published library list ($attempt/$PublishedListAttempts)"
            Start-Sleep -Seconds $PollSeconds
        }
    }
    if ($published -notcontains $wheelFile.Name) {
        $seen = if ($published) { $published -join ', ' } else { 'none' }
        throw "the published Environment does not list $($wheelFile.Name) (published: $seen); open it in Fabric for the publish log"
    }
    $publishedDrift = @(Get-SparkComputeDrift (Invoke-FabApi "$envApi/sparkcompute"))
    if ($publishedDrift.Count -gt 0) {
        # Whether fab import keeps Spark compute staged before it is not verified; set it again and publish.
        Write-Step "published Spark compute differs ($($publishedDrift -join ', ')); staging it again and publishing"
        Invoke-FabApi "$envApi/staging/sparkcompute" 'patch' $script:ComputeBody | Out-Null
        Invoke-FabApi "$envApi/staging/publish" 'post' | Out-Null
        Wait-EnvironmentPublish $envApi
        $publishedDrift = @(Get-SparkComputeDrift (Invoke-FabApi "$envApi/sparkcompute"))
        if ($publishedDrift.Count -gt 0) {
            throw "the published Environment has $($publishedDrift -join ', '), not $script:ComputeSummary; open its Spark compute page in Fabric"
        }
    }
    Write-Step "Environment $Environment published with $($wheelFile.Name) ($script:ComputeSummary)"

    # ── 4. Lakehouse and tests ZIP ─────────────────────────────────────────
    $lhPath = "$wsPath/$Lakehouse.Lakehouse"
    if (Test-FabPath $lhPath) {
        Write-Step "lakehouse $Lakehouse exists"
    } else {
        Write-Step "creating schema-enabled lakehouse $Lakehouse"
        Invoke-Fab @('mkdir', $lhPath, '-P', 'enableSchemas=true') | Out-Null
    }
    $lhId = Get-FabId $lhPath
    $testsPath = "$lhPath/$TestsFolder"
    if (-not (Test-FabPath $testsPath)) { Invoke-Fab @('mkdir', $testsPath) | Out-Null }
    Write-Step "uploading $($zipFile.Name) ($($zipFile.Length) bytes) to $Lakehouse/$TestsFolder"
    Invoke-Fab @('cp', $zipFile.FullName, "$testsPath/$TestsZipName", '-f') | Out-Null
    # Wheels of earlier versions stay in the folder; walkthrough-python.ipynb takes the newest file.
    Write-Step "uploading $($wheelFile.Name) to $Lakehouse/$TestsFolder for Python notebooks"
    Invoke-Fab @('cp', $wheelFile.FullName, "$testsPath/$($wheelFile.Name)", '-f') | Out-Null

    # ── 5. Variable Library ────────────────────────────────────────────────
    $varPath = "$wsPath/$VariableLibrary.VariableLibrary"
    if (Test-FabPath $varPath) {
        Write-Step "Variable Library $VariableLibrary exists; leaving its variables as they are"
    } else {
        Write-Step "creating Variable Library $VariableLibrary"
        Invoke-Fab @('mkdir', $varPath) | Out-Null
    }
    $varId = Get-FabId $varPath

    # ── 6. Notebooks ───────────────────────────────────────────────────────
    # System.Text.Json edits only the metadata. A ConvertFrom-Json round trip would rewrite dates in outputs.
    $jsonOptions = [System.Text.Json.JsonSerializerOptions]::new()
    $jsonOptions.WriteIndented = $true
    $jsonOptions.Encoder = [System.Text.Encodings.Web.JavaScriptEncoder]::UnsafeRelaxedJsonEscaping
    $lakehouseDependency = @{
        default_lakehouse              = $lhId
        default_lakehouse_name         = $Lakehouse
        default_lakehouse_workspace_id = $wsId
        known_lakehouses               = @(@{ id = $lhId })
    }
    $environmentDependency = @{ environmentId = $envId; workspaceId = $wsId }
    $imported = @()
    foreach ($notebook in $notebooks) {
        $doc = [System.Text.Json.Nodes.JsonNode]::Parse((Get-Content -LiteralPath $notebook.FullName -Raw -Encoding utf8))
        $metadata = $doc['metadata']
        if ($null -eq $metadata) {
            $metadata = [System.Text.Json.Nodes.JsonObject]::new()
            $doc['metadata'] = $metadata
        }
        if ($null -eq $metadata['kernel_info']) { $metadata['kernel_info'] = ConvertTo-JsonNode @{ name = 'synapse_pyspark' } }
        if ($null -eq $metadata['kernelspec']) {
            $metadata['kernelspec'] = ConvertTo-JsonNode @{
                display_name = 'Synapse PySpark'; language = 'Python'; name = 'synapse_pyspark'
            }
        }
        $dependencies = $metadata['dependencies']
        if ($null -eq $dependencies) {
            $dependencies = [System.Text.Json.Nodes.JsonObject]::new()
            $metadata['dependencies'] = $dependencies
        }
        $dependencies['lakehouse'] = ConvertTo-JsonNode $lakehouseDependency
        if ("$($metadata['kernel_info']['name'])" -eq $PythonKernel) {
            $dependencies.Remove('environment') | Out-Null
        } else {
            $dependencies['environment'] = ConvertTo-JsonNode $environmentDependency
        }

        $folder = Join-Path $script:Stage "notebooks\$($notebook.BaseName).Notebook"
        New-Item -ItemType Directory -Path $folder -Force | Out-Null
        [IO.File]::WriteAllText(
            (Join-Path $folder 'notebook-content.ipynb'),
            $doc.ToJsonString($jsonOptions) + "`n",
            [System.Text.UTF8Encoding]::new($false)
        )
        Write-Step "importing notebook $($notebook.BaseName)"
        Invoke-Fab @('import', "$wsPath/$($notebook.BaseName).Notebook", '-i', $folder, '--format', '.ipynb', '-f') | Out-Null
        $imported += $notebook.BaseName
    }

    Write-Step 'done'
    [pscustomobject]@{
        Workspace   = "$Workspace ($wsId)"
        Identity    = $identity
        Environment = "$Environment ($envId): $script:ComputeSummary; wheel in Full mode"
        Wheel       = $wheelFile.Name
        Lakehouse   = "$Lakehouse ($lhId)"
        TestsZip    = "$Lakehouse/$TestsFolder/$TestsZipName"
        WheelFile   = "$Lakehouse/$TestsFolder/$($wheelFile.Name)"
        Variables   = "$VariableLibrary ($varId)"
        Notebooks   = $imported -join ', '
    } | Format-List | Out-Host
    Write-Step 'the wheel is published in Full mode; to iterate faster, see "Quick mode by hand" in docs/delivery.md'
} catch {
    Write-Host "error: $($_.Exception.Message)" -ForegroundColor Red
    $exitCode = 1
} finally {
    [Console]::OutputEncoding = $originalEncoding
    Remove-Item -LiteralPath $script:Stage -Recurse -Force -ErrorAction SilentlyContinue
}
exit $exitCode
