<#
.SYNOPSIS
    Deploys the latest DIRECT release to a SQL database in a Fabric workspace and points the notebooks at it.

.DESCRIPTION
    DIRECT (https://github.com/data-engine-thinking/DIRECT) is the orchestration database that
    fabric_utils.direct_interface talks to. The script is safe to re-run: it creates the database when it is missing
    and otherwise upgrades it in place.

      1. Sign in      fab auth login (interactive, in the browser); skipped when the CLI is already signed in to
                      the tenant you choose
      2. Workspace    must exist; scripts\manual_deploy.ps1 creates it
      3. Download     Direct_Framework.dacpac and the master.dacpac it references, from the latest GitHub release,
                      checked against the SHA-256 digests that GitHub publishes
      4. Database     a SQL database item (default name: direct), created when missing with the collation of the
                      dacpac. DIRECT is case-sensitive and a collation cannot be changed after creation
      5. Publish      SqlPackage publishes the dacpac. It stops on possible data loss and never drops objects that
                      are not in the dacpac
      6. Variables    the Variable Library variables, created when missing, gets the settings that direct_interface
                      reads, in its default value set. direct_control_server and direct_control_database are set on
                      every run. direct_control_auth_mode, _authority_host, _login_timeout, _query_timeout,
                      _retry_attempts and _allow_interactive are added when missing, so a value you changed is kept,
                      as are variables and value sets of your own

    Afterwards the notebook walkthrough-direct-interface runs without further configuration for the account that
    deployed the database. Other accounts need access to the database first.

    SqlPackage signs in to the database by itself, because fab does not hand out its token. By default that opens a
    second browser sign-in; use -Authentication Default to reuse an Azure CLI sign-in (az login) instead.

    Needs the Fabric CLI (scripts\setup.ps1, or uv sync --group deploy) and SqlPackage
    (dotnet tool install --global Microsoft.SqlPackage).

.PARAMETER Workspace
    Display name of an existing workspace. Default: fabric-utils.

.PARAMETER Database
    Name of the SQL database item. Created when it does not exist. Default: direct.

.PARAMETER Release
    DIRECT release tag to deploy, for example v2.2.3. Default: the latest release.

.PARAMETER TenantId
    Tenant to sign in to (GUID or domain, for example contoso.onmicrosoft.com). Without it the CLI signs in to
    your home tenant. A GUID is compared with the current sign-in; a domain cannot be, so it signs in every run.

.PARAMETER ForceLogin
    Sign in again even when the CLI is already signed in.

.PARAMETER Authentication
    How SqlPackage signs in to the database. Interactive (default) opens a browser. Default uses the Azure
    credential chain: environment variables, managed identity, az login.

.PARAMETER Fab
    Path of the fab executable. Default: the one in .venv, then fab on PATH.

.PARAMETER SqlPackage
    Path of the sqlpackage executable. Default: sqlpackage on PATH, then the .NET global tools folder.

.EXAMPLE
    .\scripts\manual_deploy_direct.ps1

    Deploys the latest DIRECT release to the database direct in workspace fabric-utils and stores its connection
    settings in the Variable Library variables.

.EXAMPLE
    .\scripts\manual_deploy_direct.ps1 -Workspace fabric-utils-test -Release v2.2.3 -Authentication Default

    Deploys DIRECT 2.2.3 to another workspace; SqlPackage reuses the az login session.
#>
# Below the help block: Get-Help finds a script's help only when nothing but comments precedes it.
#Requires -Version 7.2
[CmdletBinding()]
param(
    [string]$Workspace = 'fabric-utils',
    [string]$Database = 'direct',
    [string]$Release = '',
    [string]$TenantId = '',
    [switch]$ForceLogin,
    [ValidateSet('Interactive', 'Default')][string]$Authentication = 'Interactive',
    [string]$Fab = '',
    [string]$SqlPackage = ''
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
# fab writes progress to stderr; failures are detected from the exit code and the JSON envelope instead.
$PSNativeCommandUseErrorActionPreference = $false

$ReleasesApi = 'https://api.github.com/repos/data-engine-thinking/DIRECT/releases'
$DacpacName = 'Direct_Framework.dacpac'
# The framework dacpac references master.dacpac by file name; SqlPackage looks for it in the same folder.
$AssetNames = @($DacpacName, 'master.dacpac')
$RepoRoot = Split-Path -Parent $PSScriptRoot
$PollSeconds = 10
$EndpointAttempts = 30
# The name fabric_utils.direct_interface looks for by default; scripts/manual_deploy.ps1 creates the library empty.
$VariableLibrary = 'variables'
$VariableSchemas = 'https://developer.microsoft.com/json-schemas/fabric/item/variableLibrary/definition'

function Write-Step([string]$Message) {
    Write-Host "[manual_deploy_direct] $Message" -ForegroundColor Cyan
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

function Get-FabApi([string]$Endpoint) {
    $data = @(Get-Field (Invoke-Fab @('api', '-X', 'get', $Endpoint)) 'data')
    $response = if ($data.Count -gt 0) { $data[0] } else { $null }
    $status = Get-Field $response 'status_code'
    if ($status -and [int]$status -ge 400) {
        $text = (Get-Field $response 'text') | ConvertTo-Json -Depth 10 -Compress
        throw "GET $Endpoint returned HTTP $($status): $text"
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

function Resolve-Tool([string]$Given, [string]$Parameter, [string]$Name, [string[]]$Candidates, [switch]$PathFirst, [string]$Hint) {
    if ($Given) {
        if (-not (Test-Path -LiteralPath $Given -PathType Leaf)) { throw "$Parameter $Given does not exist" }
        return (Resolve-Path -LiteralPath $Given).Path
    }
    $onPath = Get-Command $Name -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($PathFirst -and $onPath) { return $onPath.Source }
    $found = $Candidates | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
    if ($found) { return $found }
    if ($onPath) { return $onPath.Source }
    throw $Hint
}

function Get-DacpacCollation([string]$Path) {
    # A dacpac is a ZIP; the database options in model.xml hold the collation the project was built with.
    $zip = [IO.Compression.ZipFile]::OpenRead($Path)
    try {
        $entry = $zip.GetEntry('model.xml')
        if (-not $entry) { throw "$(Split-Path -Leaf $Path) holds no model.xml" }
        $reader = [IO.StreamReader]::new($entry.Open())
        try { $model = [xml]$reader.ReadToEnd() } finally { $reader.Dispose() }
    } finally {
        $zip.Dispose()
    }
    $node = $model.SelectSingleNode(
        "//*[local-name()='Element'][@Type='SqlDatabaseOptions']/*[local-name()='Property'][@Name='Collation']")
    if (-not $node) { throw "$(Split-Path -Leaf $Path) does not state a database collation" }
    return $node.GetAttribute('Value')
}

function Write-JsonNode([string]$Path, $Node) {
    $options = [System.Text.Json.JsonSerializerOptions]::new()
    $options.WriteIndented = $true
    [IO.File]::WriteAllText($Path, $Node.ToJsonString($options) + "`n", [System.Text.UTF8Encoding]::new($false))
}

function Update-LibraryDefinition([string]$Folder, [object[]]$Settings) {
    # Merges $Settings into the default value set (variables.json) of a Variable Library definition folder.
    # System.Text.Json leaves the other variables untouched; ConvertFrom-Json would rewrite DateTime values.
    $variablesFile = Join-Path $Folder 'variables.json'
    $text = if (Test-Path -LiteralPath $variablesFile) { [IO.File]::ReadAllText($variablesFile) } else { '' }
    if ([string]::IsNullOrWhiteSpace($text)) { $text = "{`"`$schema`": `"$VariableSchemas/variables/1.0.0/schema.json`"}" }
    $doc = [System.Text.Json.Nodes.JsonNode]::Parse($text)
    if ($null -eq $doc['variables']) { $doc['variables'] = [System.Text.Json.Nodes.JsonArray]::new() }
    $variables = $doc['variables']
    foreach ($setting in $Settings) {
        $index = -1
        for ($i = 0; $i -lt $variables.Count; $i++) {
            # Variable names are unique regardless of case in Fabric, and so is -eq.
            if ([string]$variables[$i]['name'] -eq $setting.Name) { $index = $i; break }
        }
        if ($index -ge 0 -and -not $setting.Always) { continue }
        $variable = [System.Text.Json.Nodes.JsonNode]::Parse(([ordered]@{
                    name = $setting.Name; note = $setting.Note; type = $setting.Type; value = $setting.Value
                } | ConvertTo-Json -Compress))
        if ($index -ge 0) { $variables[$index] = $variable } else { $variables.Add($variable) }
    }
    Write-JsonNode $variablesFile $doc

    $settingsFile = Join-Path $Folder 'settings.json'
    if (-not (Test-Path -LiteralPath $settingsFile) -or [string]::IsNullOrWhiteSpace([IO.File]::ReadAllText($settingsFile))) {
        Write-JsonNode $settingsFile ([System.Text.Json.Nodes.JsonNode]::Parse(
                "{`"`$schema`": `"$VariableSchemas/settings/1.0.0/schema.json`", `"valueSetsOrder`": []}"))
    }

    # An active value set of the user's own wins over the default one, so say when it hides the new values.
    $always = @($Settings | Where-Object Always | ForEach-Object Name)
    foreach ($file in @(Get-ChildItem -Path (Join-Path $Folder 'valueSets') -Filter '*.json' -File -ErrorAction SilentlyContinue)) {
        $overrides = [System.Text.Json.Nodes.JsonNode]::Parse([IO.File]::ReadAllText($file.FullName))['variableOverrides']
        for ($i = 0; $null -ne $overrides -and $i -lt $overrides.Count; $i++) {
            $name = [string]$overrides[$i]['name']
            if ($always -contains $name) {
                Write-Warning "value set $($file.BaseName) overrides $name; notebooks use that value while the set is active"
            }
        }
    }
}

$exitCode = 0
$originalEncoding = [Console]::OutputEncoding
$stage = Join-Path ([IO.Path]::GetTempPath()) "fabric-utils-direct-$([guid]::NewGuid().ToString('N'))"
try {
    # fab prints arrows and check marks; UTF-8 on both sides keeps them from breaking the captured JSON.
    $env:PYTHONUTF8 = '1'
    $env:PYTHONIOENCODING = 'utf-8'
    [Console]::OutputEncoding = [System.Text.Encoding]::UTF8
    New-Item -ItemType Directory -Path $stage | Out-Null

    # ── Inputs ─────────────────────────────────────────────────────────────
    foreach ($name in @(@('-Workspace', $Workspace), @('-Database', $Database))) {
        if ([string]::IsNullOrWhiteSpace($name[1]) -or $name[1] -match '[/\\]') {
            throw "$($name[0]) '$($name[1])' must be a non-empty name without slashes"
        }
    }
    $venvFab = if ($IsWindows) { Join-Path $RepoRoot '.venv\Scripts\fab.exe' } else { Join-Path $RepoRoot '.venv/bin/fab' }
    $script:FabExe = Resolve-Tool $Fab '-Fab' 'fab' @($venvFab) `
        -Hint 'the Fabric CLI (fab) is not installed; run scripts\setup.ps1 or uv sync --group deploy'
    $dotnetTools = Join-Path $HOME '.dotnet' 'tools'
    $sqlPackageExe = Resolve-Tool $SqlPackage '-SqlPackage' 'sqlpackage' `
        @((Join-Path $dotnetTools 'sqlpackage.exe'), (Join-Path $dotnetTools 'sqlpackage')) -PathFirst `
        -Hint 'SqlPackage is not installed; run dotnet tool install --global Microsoft.SqlPackage'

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
    Write-Step "signed in as $($auth.Account) (tenant $($auth.TenantId))"

    # ── 2. Workspace ───────────────────────────────────────────────────────
    $wsPath = "$Workspace.Workspace"
    if (-not (Test-FabPath $wsPath)) {
        throw "workspace $Workspace does not exist or is not visible to this account; create it with scripts\manual_deploy.ps1"
    }
    $wsId = Get-FabId $wsPath

    # ── 3. Download ────────────────────────────────────────────────────────
    $releaseUrl = if ($Release) { "$ReleasesApi/tags/$([uri]::EscapeDataString($Release))" } else { "$ReleasesApi/latest" }
    try {
        $releaseInfo = Invoke-RestMethod -Uri $releaseUrl -Headers @{ Accept = 'application/vnd.github+json' }
    } catch {
        throw "cannot read the DIRECT release from $($releaseUrl): $($_.Exception.Message)"
    }
    $tag = $releaseInfo.tag_name
    foreach ($assetName in $AssetNames) {
        $asset = $releaseInfo.assets | Where-Object { $_.name -eq $assetName } | Select-Object -First 1
        if (-not $asset) { throw "DIRECT release $tag has no asset $assetName" }
        Write-Step "downloading $assetName from DIRECT $tag"
        $target = Join-Path $stage $assetName
        Invoke-WebRequest -Uri $asset.browser_download_url -OutFile $target
        $digest = [string](Get-Field $asset 'digest')
        if ($digest -notlike 'sha256:*') {
            Write-Warning "GitHub lists no SHA-256 digest for $assetName; the download is not verified"
        } elseif ((Get-FileHash -LiteralPath $target -Algorithm SHA256).Hash -ine $digest.Substring(7)) {
            throw "the SHA-256 of the downloaded $assetName does not match the digest of release $tag"
        }
    }
    $dacpac = Join-Path $stage $DacpacName
    $collation = Get-DacpacCollation $dacpac

    # ── 4. Database ────────────────────────────────────────────────────────
    $dbPath = "$wsPath/$Database.SQLDatabase"
    if (Test-FabPath $dbPath) {
        Write-Step "SQL database $Database exists; upgrading it in place"
    } else {
        Write-Step "creating SQL database $Database ($collation)"
        Invoke-Fab @('mkdir', $dbPath, '-P', "creationMode=New,collation=$collation") | Out-Null
    }
    $dbId = Get-FabId $dbPath
    # The connection details can lag the creation of the item.
    $server = $null
    $catalog = $null
    for ($attempt = 1; $attempt -le $EndpointAttempts; $attempt++) {
        $properties = Get-Field (Get-FabApi "workspaces/$wsId/sqlDatabases/$dbId") 'properties'
        $server = [string](Get-Field $properties 'serverFqdn')
        $catalog = [string](Get-Field $properties 'databaseName')
        if ($server -and $catalog) { break }
        if ($attempt -eq $EndpointAttempts) { throw "SQL database $Database has no connection details yet; run the script again later" }
        Write-Step "waiting for the connection details of $Database ($attempt/$EndpointAttempts)"
        Start-Sleep -Seconds $PollSeconds
    }
    $actualCollation = [string](Get-Field $properties 'collation')
    if ($actualCollation -and $actualCollation -ne $collation) {
        Write-Warning ("$Database has collation $actualCollation, DIRECT is built for $collation. A collation cannot be " +
            'changed after creation; to correct it, deploy to a new database with -Database <name>')
    }

    # ── 5. Publish ─────────────────────────────────────────────────────────
    $connection = [System.Data.Common.DbConnectionStringBuilder]::new()
    $connection['Data Source'] = "tcp:$server"
    $connection['Initial Catalog'] = $catalog
    $connection['Encrypt'] = 'True'
    $connection['TrustServerCertificate'] = 'False'
    $connection['Connect Timeout'] = '60'
    $connection['ConnectRetryCount'] = '6'
    $connection['ConnectRetryInterval'] = '10'
    $connection['Authentication'] = "Active Directory $Authentication"
    if ($Authentication -eq 'Interactive') {
        # Preselects the account that fab uses; a service principal has no user name.
        if ($auth.Account -like '*@*') { $connection['User ID'] = $auth.Account }
        Write-Step 'SqlPackage may open a browser: sign in with the same account'
    }
    Write-Step "publishing DIRECT $tag to $Database"
    # AllowIncompatiblePlatform: the dacpac targets SQL Server 2022, not SQL database in Fabric.
    # ScriptDatabaseOptions: Fabric manages the database options, so leave them alone.
    & $sqlPackageExe '/Action:Publish' "/SourceFile:$dacpac" "/TargetConnectionString:$($connection.ConnectionString)" `
        '/p:AllowIncompatiblePlatform=True' '/p:ScriptDatabaseOptions=False' `
        '/p:BlockOnPossibleDataLoss=True' '/p:DropObjectsNotInSource=False' | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "SqlPackage failed with exit code $LASTEXITCODE; see its output above" }

    # ── 6. Variable Library ────────────────────────────────────────────────
    # Every setting that Config reads in auth mode default. Fabric does not save a variable without a value, so the
    # service principal settings (client id, tenant id, key_vault_name) are left out. The client secret never belongs
    # in a Variable Library.
    $settings = @(
        @{ Name = 'direct_control_server'; Type = 'String'; Value = $server; Always = $true; Note = 'SQL endpoint of the DIRECT database' }
        @{ Name = 'direct_control_database'; Type = 'String'; Value = $catalog; Always = $true; Note = 'Name of the DIRECT database on the SQL endpoint' }
        @{ Name = 'direct_control_auth_mode'; Type = 'String'; Value = 'default'; Always = $false; Note = 'default (the notebook identity) or service_principal' }
        @{ Name = 'direct_control_authority_host'; Type = 'String'; Value = 'https://login.microsoftonline.com'; Always = $false; Note = 'Entra ID authority; differs in sovereign clouds' }
        @{ Name = 'direct_control_login_timeout'; Type = 'Integer'; Value = 30; Always = $false; Note = 'Seconds to wait for a connection' }
        @{ Name = 'direct_control_query_timeout'; Type = 'Integer'; Value = 300; Always = $false; Note = 'Seconds to wait for a statement; 0 disables the timeout' }
        @{ Name = 'direct_control_retry_attempts'; Type = 'Integer'; Value = 3; Always = $false; Note = 'Total attempts for transient errors' }
        @{ Name = 'direct_control_allow_interactive'; Type = 'Boolean'; Value = $false; Always = $false; Note = 'Browser sign-in, for local development only' }
    )
    $varPath = "$wsPath/$VariableLibrary.VariableLibrary"
    $definition = Join-Path $stage "$VariableLibrary.VariableLibrary"
    New-Item -ItemType Directory -Path $definition | Out-Null
    if (Test-FabPath $varPath) {
        # The import replaces the whole definition, so start from the current one.
        Invoke-Fab @('export', $varPath, '-o', $stage, '-f') | Out-Null
    }
    Update-LibraryDefinition $definition $settings
    Write-Step "setting the direct_control_* variables in Variable Library $VariableLibrary"
    Invoke-Fab @('import', $varPath, '-i', $definition, '-f') | Out-Null
    $varId = Get-FabId $varPath

    Write-Step 'done'
    [pscustomobject]@{
        Workspace               = "$Workspace ($wsId)"
        Database                = "$Database ($dbId)"
        Release                 = "DIRECT $tag"
        VariableLibrary         = "$VariableLibrary ($varId)"
        direct_control_server   = $server
        direct_control_database = $catalog
    } | Format-List | Out-Host
    Write-Step 'the notebook walkthrough-direct-interface is ready to run'
} catch {
    Write-Host "error: $($_.Exception.Message)" -ForegroundColor Red
    $exitCode = 1
} finally {
    [Console]::OutputEncoding = $originalEncoding
    Remove-Item -LiteralPath $stage -Recurse -Force -ErrorAction SilentlyContinue
}
exit $exitCode
