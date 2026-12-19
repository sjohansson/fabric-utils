#Requires -Version 7.0
<#
.SYNOPSIS
    Prepares the next fabric-utils release: picks the version, writes the CHANGELOG section, commits and tags.

.DESCRIPTION
    The library stays on 0.y.z, so only the minor and patch parts are ever bumped. The first release is v0.1.0.
    The tag (vX.Y.Z) is also the GitHub Release name: release.yml names the release after the tag.

      1. Preflight   git, repository root, branch main, no uncommitted changes to tracked files, up to date
                     with origin/main (a dry run only warns about these)
      2. Last tag    the highest vX.Y.Z tag reachable from HEAD; none means this is the first release
      3. Notes       the [Unreleased] section of CHANGELOG.md when it has entries; otherwise derived from the
                     commit subjects since the last tag using the Conventional Commits mapping in AGENTS.md:
                       feat -> Added, refactor -> Changed, deprecated -> Deprecated, removed -> Removed,
                       fix -> Fixed, security -> Security. chore, docs, test, ci, build and style are omitted,
                       as is any other type and any subject that is not a Conventional Commit (each is listed as skipped).
                     A "!" after the type, or a "BREAKING CHANGE:" footer, marks the entry as breaking.
      4. Version     minor when the notes have an Added, Deprecated or Removed section or a breaking change,
                     patch otherwise; -Bump overrides. The first release is always 0.1.0.
      5. CHANGELOG   [Unreleased] becomes "## [X.Y.Z] - YYYY-MM-DD" under a fresh, empty [Unreleased]; the
                     result is checked with scripts/changelog_section.py exactly as release.yml checks it
      6. Commit, tag "chore: release vX.Y.Z" (chore stays out of future changelogs) and an annotated tag vX.Y.Z
      7. Push        only with -Push: main and the tag in one atomic push, which starts release.yml

    Nothing is written before every check has passed. Run the script; do not dot-source it.
    Exit code is 0 when the release was prepared (or previewed, with -DryRun).

.PARAMETER Bump
    auto (default), minor or patch. auto chooses as described in step 4. Ignored for the first release.

.PARAMETER NotesFrom
    auto (default): [Unreleased] when it has entries, commits otherwise.
    changelog: [Unreleased] only; fails when it is empty.
    commits: derive from commits even when [Unreleased] has entries, which are then replaced.

.PARAMETER DryRun
    Print the version and the release notes, change nothing. Branch and clean-tree checks only warn.

.PARAMETER Push
    Push main and the tag to origin after tagging. Without it, the script prints the push command.

.PARAMETER NoFetch
    Do not fetch origin first (offline). The up-to-date and remote-tag checks are then skipped.

.EXAMPLE
    .\scripts\release.ps1 -DryRun

    Preview the next version and its notes.

.EXAMPLE
    .\scripts\release.ps1

    Commit the CHANGELOG and create the tag locally; push it yourself when you are happy with it.

.EXAMPLE
    .\scripts\release.ps1 -Bump minor -Push

    Force a minor release and push it, which starts the release workflow.
#>
[CmdletBinding()]
param(
    [ValidateSet('auto', 'minor', 'patch')]
    [string]$Bump = 'auto',
    [ValidateSet('auto', 'changelog', 'commits')]
    [string]$NotesFrom = 'auto',
    [switch]$DryRun,
    [switch]$Push,
    [switch]$NoFetch
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

# -- Settings ------------------------------------------------------------------
$repoRoot = Split-Path -Parent $PSScriptRoot
$changelogPath = Join-Path $repoRoot 'CHANGELOG.md'
$changelogTool = Join-Path $repoRoot 'scripts' 'changelog_section.py'
$remote = 'origin'
$releaseBranch = 'main'
$firstVersion = [version]'0.1.0'

# Conventional Commit type -> Keep a Changelog heading (AGENTS.md, "Commits and changelog"), in heading order.
$typeHeadings = [ordered]@{
    feat       = 'Added'
    refactor   = 'Changed'
    deprecated = 'Deprecated'
    removed    = 'Removed'
    fix        = 'Fixed'
    security   = 'Security'
}
$omittedTypes = @('chore', 'docs', 'test', 'ci', 'build', 'style')
$minorHeadings = @('Added', 'Deprecated', 'Removed')

$warnings = [System.Collections.Generic.List[string]]::new()

# -- Output helpers ------------------------------------------------------------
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
        SKIP = @('[skip]', 'DarkGray')
    }[$Level]
    Write-Host "  $($style[0]) $Message" -ForegroundColor $style[1]
    if ($Level -eq 'WARN') {
        $warnings.Add($Message)
    }
}

# Stops the run. Caught once at the bottom, which prints the fix and exits 1.
function Stop-Release([string]$Message, [string]$Fix = '') {
    $exception = [System.Exception]::new($Message)
    $exception.Data['Fix'] = $Fix
    throw $exception
}

# Runs a native command; stdout and stderr are kept apart so callers can parse stdout.
function Invoke-Native([string]$File, [string[]]$Arguments) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $stdout = [System.Collections.Generic.List[string]]::new()
        $stderr = [System.Collections.Generic.List[string]]::new()
        & $File @Arguments 2>&1 | ForEach-Object {
            if ($_ -is [System.Management.Automation.ErrorRecord]) { $stderr.Add("$_") } else { $stdout.Add("$_") }
        }
        [pscustomobject]@{ Code = $LASTEXITCODE; Out = ($stdout -join "`n"); Err = ($stderr -join "`n").Trim() }
    } finally {
        $ErrorActionPreference = $previous
    }
}

function Invoke-Git([string[]]$Arguments, [string]$FailMessage = '', [string]$Fix = '') {
    $result = Invoke-Native 'git' (@('-C', $repoRoot, '-c', 'i18n.logOutputEncoding=UTF-8', '-c', 'core.quotePath=false') + $Arguments)
    if ($result.Code -ne 0 -and $FailMessage) {
        $detail = if ($result.Err) { ": $($result.Err)" } else { '' }
        Stop-Release "$FailMessage$detail" $Fix
    }
    return $result
}

# -- Changelog helpers ---------------------------------------------------------
# Matches changelog_section.py: a section runs from "## [name]" to the next "## [" heading.
function Find-Section([string[]]$Lines, [string]$Name) {
    $start = -1
    for ($i = 0; $i -lt $Lines.Count; $i++) {
        if ($Lines[$i] -match '^## \[([^\]]+)\]') {
            if ($start -ge 0) {
                return [pscustomobject]@{ Start = $start; End = $i }
            }
            if (($Matches[1].Trim() -replace '^[vV]', '') -eq ($Name -replace '^[vV]', '')) {
                $start = $i
            }
        }
    }
    if ($start -ge 0) {
        return [pscustomobject]@{ Start = $start; End = $Lines.Count }
    }
    return $null
}

# True when the body has a list entry or prose, not only comments, blank lines and ### headings.
function Test-HasEntries([string]$Body) {
    $text = [regex]::Replace($Body, '<!--.*?-->', '', 'Singleline')
    return [bool]($text -split "`n" | Where-Object { $_.Trim() -and $_ -notmatch '^\s*#' })
}

function Get-Python {
    $candidates = @(
        @{ File = (Join-Path $repoRoot '.venv' 'Scripts' 'python.exe'); Prefix = @() },
        @{ File = (Join-Path $repoRoot '.venv' 'bin' 'python'); Prefix = @() },
        @{ File = 'py'; Prefix = @('-3') },
        @{ File = 'python3'; Prefix = @() },
        @{ File = 'python'; Prefix = @() }
    )
    foreach ($candidate in $candidates) {
        $isPath = $candidate.File -match '[\\/]'
        if (($isPath -and (Test-Path -LiteralPath $candidate.File)) -or (-not $isPath -and (Get-Command $candidate.File -ErrorAction SilentlyContinue))) {
            $probe = Invoke-Native $candidate.File ($candidate.Prefix + @('-c', 'import sys; print(sys.version_info >= (3, 10))'))
            if ($probe.Code -eq 0 -and $probe.Out.Trim() -eq 'True') {
                return $candidate
            }
        }
    }
    return $null
}

# -- 1. Preflight --------------------------------------------------------------
function Initialize-Preflight {
    Write-Section 'Preflight'
    if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
        Stop-Release 'git was not found on PATH.' 'Install Git for Windows: winget install --id Git.Git -e'
    }
    $top = (Invoke-Git @('rev-parse', '--show-toplevel') 'This folder is not a git repository.').Out.Trim()
    if ([IO.Path]::GetFullPath($top) -ne [IO.Path]::GetFullPath($repoRoot)) {
        Stop-Release "scripts\release.ps1 is not at the root of its repository ($top)."
    }
    if (-not (Test-Path -LiteralPath $changelogPath)) {
        Stop-Release 'CHANGELOG.md is missing.'
    }

    # Either problem blocks a real release; a dry run only previews, so it just warns.
    $blockLevel = if ($DryRun) { 'WARN' } else { 'FAIL' }

    $branch = (Invoke-Git @('rev-parse', '--abbrev-ref', 'HEAD')).Out.Trim()
    if ($branch -ne $releaseBranch) {
        Write-Line $blockLevel "on branch '$branch'; releases are tagged on $releaseBranch"
        if (-not $DryRun) {
            Stop-Release "Not on $releaseBranch." "git switch $releaseBranch"
        }
    } else {
        Write-Line 'OK' "on $releaseBranch"
    }

    $dirty = (Invoke-Git @('status', '--porcelain', '--untracked-files=no')).Out.Trim()
    if ($dirty) {
        Write-Line $blockLevel 'tracked files have uncommitted changes'
        if (-not $DryRun) {
            Stop-Release 'The release commit must contain only CHANGELOG.md.' 'Commit or stash your changes first.'
        }
    } else {
        Write-Line 'OK' 'no uncommitted changes to tracked files'
    }
    $untracked = @((Invoke-Git @('status', '--porcelain')).Out -split "`n" | Where-Object { $_.StartsWith('?? ') })
    if ($untracked.Count -gt 0) {
        Write-Line 'INFO' "$($untracked.Count) untracked path(s) are not part of the release"
    }

    $script:fetched = $false
    if ($NoFetch) {
        Write-Line 'INFO' "not fetching $remote (-NoFetch)"
    } else {
        $fetch = Invoke-Git @('fetch', '--tags', '--quiet', $remote, $releaseBranch)
        if ($fetch.Code -ne 0) {
            Write-Line 'WARN' "could not fetch $remote ($($fetch.Err)); remote checks skipped"
        } else {
            $script:fetched = $true
            $behind = [int](Invoke-Git @('rev-list', '--count', "HEAD..$remote/$releaseBranch")).Out.Trim()
            if ($behind -gt 0) {
                Write-Line $blockLevel "HEAD is $behind commit(s) behind $remote/$releaseBranch"
                if (-not $DryRun) {
                    Stop-Release "Local $releaseBranch is behind $remote/$releaseBranch." "git pull --ff-only $remote $releaseBranch"
                }
            } else {
                Write-Line 'OK' "up to date with $remote/$releaseBranch"
            }
        }
    }
}

# -- 2. Last tag ---------------------------------------------------------------
function Get-LastRelease {
    Write-Section 'Last release'
    $tags = @((Invoke-Git @('tag', '--list', 'v*', '--merged', 'HEAD')).Out -split "`n" |
            Where-Object { $_ -match '^v\d+\.\d+\.\d+$' } |
            Sort-Object { [version]$_.Substring(1) })
    if ($tags.Count -eq 0) {
        Write-Line 'INFO' "no vX.Y.Z tag reachable from HEAD; this is the first release (v$firstVersion)"
        return $null
    }
    $tag = $tags[-1]
    $ahead = [int](Invoke-Git @('rev-list', '--count', "$tag..HEAD")).Out.Trim()
    if ($ahead -eq 0) {
        Stop-Release "HEAD is already released as $tag." 'Commit something to release first.'
    }
    Write-Line 'OK' "$tag, $ahead commit(s) since"
    return $tag
}

# -- 3. Notes ------------------------------------------------------------------
function Get-Commits([string]$LastTag) {
    $range = if ($LastTag) { "$LastTag..HEAD" } else { 'HEAD' }
    $fs = [char]0x1f
    $rs = [char]0x1e
    $log = (Invoke-Git @('log', '--no-merges', '--reverse', '--format=%h%x1f%s%x1f%b%x1e', $range) 'git log failed.').Out
    foreach ($record in $log -split $rs) {
        $parts = $record.Trim("`n", "`r") -split $fs
        if ($parts.Count -lt 3) { continue }
        [pscustomobject]@{ Hash = $parts[0].Trim(); Subject = $parts[1].Trim(); Body = $parts[2] }
    }
}

function ConvertTo-Notes($Commits) {
    $entries = [ordered]@{}
    foreach ($heading in $typeHeadings.Values) {
        $entries[$heading] = [System.Collections.Generic.List[string]]::new()
    }
    $breaking = $false
    foreach ($commit in $Commits) {
        if ($commit.Subject -notmatch '^(?<type>[A-Za-z]+)(?:\((?<scope>[^)]*)\))?(?<bang>!)?:\s*(?<desc>\S.*)$') {
            Write-Line 'SKIP' "$($commit.Hash) not a Conventional Commit: $($commit.Subject)"
            continue
        }
        $type = $Matches['type'].ToLowerInvariant()
        $scope = $Matches['scope']
        $description = $Matches['desc'].Trim().TrimEnd('.')
        $isBreaking = [bool]$Matches['bang'] -or $commit.Body -match '(?m)^BREAKING[ -]CHANGE:'
        if (-not $typeHeadings.Contains($type)) {
            $reason = if ($omittedTypes -contains $type) { 'omitted by the changelog rules' } else { 'type has no changelog heading' }
            Write-Line 'SKIP' "$($commit.Hash) $type ($reason): $description"
            continue
        }
        $entry = $description.Substring(0, 1).ToUpperInvariant() + $description.Substring(1)
        if ($scope) { $entry = "**${scope}:** $entry" }
        if ($isBreaking) {
            $entry = "**Breaking:** $entry"
            $breaking = $true
        }
        $list = $entries[$typeHeadings[$type]]
        if (-not $list.Contains("- $entry")) {
            $list.Add("- $entry")
        }
    }
    $blocks = foreach ($heading in $entries.Keys) {
        if ($entries[$heading].Count) { "### $heading`n`n$($entries[$heading] -join "`n")" }
    }
    return [pscustomobject]@{ Text = (@($blocks) -join "`n`n"); Breaking = $breaking }
}

function Get-ReleaseNotes([string[]]$Lines, [string]$LastTag) {
    Write-Section 'Release notes'
    $section = Find-Section $Lines 'Unreleased'
    if (-not $section) {
        Stop-Release "CHANGELOG.md has no '## [Unreleased]' section." 'Add "## [Unreleased]" above the newest release.'
    }
    $body = ''
    if ($section.End - $section.Start -gt 1) {
        $body = ($Lines[($section.Start + 1)..($section.End - 1)] -join "`n").Trim()
    }
    $hasEntries = Test-HasEntries $body

    $useChangelog = switch ($NotesFrom) {
        'changelog' { $true }
        'commits' { $false }
        default { $hasEntries }
    }
    if ($useChangelog) {
        if (-not $hasEntries) {
            Stop-Release 'The [Unreleased] section of CHANGELOG.md is empty.' 'Add entries, or rerun with -NotesFrom auto to derive them from commits.'
        }
        Write-Line 'OK' 'using the [Unreleased] section of CHANGELOG.md'
        $breaking = [bool]($body -match '(?i)\bbreaking\b')
        return [pscustomobject]@{ Text = $body; Breaking = $breaking; Section = $section; Source = 'CHANGELOG.md [Unreleased]' }
    }

    if ($hasEntries) {
        Write-Line 'WARN' 'replacing the existing [Unreleased] entries with notes derived from commits (-NotesFrom commits)'
    } else {
        Write-Line 'INFO' '[Unreleased] is empty; deriving notes from commit messages'
    }
    $commits = @(Get-Commits $LastTag)
    $notes = ConvertTo-Notes $commits
    if (-not $notes.Text) {
        Stop-Release "None of the $($commits.Count) commit(s) since $(if ($LastTag) { $LastTag } else { 'the start' }) maps to a changelog heading." 'Write the notes under [Unreleased] in CHANGELOG.md by hand.'
    }
    Write-Line 'OK' "derived from $($commits.Count) commit(s)"
    return [pscustomobject]@{ Text = $notes.Text; Breaking = $notes.Breaking; Section = $section; Source = 'commit messages' }
}

# -- 4. Version ----------------------------------------------------------------
function Get-NextVersion([string]$LastTag, $Notes) {
    Write-Section 'Version'
    if (-not $LastTag) {
        if ($Bump -ne 'auto') { Write-Line 'INFO' "-Bump $Bump ignored for the first release" }
        $next = $firstVersion
        $part = 'first release'
    } else {
        $last = [version]$LastTag.Substring(1)
        $part = $Bump
        if ($part -eq 'auto') {
            $headings = @([regex]::Matches($Notes.Text, '(?m)^### (\w+)') | ForEach-Object { $_.Groups[1].Value })
            $part = if ($Notes.Breaking -or ($headings | Where-Object { $minorHeadings -contains $_ })) { 'minor' } else { 'patch' }
        }
        $next = if ($part -eq 'minor') {
            [version]::new($last.Major, $last.Minor + 1, 0)
        } else {
            [version]::new($last.Major, $last.Minor, $last.Build + 1)
        }
    }
    $tag = "v$next"
    $local = (Invoke-Git @('tag', '--list', $tag)).Out.Trim()
    if ($local) {
        Stop-Release "Tag $tag already exists." "Inspect it with: git show $tag"
    }
    if ($script:fetched) {
        $remoteTag = (Invoke-Git @('ls-remote', '--tags', $remote, "refs/tags/$tag")).Out.Trim()
        if ($remoteTag) {
            Stop-Release "Tag $tag already exists on $remote." "git fetch --tags $remote"
        }
    }
    Write-Line 'OK' "$tag ($part)"
    return $next
}

# -- 5. CHANGELOG --------------------------------------------------------------
function New-Changelog([string[]]$Lines, $Notes, [version]$Version) {
    if (Find-Section $Lines "$Version") {
        Stop-Release "CHANGELOG.md already has a '## [$Version]' section." 'Remove or rename it, then rerun.'
    }
    $date = (Get-Date).ToString('yyyy-MM-dd')
    $before = @(if ($Notes.Section.Start -gt 0) { $Lines[0..($Notes.Section.Start - 1)] })
    $after = @(if ($Notes.Section.End -lt $Lines.Count) { $Lines[$Notes.Section.End..($Lines.Count - 1)] })
    $released = @('## [Unreleased]', '', "## [$Version] - $date", '') + ($Notes.Text -split "`n")
    if ($after.Count) { $released += '' }
    $text = (($before + $released + $after) -join "`n").TrimEnd() + "`n"
    return $text
}

function Test-Changelog([string]$Text, [version]$Version) {
    $python = Get-Python
    if (-not $python) {
        Write-Line 'WARN' 'no Python 3.10+ found; skipped the changelog_section.py check release.yml runs'
        return
    }
    $temp = Join-Path ([IO.Path]::GetTempPath()) ("fabric-utils-changelog-$([guid]::NewGuid().ToString('N').Substring(0, 8)).md")
    try {
        [IO.File]::WriteAllText($temp, $Text, [Text.UTF8Encoding]::new($false))
        $check = Invoke-Native $python.File ($python.Prefix + @('-I', $changelogTool, '--changelog', $temp, 'extract', "$Version"))
        if ($check.Code -ne 0) {
            Stop-Release "changelog_section.py rejected the new CHANGELOG.md: $($check.Err)"
        }
        Write-Line 'OK' "changelog_section.py extract $Version succeeds, as release.yml requires"
    } finally {
        Remove-Item -LiteralPath $temp -ErrorAction SilentlyContinue
    }
}

# -- 6. Commit, tag, push -----------------------------------------------------
function Publish-Release([string]$Text, [string]$Tag) {
    Write-Section 'Commit and tag'
    [IO.File]::WriteAllText($changelogPath, $Text, [Text.UTF8Encoding]::new($false))
    Invoke-Git @('add', '--', 'CHANGELOG.md') 'git add failed.' | Out-Null
    $commit = Invoke-Git @('commit', '--quiet', '-m', "chore: release $Tag", '--', 'CHANGELOG.md')
    if ($commit.Code -ne 0) {
        Invoke-Git @('checkout', '--', 'CHANGELOG.md') | Out-Null
        Stop-Release "git commit failed: $($commit.Err)" 'CHANGELOG.md was restored; fix the problem (for example a failing hook) and rerun.'
    }
    $head = (Invoke-Git @('rev-parse', '--short', 'HEAD')).Out.Trim()
    Write-Line 'OK' "committed $head chore: release $Tag"
    Invoke-Git @('tag', '--annotate', $Tag, '-m', $Tag) "Could not create tag $Tag." "Undo the commit with: git reset --keep HEAD~1" | Out-Null
    Write-Line 'OK' "tagged $Tag"

    if ($Push) {
        Write-Section 'Push'
        Invoke-Git @('push', '--atomic', $remote, $releaseBranch, $Tag) "git push failed." "If $releaseBranch is protected, push the commit through a pull request, then tag the merge commit." | Out-Null
        Write-Line 'OK' "pushed $releaseBranch and $Tag to $remote; release.yml is running"
    }

    Write-Section 'Done'
    Write-Host "  release  $Tag (GitHub Release name: $Tag)" -ForegroundColor Green
    Write-Host "  commit   $head chore: release $Tag"
    foreach ($warning in $warnings) {
        Write-Host "  warning  $warning" -ForegroundColor Yellow
    }
    if (-not $Push) {
        Write-Host ''
        Write-Host '  Publish (starts release.yml, which builds, releases and deploys):' -ForegroundColor Cyan
        Write-Host "    git push --atomic $remote $releaseBranch $Tag"
        Write-Host '  Undo before pushing:'
        Write-Host "    git tag -d $Tag; git reset --keep HEAD~1"
    }
}

# -- Main ----------------------------------------------------------------------
$exitCode = 1
$savedOutputEncoding = [Console]::OutputEncoding
try {
    [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)  # git log output may contain non-ASCII
    Write-Host "fabric-utils release$(if ($DryRun) { ' (dry run)' })" -ForegroundColor Cyan

    Initialize-Preflight
    $lastTag = Get-LastRelease
    $original = [IO.File]::ReadAllText($changelogPath, [Text.Encoding]::UTF8) -replace "`r`n", "`n"
    $lines = $original.TrimEnd("`n") -split "`n"
    $notes = Get-ReleaseNotes $lines $lastTag
    $version = Get-NextVersion $lastTag $notes
    $tag = "v$version"

    Write-Section 'CHANGELOG'
    $updated = New-Changelog $lines $notes $version
    Test-Changelog $updated $version

    Write-Host ''
    Write-Host "  ## [$version] - $((Get-Date).ToString('yyyy-MM-dd'))   (from $($notes.Source))" -ForegroundColor Cyan
    Write-Host ''
    $notes.Text -split "`n" | ForEach-Object { Write-Host "  $_" }

    if ($DryRun) {
        Write-Section 'Dry run'
        Write-Line 'INFO' "would commit CHANGELOG.md as 'chore: release $tag' and create the annotated tag $tag"
        Write-Line 'INFO' 'nothing was changed'
    } else {
        Publish-Release $updated $tag
    }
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
        # Not a Stop-Release: an unexpected error, so show where it happened.
        Write-Host $_.ScriptStackTrace -ForegroundColor DarkGray
    }
} finally {
    [Console]::OutputEncoding = $savedOutputEncoding
}
exit $exitCode
