# Commit the Telegram_bot code and push it to GitHub, with a secret check first.
# Usage: powershell -ExecutionPolicy Bypass -File "E:\AI\AI_Projects_telegram\Telegram_bot\scripts\git_safe_push.ps1" -Message "what changed"
param([string]$Message = "Update bot code")

Set-Location "E:\AI\AI_Projects_telegram\Telegram_bot"
$remote = "refs/remotes/origin/main"
$local  = "refs/heads/main"

function Stop-Here([string]$text) { Write-Host "STOPPED: $text" -ForegroundColor Red; exit 1 }

$branch = git rev-parse --abbrev-ref HEAD
if ($branch -notmatch "main$") { Stop-Here "You are on branch '$branch', not main." }

git fetch origin
if ($LASTEXITCODE -ne 0) { Stop-Here "Could not reach GitHub." }
$behind = git rev-list --count "$local..$remote" "--"
if ($LASTEXITCODE -ne 0) { Stop-Here "Could not compare with GitHub." }
if ([int]$behind -gt 0) { Stop-Here "GitHub has $behind commit(s) this PC does not have. Ask Claude." }

# One-time cleanup: fold unpushed commits into one if any of them contains a secret file.
# Files on disk are not touched.
$bad = git log --format=%h "$remote..$local" "--" client_secret.json token.json manager_bot_log.txt telegram_gate_log.txt
if ($LASTEXITCODE -ne 0) { Stop-Here "Could not check the unpushed commits." }
if ($bad) {
    Write-Host "Removing secret files from the unpushed commits..." -ForegroundColor Yellow
    git reset --soft $remote
    if ($LASTEXITCODE -ne 0) { Stop-Here "Cleanup failed. Nothing was pushed." }
}

git add -A
if ($LASTEXITCODE -ne 0) { Stop-Here "git add failed. Nothing was pushed." }

# Check 1: secret file names
$names = git ls-files | Select-String -Pattern "(^|/)\.env$|client_secret|token[^/]*\.json$|meta_accounts|_log\.txt$|\.bak"
if ($names) { $names; git reset -q; Stop-Here "Secret or private files listed above. Nothing was committed." }

# Check 2: things that look like keys or tokens
$pattern = "GOCSPX-[A-Za-z0-9_-]{20,}|EAA[A-Za-z0-9]{60,}|[0-9]{8,10}:[A-Za-z0-9_-]{35}|AIza[A-Za-z0-9_-]{35}|1//0[A-Za-z0-9_-]{30,}|gh[pousr]_[A-Za-z0-9]{30,}|hf_[A-Za-z0-9]{30,}|sk-[A-Za-z0-9_-]{30,}"
$hits = git grep --cached -l -E -e $pattern
if ($LASTEXITCODE -gt 1) { git reset -q; Stop-Here "The secret check could not run. Nothing was committed." }
if ($hits) { $hits; git reset -q; Stop-Here "Possible secrets in the files above. Nothing was committed." }

Write-Host "`nFiles to commit:" -ForegroundColor Cyan
git --no-pager diff --cached --name-status
$answer = Read-Host "`nCommit and push these to GitHub? (y/n)"
if ($answer -ne "y") { Stop-Here "Cancelled. Nothing was pushed." }

git diff --cached --quiet
if ($LASTEXITCODE -ne 0) {
    git commit -m $Message
    if ($LASTEXITCODE -ne 0) { Stop-Here "Commit failed. Nothing was pushed." }
}
git push origin "${local}:${local}"
if ($LASTEXITCODE -ne 0) { Stop-Here "Push failed. The commit is saved on this PC." }
Write-Host "DONE: pushed to GitHub." -ForegroundColor Green
