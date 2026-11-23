param([string]$DatabasePath = '')

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName PresentationFramework,System.Data
$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root '.venv\Scripts\python.exe'
$backend = Join-Path $PSScriptRoot 'memory_editor.py'
if (-not $DatabasePath) { $DatabasePath = Join-Path $root 'memory.db' }
$DatabasePath = [IO.Path]::GetFullPath($DatabasePath)

$window = [Windows.Markup.XamlReader]::Parse(
    (Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $PSScriptRoot 'memory_editor.xaml')))
$ui = @{}
foreach ($name in @('TotalLabel','CountLabel','StatusLabel','Filter','Search','Refresh','MemoryList',
                    'TitleLabel','MetaLabel','Editor','Details','ReviewLabel','EvidencePanel',
                    'EvidenceLabel','Save','Discard','Archive','Restore','RemoveEntry')) {
    $ui[$name] = $window.FindName($name)
}
$script:items = @()
$script:byId = @{}
$script:current = $null
$script:updating = $false

function Invoke-MemoryEditor([hashtable]$request) {
    $request.database = $DatabasePath
    $json = ConvertTo-Json -InputObject $request -Depth 4 -Compress
    $payload = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($json))
    $info = New-Object Diagnostics.ProcessStartInfo
    $info.FileName = $python
    $info.Arguments = '-B -X utf8 "' + $backend + '"'
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardInput = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    $info.StandardOutputEncoding = [Text.Encoding]::UTF8
    $info.StandardErrorEncoding = [Text.Encoding]::UTF8
    $process = [Diagnostics.Process]::Start($info)
    try {
        $output = $process.StandardOutput.ReadToEndAsync()
        $errorOutput = $process.StandardError.ReadToEndAsync()
        $process.StandardInput.WriteLine($payload)
        $process.StandardInput.Close()
        if (-not $process.WaitForExit(10000)) {
            $process.Kill()
            throw '数据库响应超时，请刷新列表后重试。'
        }
        if ($process.ExitCode -ne 0) { throw $errorOutput.Result }
        $result = ConvertFrom-Json -InputObject $output.Result
        if ($result.error) { throw $result.error }
        return $result
    } finally {
        $process.Dispose()
    }
}

function Test-Dirty {
    if (-not $script:current -or $script:current.status -eq 'merged') { return $false }
    $before = $script:current.content -replace '\r\n', [string][char]10
    $after = $ui.Editor.Text -replace '\r\n', [string][char]10
    return $before -cne $after
}

function Set-ActionState {
    $dirty = Test-Dirty
    $state = if ($script:current) { $script:current.status } else { '' }
    $ui.Editor.IsReadOnly = $state -notin @('active','archived','pending')
    $ui.Save.IsEnabled = $dirty -and -not [string]::IsNullOrWhiteSpace($ui.Editor.Text)
    $ui.Discard.IsEnabled = $dirty
    $ui.Archive.IsEnabled = -not $dirty -and $state -in @('active','pending')
    $ui.RemoveEntry.IsEnabled = -not $dirty -and $state -eq 'active'
    $ui.Restore.IsEnabled = -not $dirty -and $state -in @('archived','pending')
    $ui.Restore.Content = if ($state -eq 'pending') { '通过并保留' } else { '恢复保留' }
    foreach ($name in @('MemoryList','Filter','Search','Refresh')) {
        $ui[$name].IsEnabled = -not $dirty
    }
}

function Show-SelectedMemory {
    $script:updating = $true
    try {
        $selection = $ui.MemoryList.SelectedItem
        $script:current = if ($selection) { $script:byId[[long]$selection.Row['id']] } else { $null }
        $entry = $script:current
        $ui.TitleLabel.Text = if ($entry) { "记忆 ID $($entry.id)" } else { '选择一条记忆' }
        $ui.MetaLabel.Text = if ($entry) { "$($entry.state_label) · $($entry.kind_label) · $($entry.subject)" } else { '' }
        if ($entry.kind -eq 'meme' -and $entry.status -eq 'active') {
            $ui.MetaLabel.Text += ' · 已入群梗词库'
        }
        $ui.Editor.Text = [string]$entry.content
        $ui.Editor.ToolTip = if ($entry.kind -eq 'meme') {
            '可用「梗名：解释」明确查找词。多个查找词用顿号分开。'
        } else { $null }
        $notes = @()
        if ($entry.reason) { $notes += "处理理由  $($entry.reason)" }
        if ($entry.target) { $notes += "关联条目  $($entry.target)" }
        $ui.ReviewLabel.Text = $notes -join [char]10
        $ui.EvidenceLabel.Text = if ($entry.evidence) { "原话  $($entry.evidence)" } else { '' }
        $ui.EvidencePanel.Visibility = if ($entry.evidence) { 'Visible' } else { 'Collapsed' }
        $ui.Details.Visibility = if ($notes.Count -or $entry.evidence) { 'Visible' } else { 'Collapsed' }
    } finally {
        $script:updating = $false
    }
    Set-ActionState
}

function Update-MemoryList([long]$keepId = 0) {
    $state = $ui.Filter.SelectedItem.Tag
    $needle = $ui.Search.Text.Trim()
    $table = New-Object Data.DataTable
    [void]$table.Columns.Add('id', [long])
    [void]$table.Columns.Add('state', [string])
    [void]$table.Columns.Add('preview', [string])
    $selectedIndex = 0
    $items = if ($state -eq 'pending') { $script:items | Sort-Object -Property id -Descending } else { $script:items }
    foreach ($item in $items) {
        if ($state -ne 'all' -and $item.status -ne $state) { continue }
        $haystack = "$($item.id) $($item.preview) $($item.subject) $($item.reason)"
        if ($needle -and $haystack.IndexOf($needle, [StringComparison]::OrdinalIgnoreCase) -lt 0) { continue }
        if ($item.id -eq $keepId) { $selectedIndex = $table.Rows.Count }
        $preview = $item.preview -replace '\s+', ' '
        [void]$table.Rows.Add([object[]]@([long]$item.id, $item.state_label, $preview))
    }
    $script:updating = $true
    try {
        $ui.MemoryList.ItemsSource = $table.DefaultView
        if ($table.Rows.Count) {
            $ui.MemoryList.SelectedIndex = $selectedIndex
            $ui.MemoryList.ScrollIntoView($ui.MemoryList.SelectedItem)
        }
        $ui.CountLabel.Text = "显示 $($table.Rows.Count) 条"
    } finally {
        $script:updating = $false
    }
    Show-SelectedMemory
}

function Read-MemoryList([long]$keepId = 0) {
    $result = Invoke-MemoryEditor @{ action = 'list' }
    $script:items = @($result.items)
    $script:byId = @{}
    foreach ($item in $script:items) { $script:byId[[long]$item.id] = $item }
    $pendingCount = @($script:items | Where-Object { $_.status -eq 'pending' }).Count
    $ui.TotalLabel.Text = "本地记忆库 · $($script:items.Count) 条 · $pendingCount 条待确认"
    Update-MemoryList $keepId
}

function Show-Error([string]$message) {
    [void][Windows.MessageBox]::Show($window, $message, '记忆管理', 'OK', 'Warning')
}

function Save-MemoryAction([string]$action) {
    $entry = $script:current
    if (-not $entry) { return }
    if ($action -eq 'delete') {
        $answer = [Windows.MessageBox]::Show(
            $window, "删除 ID $($entry.id) 后，它会从保留列表移除，原文留在数据库归档。是否删除？",
            '删除记忆', 'YesNo', 'Warning', 'No')
        if ($answer -ne 'Yes') { return }
    }
    $request = @{
        action = $action
        id = $entry.id
        gid = $entry.gid
        status = $entry.status
        previous = $entry.content
    }
    if ($action -eq 'save') { $request.content = $ui.Editor.Text -replace '\r\n', [string][char]10 }
    try {
        [void](Invoke-MemoryEditor $request)
    } catch {
        Show-Error $_.Exception.Message
        return
    }
    $verbs = @{ save = '保存'; archive = '归档'; restore = '恢复'; delete = '删除' }
    if ($entry.status -eq 'pending') { $verbs.restore = '通过并保留' }
    $ui.StatusLabel.Text = "已$($verbs[$action]) ID $($entry.id)"
    if ($action -eq 'restore' -and $entry.kind -eq 'meme') {
        $ui.StatusLabel.Text += '，已加入群梗词库'
    }
    try {
        Read-MemoryList $entry.id
    } catch {
        $script:current = $null
        Set-ActionState
        Show-Error ("操作已生效，列表刷新失败。" + $_.Exception.Message)
    }
}

$ui.Filter.Add_SelectionChanged({ if (-not $script:updating) { Update-MemoryList } })
$ui.Search.Add_TextChanged({ if (-not $script:updating) { Update-MemoryList } })
$ui.MemoryList.Add_SelectionChanged({ if (-not $script:updating) { Show-SelectedMemory } })
$ui.Editor.Add_TextChanged({
    if (-not $script:updating) {
        $ui.StatusLabel.Text = if (Test-Dirty) { '有未保存的修改' } else { '' }
        Set-ActionState
    }
})
$ui.Refresh.Add_Click({
    $id = if ($script:current) { [long]$script:current.id } else { 0 }
    try {
        Read-MemoryList $id
        $ui.StatusLabel.Text = '列表已刷新'
    } catch { Show-Error $_.Exception.Message }
})
$ui.Save.Add_Click({ Save-MemoryAction 'save' })
$ui.Archive.Add_Click({ Save-MemoryAction 'archive' })
$ui.Restore.Add_Click({ Save-MemoryAction 'restore' })
$ui.RemoveEntry.Add_Click({ Save-MemoryAction 'delete' })
$ui.Discard.Add_Click({ Show-SelectedMemory; $ui.StatusLabel.Text = '已放弃未保存的修改' })
$window.Add_Closing({
    param($sender, $eventArgs)
    if (Test-Dirty) {
        $answer = [Windows.MessageBox]::Show(
            $window, '有未保存的修改。要放弃修改并关闭窗口吗？', '关闭记忆管理', 'YesNo', 'Warning', 'No')
        $eventArgs.Cancel = $answer -ne 'Yes'
    }
})

try {
    Read-MemoryList
    [void]$window.ShowDialog()
} catch {
    Show-Error $_.Exception.Message
    exit 1
}
