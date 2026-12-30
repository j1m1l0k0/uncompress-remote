#Requires -Version 5.1
<#
.SYNOPSIS
  Lista e baixa todos os arquivos expostos em http://127.0.0.1:8080/
  diretamente na pasta selecionada em um popup do Windows (sem arquivos em %TMP%).
.EXAMPLE
  .\download_files.ps1
.EXAMPLE
  .\download_files.ps1 -Path 'D:\dw\gta6' -Verify
.EXAMPLE
  .\download_files.ps1 -Path 'D:\dw\gta6' -Verify -ChunkMB 32
.EXAMPLE
  .\download_files.ps1 -BaseUrl 'http://127.0.0.1:8080/' -Verify
#>
param(
    [string] $BaseUrl = 'https://flatfoot-superior-monday.ngrok-free.dev/',
    [int]    $ChunkMB = 0,      # 0 = automático (hardware + IOPS)
    [switch] $AutoChunk,        # força ajuste dinâmico mesmo com -ChunkMB
    [switch] $Verify,           # mantido por compatibilidade: SHA-256 já é padrão
    [switch] $NoVerify,         # desativa SHA-256 (não recomendado)
    [Alias('Dest')]
    [string] $Path = ''
)

$ErrorActionPreference = 'Stop'
$BaseUrl = $BaseUrl.TrimEnd('/') + '/'
$doVerify = -not $NoVerify
# Evita a página de aviso do ngrok em túneis gratuitos.
$ngrokHeaders = @{ 'ngrok-skip-browser-warning' = 'true' }

# --- Perfil de hardware para o tamanho inicial/limites do chunk ---------------
function Get-HardwareChunkProfile {
    $cores = 1
    try { $cores = [Math]::Max(1, [int]$env:NUMBER_OF_PROCESSORS) } catch {}

    $ramGB = 8.0
    try {
        $cs = Get-CimInstance -ClassName Win32_ComputerSystem -ErrorAction Stop
        if ($cs.TotalPhysicalMemory -gt 0) { $ramGB = [double]$cs.TotalPhysicalMemory / 1GB }
    } catch {}

    $media = 'Desconhecido'
    try {
        $letter = ([IO.Path]::GetPathRoot($Path)).TrimEnd('\')
        $part = Get-Partition -DriveLetter $letter -ErrorAction Stop | Select-Object -First 1
        if ($part) {
            $disk = Get-PhysicalDisk -ErrorAction Stop |
                Where-Object { [string]$_.DeviceId -eq [string]$part.DiskNumber } | Select-Object -First 1
            if ($disk -and $disk.MediaType) { $media = [string]$disk.MediaType }
        }
    } catch {}

    $linkMbps = [double]0
    try {
        $adapter = Get-NetAdapter -ErrorAction Stop |
            Where-Object { $_.Status -eq 'Up' } | Sort-Object LinkSpeed -Descending | Select-Object -First 1
        if ($adapter -and $adapter.LinkSpeed) {
            try { $linkMbps = [double]$adapter.LinkSpeed / 1MB }
            catch {
                if ("$($adapter.LinkSpeed)" -match '([\d.,]+)\s*(Gbps|Mbps|Kbps)') {
                    $v = [double]$Matches[1]
                    $linkMbps = switch ($Matches[2]) { 'Gbps' { $v * 1000 } 'Mbps' { $v } default { $v / 1000 } }
                }
            }
        }
    } catch {}

    $isNvme = $media -match 'NVMe'
    $isSsd  = $media -match 'SSD|NVMe'
    $isHdd  = $media -match 'HDD'

    if ($isNvme)        { $base = 64 }
    elseif ($isSsd)     { $base = 32 }
    elseif ($isHdd)     { $base = 8 }
    elseif ($cores -ge 8) { $base = 32 }
    else                { $base = 16 }

    # Teto proporcional à RAM (~1% da memória física, mínimo 4 MiB)
    $ramCapMiB = [Math]::Max(4, [int]($ramGB * 1024 * 0.01))
    $base = [Math]::Min($base, $ramCapMiB)
    if ($cores -ge 8 -and $base -lt 64) { $base = [Math]::Min(64, [int]($base * 1.25)) }
    if ($cores -le 2 -and $base -gt 8)  { $base = [Math]::Max(8,  [int]($base * 0.75)) }

    # Não pedir um chunk maior que ~0,5s do link de rede
    if ($linkMbps -gt 0) {
        $byLink = [Math]::Max(1, [Math]::Min(64, [int](($linkMbps / 8) * 0.5)))
        $base = [Math]::Min($base, $byLink)
    }

    return [pscustomobject]@{
        ChunkMB = [Math]::Max(1, [int]$base)
        MinMB   = 1
        MaxMB   = [Math]::Max(8, [Math]::Min(128, $ramCapMiB * 2))
        Media   = $media
        Cores   = $cores
        RamGB   = [Math]::Round($ramGB, 1)
        Link    = if ($linkMbps -gt 0) { ('{0:N0} Mbps' -f $linkMbps) } else { 'n/d' }
    }
}

$hw = Get-HardwareChunkProfile
$autoChunk = ($ChunkMB -le 0) -or $AutoChunk
if ($autoChunk) {
    $initialMB = if ($ChunkMB -gt 0) { [Math]::Max(1, $ChunkMB) } else { $hw.ChunkMB }
} else {
    $initialMB = [Math]::Max(1, $ChunkMB)
}
$chunkSize = [int64]$initialMB * 1MB
$minChunkBytes = [int64]$hw.MinMB * 1MB
$maxChunkBytes = [int64]$hw.MaxMB * 1MB

# --- Ctrl+C: cancela a requisição em andamento e encerra o script de forma limpa
$script:cancelRequested = $false
$script:cts = New-Object System.Threading.CancellationTokenSource
$cancelHandler = {
    param($sender, $eventArgs)
    $script:cancelRequested = $true
    try { $script:cts.Cancel() } catch {}
    $eventArgs.Cancel = $true # não deixa o host matar o processo no meio da escrita
}
try { [Console]::CancelKeyPress += $cancelHandler } catch {}

function Assert-NotCancelled {
    if ($script:cancelRequested) { throw 'CANCELADO' }
}

# --- Popup: seleciona a pasta de destino (ou usa -Path / -Dest) --------------
if ([string]::IsNullOrWhiteSpace($Path)) {
    Add-Type -AssemblyName System.Windows.Forms
    $picker = New-Object System.Windows.Forms.FolderBrowserDialog
    $picker.Description = 'Selecione a pasta de destino dos arquivos'
    $picker.ShowNewFolderButton = $true
    try { $picker.SelectedPath = [Environment]::GetFolderPath('Desktop') } catch {}
    if ($picker.ShowDialog() -ne [System.Windows.Forms.DialogResult]::OK) {
        Write-Host 'Seleção de pasta cancelada.'
        exit 0
    }
    $Path = $picker.SelectedPath
} else {
    $Path = [IO.Path]::GetFullPath($Path)
}
New-Item -ItemType Directory -Force -Path $Path | Out-Null

function Format-Size([int64] $bytes) {
    if ($bytes -lt 1KB) { return "$bytes B" }
    $units = @('B','KiB','MiB','GiB','TiB')
    $v = [double]$bytes; $i = 0
    while ($v -ge 1024 -and $i -lt $units.Length - 1) { $v /= 1024; $i++ }
    return ('{0:N2} {1}' -f $v, $units[$i])
}

function Format-Rate([double] $bytesPerSec) {
    if ($bytesPerSec -le 0 -or [double]::IsNaN($bytesPerSec)) { return '0 B/s' }
    return ((Format-Size ([int64]$bytesPerSec)) + '/s')
}

function Format-Time([TimeSpan] $span) {
    if ($null -eq $span -or $span.TotalSeconds -lt 0 -or [double]::IsNaN($span.TotalSeconds) -or $span.TotalSeconds -gt 3600000) {
        return '--:--:--'
    }
    return $span.ToString('hh\:mm\:ss')
}

function Update-DownloadProgress {
    param(
        [int]      $Index,
        [int]      $Count,
        [int]      $FilesDone,
        [string]   $Name,
        [int64]    $FileDone,
        [int64]    $FileSize,
        [int64]    $TotalDone,
        [int64]    $GrandTotal,
        [double]   $AvgRate,
        [double]   $CurRate,
        [TimeSpan] $Elapsed,
        [TimeSpan] $Eta
    )
    $filePct  = if ($FileSize -gt 0)   { [Math]::Min(100.0, [Math]::Round(100.0 * $FileDone / $FileSize, 2)) } else { 100.0 }
    $totalPct = if ($GrandTotal -gt 0) { [Math]::Min(100.0, [Math]::Round(100.0 * $TotalDone / $GrandTotal, 2)) } else { 100.0 }

    Write-Progress -Id 1 -Activity 'Download total' -PercentComplete ([int]$totalPct) `
        -Status ('{0}/{1} arquivo(s) | {2} / {3} ({4:N2}%) | média {5} | atual {6} | decorrido {7} | ETA {8}' -f `
            $FilesDone, $Count, (Format-Size $TotalDone), (Format-Size $GrandTotal), $totalPct, `
            (Format-Rate $AvgRate), (Format-Rate $CurRate), (Format-Time $Elapsed), (Format-Time $Eta))

    Write-Progress -Id 2 -ParentId 1 -Activity ('Arquivo {0}/{1}: {2}' -f $Index, $Count, $Name) -PercentComplete ([int]$filePct) `
        -Status ('{0} / {1} ({2:N2}%) | velocidade {3} | média {4}' -f `
            (Format-Size $FileDone), (Format-Size $FileSize), $filePct, (Format-Rate $CurRate), (Format-Rate $AvgRate)) `
        -CurrentOperation ('Faltam {0} neste arquivo e {1} no total' -f `
            (Format-Size ([Math]::Max([int64]0, $FileSize - $FileDone))), (Format-Size ([Math]::Max([int64]0, $GrandTotal - $TotalDone))))
}

function Encode-RelPath([string] $rel) {
    return (($rel -split '/' | ForEach-Object { [Uri]::EscapeDataString($_) }) -join '/')
}

function Test-SafeRel([string] $rel) {
    if ($rel.StartsWith('/') -or $rel.StartsWith('\')) { return $false }
    foreach ($part in ($rel -split '[\\/]')) {
        if ($part -eq '' -or $part -eq '.' -or $part -eq '..' -or $part.Contains(':')) { return $false }
    }
    return $true
}

# --- Integridade: nunca seguir links/junctions dentro do destino ------------
function Assert-NoReparsePoint([string] $root, [string] $rel) {
    $check = $root
    $item = Get-Item -LiteralPath $check -Force -ErrorAction SilentlyContinue
    if ($item -and (([int]($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) -ne 0)) {
        throw "Destino é um link/reparse point: $check"
    }
    if ([string]::IsNullOrEmpty($rel)) { return }
    foreach ($part in ($rel -split '[\\/]')) {
        if ([string]::IsNullOrEmpty($part)) { continue }
        $check = Join-Path $check $part
        $item = Get-Item -LiteralPath $check -Force -ErrorAction SilentlyContinue
        if ($item -and (([int]($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) -ne 0)) {
            throw "Destino contém link/reparse point: $check"
        }
        if ($item -and (-not $item.PSIsContainer)) { break }
    }
}

# --- Hash incremental: prefixo retomado + bytes gravados nesta execução -----
function Add-FilePrefixToHash([string] $target, [int64] $length, $hasher) {
    [void]$hasher.GetHashAndReset() # reinicia o hash incremental
    if ($length -le 0) { return }
    $stream = [IO.FileStream]::new($target, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::ReadWrite)
    try {
        $buf = New-Object byte[] (1MB)
        $remain = $length
        while ($remain -gt 0) {
            $want = [int][Math]::Min([int64]$buf.Length, $remain)
            $n = $stream.Read($buf, 0, $want)
            if ($n -le 0) { throw "Arquivo encurtou durante verificação: $target" }
            $hasher.AppendData($buf, 0, $n)
            $remain -= $n
        }
    } finally { $stream.Dispose() }
}

function Get-HasherHex($hasher) {
    $final = $hasher.GetHashAndReset()
    return ([BitConverter]::ToString($final).Replace('-', '').ToLowerInvariant())
}

function Get-FileSha256([string] $target, $hasher) {
    [void]$hasher.GetHashAndReset()
    $stream = [IO.File]::OpenRead($target)
    try {
        $buf = New-Object byte[] (1MB)
        while (($n = $stream.Read($buf, 0, $buf.Length)) -gt 0) {
            $hasher.AppendData($buf, 0, $n)
        }
        return Get-HasherHex $hasher
    } finally { $stream.Dispose() }
}

# --- Validação rigorosa da resposta Range (206) ------------------------------
function Assert-RangeResponse($resp, [int64] $pos, [int64] $end, [int64] $size) {
    if ([int]$resp.StatusCode -ne 206) {
        throw "HTTP $([int]$resp.StatusCode) (esperado 206 Range)"
    }
    $cr = [string]$resp.Content.Headers.ContentRange
    if ([string]::IsNullOrWhiteSpace($cr)) {
        throw 'Resposta 206 sem Content-Range (intervalo não verificável)'
    }
    if ($cr -notmatch '^bytes\s+(\d+)-(\d+)/(\d+|\*)$') {
        throw "Content-Range inválido: $cr"
    }
    $gotStart = [int64]$Matches[1]
    $gotEnd   = [int64]$Matches[2]
    $gotTotal = $Matches[3]
    if ($gotStart -ne $pos -or $gotEnd -ne $end) {
        throw "Content-Range divergente: pedido bytes=$pos-$end, recebido $cr"
    }
    if ($gotTotal -ne '*' -and [int64]$gotTotal -ne $size) {
        throw "Tamanho total divergente em Content-Range: esperado $size, recebido $cr"
    }
    $cl = $resp.Content.Headers.ContentLength
    if ($null -ne $cl -and [int64]$cl -ne ($end - $pos + 1)) {
        throw "Content-Length divergente: esperado $($end - $pos + 1), recebido $cl"
    }
}

# --- Lista os arquivos (control.hash é a fonte autoritativa) -----------------
function Get-Entries {
    try {
        $plain = (Invoke-WebRequest -Uri ($BaseUrl + 'control.hash') -UseBasicParsing -Headers $ngrokHeaders -TimeoutSec 30).Content
        $list = @()
        $seen = New-Object 'System.Collections.Generic.HashSet[string]'
        foreach ($line in ($plain -split "`r?`n")) {
            if ($line -match '^([0-9a-fA-F]{64})  (\d+)  (.+)$') {
                $rel = $Matches[3]
                if ((Test-SafeRel $rel) -and $seen.Add($rel)) {
                    $list += [pscustomobject]@{
                        Sha256 = $Matches[1].ToLowerInvariant()
                        Size   = [int64]$Matches[2]
                        Path   = $rel
                    }
                }
            }
        }
        if ($list.Count -gt 0) {
            $script:hasManifestHashes = $true
            return $list
        }
    } catch {
        Write-Warning "control.hash indisponível ($($_.Exception.Message)); usando índice HTML."
    }

    # Fallback: índice HTML de /
    $script:hasManifestHashes = $false
    $html = (Invoke-WebRequest -Uri $BaseUrl -UseBasicParsing -Headers $ngrokHeaders -TimeoutSec 30).Content
    $list = @()
    $seen = New-Object 'System.Collections.Generic.HashSet[string]'
    foreach ($m in [regex]::Matches($html, '<li><a href="([^"]+)">[^<]*</a> \((\d+) bytes\)</li>')) {
        $rel = [Uri]::UnescapeDataString($m.Groups[1].Value.TrimStart('/'))
        if ((Test-SafeRel $rel) -and $rel -ne 'control.hash' -and $seen.Add($rel)) {
            $list += [pscustomobject]@{
                Sha256 = ''
                Size   = [int64]$m.Groups[2].Value
                Path   = $rel
            }
        }
    }
    return $list
}

$script:hasManifestHashes = $false
$entries = @(Get-Entries)
if ($entries.Count -eq 0) { throw "Nenhum arquivo encontrado em $BaseUrl" }
$grandTotal = ($entries | Measure-Object -Property Size -Sum).Sum

Write-Host ''
$chunkLabel = if ($autoChunk) {
    'auto (adapta por IOPS) | {0} | {1} núcleos | {2} GiB RAM | link {3}' -f $hw.Media, $hw.Cores, $hw.RamGB, $hw.Link
} else { 'fixo' }
$integrityLabel = if (-not $doVerify) {
    'DESATIVADA (-NoVerify)'
} elseif ($hasManifestHashes) {
    'SHA-256 obrigatório (control.hash) + Content-Range'
} else {
    'apenas tamanho/Range (servidor sem hashes)'
}
if (-not $doVerify) { Write-Warning 'Integridade SHA-256 desativada: arquivos corrompidos não serão detectados.' }
if ($doVerify -and -not $hasManifestHashes) { Write-Warning 'Manifesto sem SHA-256: não é possível validar integridade criptográfica.' }

Write-Host "Servidor: $BaseUrl"
Write-Host "Destino : $Path"
Write-Host "Arquivos: $($entries.Count)  |  Total: $(Format-Size ([int64]$grandTotal))"
Write-Host "Chunk   : $(Format-Size $chunkSize)  ($chunkLabel)"
Write-Host "Integridade: $integrityLabel"
Write-Host '--------------------------------------------------------------------'
foreach ($e in $entries) {
    Write-Host ('{0,12}  {1}' -f (Format-Size $e.Size), $e.Path)
}
Write-Host '--------------------------------------------------------------------'

# --- Download direto no arquivo final, com retomada por Range ---------------
Add-Type -AssemblyName System.Net.Http
$handler = New-Object System.Net.Http.HttpClientHandler
$handler.AllowAutoRedirect = $true
$client = New-Object System.Net.Http.HttpClient -ArgumentList $handler
$client.Timeout = [TimeSpan]::FromMinutes(10)
[void]$client.DefaultRequestHeaders.TryAddWithoutValidation('ngrok-skip-browser-warning', 'true')

$sha = if ($doVerify) {
    [Security.Cryptography.IncrementalHash]::CreateHash([Security.Cryptography.HashAlgorithmName]::SHA256)
} else { $null }
$completedBytes = [int64]0
$sessionBytes = [int64]0     # bytes realmente transferidos nesta execução (bandwidth)
$filesDone = 0
$curRate = [double]0         # velocidade instantânea suavizada
$lastStatBytes = [int64]0
$lastStatSec = [double]0
$lastUiSec = [double]0
$sw = [Diagnostics.Stopwatch]::StartNew()

function Get-ProgressMetrics([int64] $TotalDone) {
    $elapsedSec = [Math]::Max(0.001, $script:sw.Elapsed.TotalSeconds)
    $dt = $elapsedSec - $script:lastStatSec
    if ($dt -ge 0.2) {
        $inst = [Math]::Max(0.0, ($script:sessionBytes - $script:lastStatBytes) / $dt)
        $script:curRate = if ($script:curRate -gt 0) { 0.65 * $script:curRate + 0.35 * $inst } else { $inst }
        $script:lastStatBytes = $script:sessionBytes
        $script:lastStatSec = $elapsedSec
    }
    $avgRate = $script:sessionBytes / $elapsedSec
    $remaining = [Math]::Max([int64]0, $script:grandTotal - $TotalDone)
    $rateForEta = if ($script:curRate -gt 0) { $script:curRate } else { $avgRate }
    $etaSec = if ($rateForEta -gt 0) { $remaining / $rateForEta } else { -1 }
    return @{
        Elapsed = [TimeSpan]::FromSeconds($elapsedSec)
        AvgRate = $avgRate
        CurRate = $script:curRate
        Eta     = if ($etaSec -ge 0) { [TimeSpan]::FromSeconds($etaSec) } else { [TimeSpan]::FromSeconds(-1) }
    }
}

try {
    $index = 0
    foreach ($e in $entries) {
        Assert-NotCancelled
        $index++
        $relative = $e.Path.Replace('/', [IO.Path]::DirectorySeparatorChar)
        Assert-NoReparsePoint $Path $relative
        $target = Join-Path $Path $relative
        $parent = Split-Path -Parent $target
        if (-not [string]::IsNullOrEmpty($parent)) {
            New-Item -ItemType Directory -Force -Path $parent | Out-Null
        }
        Assert-NoReparsePoint $Path $relative
        $url = $BaseUrl + (Encode-RelPath $e.Path)
        $verifyThis = $doVerify -and -not [string]::IsNullOrEmpty($e.Sha256)

        $existing = [int64]0
        $fileExists = Test-Path -LiteralPath $target -PathType Leaf
        if ($fileExists) {
            $existing = (Get-Item -LiteralPath $target).Length
        }
        if ($fileExists -and $existing -gt $e.Size) {
            # Maior que o declarado no manifesto: remove e recopia do zero.
            Remove-Item -LiteralPath $target -Force
            $fileExists = $false
            $existing = 0
        }

        # Qualquer arquivo já presente no destino só é reaproveitado se o
        # SHA-256 bater com o hash oficial. Divergência => remove da pasta de
        # destino e recopia integralmente da pasta de origem.
        $skip = $false
        if ($fileExists -and $verifyThis) {
            $actual = ''
            try { $actual = Get-FileSha256 $target $sha } catch { $actual = '' }
            if ($actual -eq $e.Sha256) {
                $skip = $true
            } else {
                Write-Warning "SHA-256 divergente em $($e.Path) (já existente); removendo do destino e recopiando da origem."
                Remove-Item -LiteralPath $target -Force
                $fileExists = $false
                $existing = 0
            }
        } elseif ($fileExists) {
            # Sem hash oficial disponível: só reaproveita tamanho idêntico.
            $skip = ($existing -eq $e.Size)
        }

        if ($skip) {
            $completedBytes += $e.Size
            $filesDone++
            $m = Get-ProgressMetrics $completedBytes
            Update-DownloadProgress -Index $index -Count $entries.Count -FilesDone $filesDone -Name $e.Path `
                -FileDone $e.Size -FileSize $e.Size -TotalDone $completedBytes -GrandTotal $grandTotal `
                -AvgRate $m.AvgRate -CurRate $m.CurRate -Elapsed $m.Elapsed -Eta $m.Eta
            Write-Host ('[{0}/{1}] OK (já existe, íntegro) {2}' -f $index, $entries.Count, $e.Path)
            continue
        }

        $maxFileTries = if ($verifyThis) { 2 } else { 1 }
        $fileOk = $false
        for ($fileTry = 1; $fileTry -le $maxFileTries -and -not $fileOk; $fileTry++) {
            if ($fileTry -gt 1) {
                Assert-NotCancelled
                Write-Warning "Recomeçando download limpo de $($e.Path) após divergência de SHA-256..."
                if (Test-Path -LiteralPath $target -PathType Leaf) { Remove-Item -LiteralPath $target -Force }
                $existing = 0
            }

            # Hash incremental começa pelo prefixo em disco e continua com cada
            # bloco gravado: detecta corrupção tanto no retomado quanto no novo.
            if ($verifyThis) { Add-FilePrefixToHash $target $existing $sha }
            if ($existing -gt 0) {
                Write-Host ('[{0}/{1}] RETOMANDO {2} ({3} / {4})' -f $index, $entries.Count, $e.Path, (Format-Size $existing), (Format-Size $e.Size))
            }

            $fs = [IO.FileStream]::new($target, [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::Write, [IO.FileShare]::ReadWrite)
            try {
                # O tamanho do arquivo é exatamente o prefixo já baixado (sem esparsos):
                # permite retomar na próxima execução a partir do último byte gravado.
                if ($existing -le 0) { $fs.SetLength(0) }
                $fs.Position = $existing
                $pos = $existing
                $fileDone = $existing
                $buffer = New-Object byte[] (1MB)
                $fileSw = [Diagnostics.Stopwatch]::StartNew()
                $m = Get-ProgressMetrics $completedBytes
                Update-DownloadProgress -Index $index -Count $entries.Count -FilesDone $filesDone -Name $e.Path `
                    -FileDone $fileDone -FileSize $e.Size -TotalDone ($completedBytes + $fileDone) -GrandTotal $grandTotal `
                    -AvgRate $m.AvgRate -CurRate $m.CurRate -Elapsed $m.Elapsed -Eta $m.Eta

                while ($pos -lt $e.Size) {
                    Assert-NotCancelled
                    $end = [Math]::Min($pos + $chunkSize - 1, $e.Size - 1)
                    $ok = $false
                    $attempt = 0
                    while (-not $ok) {
                        $attempt++
                        $chunkSw = [Diagnostics.Stopwatch]::StartNew()
                        try {
                            $req = New-Object System.Net.Http.HttpRequestMessage -ArgumentList ([Net.Http.HttpMethod]::Get), $url
                            $req.Headers.Range = New-Object System.Net.Http.Headers.RangeHeaderValue -ArgumentList $pos, $end
                            $resp = $client.SendAsync($req, [Net.Http.HttpCompletionOption]::ResponseHeadersRead, $script:cts.Token).GetAwaiter().GetResult()
                            try {
                                Assert-RangeResponse $resp $pos $end $e.Size
                                $body = $resp.Content.ReadAsStreamAsync().GetAwaiter().GetResult()
                                $offset = $pos
                                while ($offset -le $end) {
                                    $want = [int][Math]::Min($buffer.Length, ($end - $offset + 1))
                                    $read = 0
                                    while ($read -lt $want) {
                                        $n = $body.Read($buffer, $read, $want - $read)
                                        if ($n -le 0) { break }
                                        $read += $n
                                        Assert-NotCancelled
                                    }
                                    if ($read -le 0) { throw 'Conexão encerrada antes do fim do chunk' }
                                    $fs.Position = $offset
                                    $fs.Write($buffer, 0, $read)
                                    if ($verifyThis) { $sha.AppendData($buffer, 0, $read) }
                                    $offset += $read
                                    $fileDone += $read
                                    $sessionBytes += $read
                                    $nowSec = $sw.Elapsed.TotalSeconds
                                    if ($nowSec - $lastUiSec -ge 0.1) {
                                        $lastUiSec = $nowSec
                                        $m = Get-ProgressMetrics ($completedBytes + $fileDone)
                                        Update-DownloadProgress -Index $index -Count $entries.Count -FilesDone $filesDone -Name $e.Path `
                                            -FileDone $fileDone -FileSize $e.Size -TotalDone ($completedBytes + $fileDone) -GrandTotal $grandTotal `
                                            -AvgRate $m.AvgRate -CurRate $m.CurRate -Elapsed $m.Elapsed -Eta $m.Eta
                                    }
                                }
                                if ($offset -ne ($end + 1)) { throw 'Chunk incompleto' }
                                $ok = $true
                            } finally {
                                $resp.Dispose()
                            }
                        } catch {
                            if ($script:cancelRequested -or $attempt -ge 5) {
                                $fs.Flush($false)
                                $fs.SetLength($pos) # descarta chunk parcial; mantém prefixo válido para retomar
                                throw
                            }
                            $fileDone = $pos # os bytes já gravados no disco não são contados duas vezes
                            $fs.Flush($false)
                            $fs.SetLength($pos)
                            $fs.Position = $pos
                            if ($verifyThis) { Add-FilePrefixToHash $target $pos $sha }
                            Start-Sleep -Milliseconds ([Math]::Min(5000, 200 * [Math]::Pow(2, $attempt - 1)))
                        }
                    }
                    $chunkBytes = $end - $pos + 1
                    $pos = $end + 1
                    $fs.Flush($false)

                    if ($autoChunk) {
                        # Ajusta o chunk ao IOPS real medido (chunks/s e MiB/s), mantendo
                        # cada chunk na faixa de ~0,35s a 2,5s e o prefixo contíguo intacto.
                        $sec = [Math]::Max(0.01, $chunkSw.Elapsed.TotalSeconds)
                        $iops = 1.0 / $sec
                        $rateMiBs = ($chunkBytes / 1MB) / $sec
                        $next = [double]$chunkSize
                        if ($sec -lt 0.35 -or $iops -gt 3.0)       { $next *= 1.5 }
                        elseif ($sec -gt 2.5 -or $iops -lt 0.4)    { $next *= 0.6 }
                        if ($rateMiBs -gt 0) {
                            $next = [Math]::Min($next, [Math]::Max(1MB, [Math]::Floor($rateMiBs * 1MB)))
                        }
                        $next = [int64][Math]::Max($minChunkBytes, [Math]::Min($maxChunkBytes, [Math]::Floor($next)))
                        if ($next -ne $chunkSize) {
                            $chunkSize = $next
                            Write-Host ('  [autochunk] {0} | IOPS {1:N1} chunk/s | {2:N1} MiB/s' -f (Format-Size $chunkSize), $iops, $rateMiBs)
                        }
                    }
                }
            } finally {
                $fs.Flush($true)
                $fs.Dispose()
            }

            Assert-NotCancelled
            if ($verifyThis) {
                $actual = Get-HasherHex $sha
                if ($actual -ne $e.Sha256) {
                    # Nunca deixa arquivo corrompido no destino: remove e tenta limpo uma vez.
                    try { Remove-Item -LiteralPath $target -Force -ErrorAction Stop } catch {}
                    if ($fileTry -ge $maxFileTries) { throw "SHA-256 inválido para $($e.Path); arquivo corrompido removido" }
                    Write-Warning "SHA-256 inválido para $($e.Path); descartando arquivo e tentando novamente..."
                    continue
                }
            }
            $fileOk = $true
            $completedBytes += $e.Size
            $filesDone++
            $m = Get-ProgressMetrics $completedBytes
            Update-DownloadProgress -Index $index -Count $entries.Count -FilesDone $filesDone -Name $e.Path `
                -FileDone $e.Size -FileSize $e.Size -TotalDone $completedBytes -GrandTotal $grandTotal `
                -AvgRate $m.AvgRate -CurRate $m.CurRate -Elapsed $m.Elapsed -Eta $m.Eta
            Write-Host ('[{0}/{1}] OK  {2}  ({3} em {4:N1}s)' -f $index, $entries.Count, $e.Path, (Format-Size $e.Size), $fileSw.Elapsed.TotalSeconds)
        }
    }

    # Validação final: confere se todos os arquivos do remoto existem na pasta
    # de destino e se o tamanho de cada um confere com o manifesto oficial.
    Write-Host ''
    Write-Host 'Validando todos os arquivos do destino contra o remoto...'
    $failures = New-Object 'System.Collections.Generic.List[string]'
    foreach ($e in $entries) {
        Assert-NotCancelled
        $relative = $e.Path.Replace('/', [IO.Path]::DirectorySeparatorChar)
        $target = Join-Path $Path $relative
        if (-not (Test-Path -LiteralPath $target -PathType Leaf)) {
            $failures.Add("AUSENTE: $($e.Path)")
            continue
        }
        $localSize = (Get-Item -LiteralPath $target).Length
        if ($localSize -ne $e.Size) {
            $failures.Add("TAMANHO divergente: $($e.Path) (local $localSize, remoto $($e.Size))")
        }
    }
    if ($failures.Count -gt 0) {
        throw ("Validação final falhou:`n  " + ($failures -join "`n  "))
    }
    Write-Host "Validação final OK: $($entries.Count) arquivo(s) existem no destino e conferem em tamanho com o remoto."
} catch {
    if ($script:cancelRequested) {
        Write-Host ''
        Write-Host 'Cancelado (Ctrl+C). O já baixado permanece no destino para retomar na próxima execução.'
    } else {
        throw
    }
} finally {
    Write-Progress -Id 2 -Activity 'Arquivo' -Completed
    Write-Progress -Id 1 -Activity 'Download' -Completed
    $client.Dispose()
    $handler.Dispose()
    if ($null -ne $sha) { $sha.Dispose() }
    try { [Console]::CancelKeyPress -= $cancelHandler } catch {}
    $script:cts.Dispose()
}

if ($script:cancelRequested) { exit 130 }

Write-Host ''
$avgFinal = $sessionBytes / [Math]::Max(0.001, $sw.Elapsed.TotalSeconds)
Write-Host ('Concluído: {0} arquivo(s), {1} em {2:N1}s (média {3}) -> {4}' -f $entries.Count, (Format-Size ([int64]$grandTotal)), $sw.Elapsed.TotalSeconds, (Format-Rate $avgFinal), $Path)
