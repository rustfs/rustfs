# Operate only on the image and paths owned by this instance of DiskFaultHarness.
$ErrorActionPreference = 'Stop'

function Resolve-LongPath([string]$Path) {
    $full = [IO.Path]::GetFullPath($Path)
    if ($full.StartsWith('\\?\UNC\', [StringComparison]::OrdinalIgnoreCase)) {
        $full = '\\' + $full.Substring(8)
    } elseif ($full.StartsWith('\\?\', [StringComparison]::Ordinal)) {
        $full = $full.Substring(4)
    }
    $root = [IO.Path]::GetPathRoot($full)
    if ([string]::IsNullOrEmpty($root)) {
        return $full
    }
    if ($root.Length -ge 2 -and $root[1] -eq ':') {
        $root = $root.Substring(0, 1).ToUpperInvariant() + $root.Substring(1)
    }
    $current = $root
    $rest = $full.Substring($root.Length).TrimEnd('\', '/')
    if ([string]::IsNullOrEmpty($rest)) {
        return $current
    }
    foreach ($segment in ($rest -split '[\\/]+')) {
        if ([string]::IsNullOrEmpty($segment)) { continue }
        $matched = $null
        try {
            $entries = @([IO.Directory]::GetFileSystemEntries($current, $segment))
            if ($entries.Count -eq 1) {
                $matched = $entries[0]
            }
        } catch {
        }
        $current = if ($matched) { $matched } else { [IO.Path]::Combine($current, $segment) }
    }
    $current
}

$dir = Resolve-LongPath $env:RUSTFS_E2E_VHD_DIR
$image = Join-Path $dir 'disk.vhdx'
$mount = Join-Path $dir 'mount'
$route = Join-Path $dir 'route'
$saved = Join-Path $dir 'original-route'
$physical = Join-Path $mount 'disk0'

function Get-FixtureImage {
    $found = @(Get-DiskImage -ImagePath $image | Where-Object { $null -ne $_ })
    if ($found.Count -ne 1) {
        throw 'Unexpected image for private fixture'
    }
    $img = $found[0]
    if ([string]::IsNullOrEmpty($img.ImagePath) -or (Resolve-LongPath $img.ImagePath) -ne $image) {
        throw 'Unexpected image for private fixture'
    }
    $validSize = if ($img.Attached) {
        $img.Size -eq 512MB
    } else {
        $null -eq $img.Size -or $img.Size -eq 0 -or $img.Size -eq 512MB
    }
    $validFileSize = $null -eq $img.FileSize -or $img.FileSize -gt 0
    if (!$validSize -or !$validFileSize) {
        throw 'Unexpected image for private fixture'
    }
    $img
}

function Wait-FixtureDisk($ImageObj, [string]$ErrorMessage) {
    for ($attempt = 0; $attempt -lt 50; $attempt++) {
        $disks = @($ImageObj | Get-Disk -ErrorAction SilentlyContinue | Where-Object { $null -ne $_ })
        if ($disks.Count -eq 1) {
            return $disks[0]
        }
        if ($disks.Count -gt 1) {
            break
        }
        Start-Sleep -Milliseconds 200
    }
    throw $ErrorMessage
}

function Wait-FixtureDataPartition($ImageObj) {
    for ($attempt = 0; $attempt -lt 50; $attempt++) {
        $parts = @(
            $ImageObj |
                Get-Disk -ErrorAction SilentlyContinue |
                Get-Partition -ErrorAction SilentlyContinue |
                Where-Object { $null -ne $_ -and $_.Type -eq 'IFS' }
        )
        if ($parts.Count -eq 1) {
            return $parts[0]
        }
        if ($parts.Count -gt 1) {
            break
        }
        Start-Sleep -Milliseconds 200
    }
    throw 'Missing private image data partition'
}

function Test-MountPathAttached($Partition) {
    if (![IO.Directory]::Exists($mount)) {
        return $false
    }
    $mountInfo = [IO.DirectoryInfo]::new($mount)
    if (($mountInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -eq 0) {
        return $false
    }
    foreach ($ap in @($Partition.AccessPaths)) {
        if ([string]::IsNullOrEmpty($ap) -or $ap.StartsWith('\\?\', [StringComparison]::Ordinal)) {
            continue
        }
        $normalized = Resolve-LongPath ($ap.TrimEnd('\', '/'))
        if ($normalized -ieq $mount) {
            return $true
        }
    }
    return $false
}

function Remove-HostTreeNoFollow([string]$RootPath) {
    if (![IO.Directory]::Exists($RootPath)) {
        return
    }
    $rootInfo = [IO.DirectoryInfo]::new($RootPath)
    if (($rootInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "Refusing to traverse reparse point: $RootPath"
    }
    foreach ($dirPath in [IO.Directory]::EnumerateDirectories($RootPath)) {
        Remove-HostTreeNoFollow $dirPath
        $dirInfo = [IO.DirectoryInfo]::new($dirPath)
        if (($dirInfo.Attributes -band [IO.FileAttributes]::ReadOnly) -ne 0) {
            $dirInfo.Attributes = $dirInfo.Attributes -band (-bnot [IO.FileAttributes]::ReadOnly)
        }
        [IO.Directory]::Delete($dirPath, $false)
    }
    foreach ($filePath in [IO.Directory]::EnumerateFiles($RootPath)) {
        $fileInfo = [IO.FileInfo]::new($filePath)
        if (($fileInfo.Attributes -band [IO.FileAttributes]::ReadOnly) -ne 0) {
            $fileInfo.Attributes = $fileInfo.Attributes -band (-bnot [IO.FileAttributes]::ReadOnly)
        }
        [IO.File]::Delete($filePath)
    }
}

function Clear-DetachedMountDir {
    if (![IO.Directory]::Exists($mount)) {
        [IO.Directory]::CreateDirectory($mount) | Out-Null
        return
    }
    $mountInfo = [IO.DirectoryInfo]::new($mount)
    if (($mountInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw 'Mount directory is unexpectedly a reparse point while detached'
    }
    Remove-HostTreeNoFollow $mount
}

function Invoke-DiskPartCreate([string]$ImagePath) {
    $command = 'create vdisk file="' + $ImagePath + '" maximum=512 type=expandable'
    if ($command -match '[^\x00-\x7f]') { throw 'DiskPart requires an ASCII fixture path' }

    # Microsoft Learn requires at least 15 seconds between DiskPart scripts for
    # complete shutdown of the previous execution. Serialize across processes
    # and enforce the cooldown from the previous DiskPart exit timestamp.
    $cooldownTicks = [TimeSpan]::FromSeconds(15).Ticks
    $stampPath = Join-Path ([IO.Path]::GetTempPath()) 'rustfs-e2e-diskpart.last-exit'
    $mutex = $null
    $acquired = $false
    try {
        try {
            $mutex = [System.Threading.Mutex]::new($false, 'Global\RustfsE2eDiskPartLock')
        } catch [System.UnauthorizedAccessException] {
            $mutex = [System.Threading.Mutex]::new($false, 'Local\RustfsE2eDiskPartLock')
        }

        $waitUntilTicks = $null
        try {
            $acquired = $mutex.WaitOne()
        } catch [System.Threading.AbandonedMutexException] {
            $acquired = $true
            # Previous holder died inside the critical section; enforce a full cooldown.
            $waitUntilTicks = [DateTime]::UtcNow.Ticks + $cooldownTicks
        }

        if ($null -eq $waitUntilTicks -and (Test-Path -LiteralPath $stampPath -PathType Leaf)) {
            $raw = ([IO.File]::ReadAllText($stampPath)).Trim()
            [long]$lastTicks = 0
            if ([long]::TryParse($raw, [Globalization.NumberStyles]::Integer, [Globalization.CultureInfo]::InvariantCulture, [ref]$lastTicks)) {
                $nowTicks = [DateTime]::UtcNow.Ticks
                if ($lastTicks -gt $nowTicks) {
                    $waitUntilTicks = $nowTicks + $cooldownTicks
                } else {
                    $waitUntilTicks = $lastTicks + $cooldownTicks
                }
            } else {
                $waitUntilTicks = [DateTime]::UtcNow.Ticks + $cooldownTicks
            }
        }

        if ($null -ne $waitUntilTicks) {
            while ($true) {
                $remainingTicks = $waitUntilTicks - [DateTime]::UtcNow.Ticks
                if ($remainingTicks -le 0) {
                    break
                }
                $waitMs = [int][Math]::Max(1, [Math]::Ceiling($remainingTicks / [double][TimeSpan]::TicksPerMillisecond))
                Start-Sleep -Milliseconds $waitMs
            }
        }

        try {
            [IO.File]::WriteAllText($stampPath, [DateTime]::UtcNow.Ticks.ToString([Globalization.CultureInfo]::InvariantCulture))
            @($command, 'exit') | & "$env:SystemRoot\System32\diskpart.exe"
            if ($LASTEXITCODE -ne 0 -or !(Test-Path -LiteralPath $ImagePath -PathType Leaf)) {
                throw 'Could not create private VHDX'
            }
        } finally {
            try {
                [IO.File]::WriteAllText($stampPath, [DateTime]::UtcNow.Ticks.ToString([Globalization.CultureInfo]::InvariantCulture))
            } catch {
            }
        }
    } finally {
        if ($acquired -and $null -ne $mutex) {
            try { $mutex.ReleaseMutex() } catch {}
        }
        if ($null -ne $mutex) {
            $mutex.Dispose()
        }
    }
}

function Switch-Route($newRoute, $parkedRoute) {
    [IO.Directory]::Move($route, $parkedRoute)
    try { [IO.Directory]::Move($newRoute, $route) }
    catch { [IO.Directory]::Move($parkedRoute, $route); throw }
}

switch ($env:RUSTFS_E2E_VHD_OP) {
    'secure' {
        if (Test-Path -LiteralPath $dir) { throw 'Private directory already exists' }
        $user = [Security.Principal.WindowsIdentity]::GetCurrent().User
        $system = [Security.Principal.SecurityIdentifier]::new('S-1-5-18')
        $acl = [Security.AccessControl.DirectorySecurity]::new()
        $acl.SetOwner($user)
        $acl.SetAccessRuleProtection($true, $false)
        foreach ($sid in @($user, $system)) {
            $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
                $sid, 'FullControl', 'ContainerInherit, ObjectInherit', 'None', 'Allow'))
        }
        [IO.Directory]::CreateDirectory($dir, $acl) | Out-Null
    }
    'verify-private' {
        $user = [Security.Principal.WindowsIdentity]::GetCurrent().User
        $acl = Get-Acl -LiteralPath $dir
        $sidType = [Security.Principal.SecurityIdentifier]
        $rules = $acl.GetAccessRules($true, $true, $sidType)
        if (!$acl.AreAccessRulesProtected -or $acl.GetOwner($sidType).Value -ne $user.Value -or
            @($rules | Where-Object { $_.IdentityReference.Value -notin @($user.Value, 'S-1-5-18') }).Count -ne 0 -or
            @([IO.Directory]::EnumerateFileSystemEntries($dir)).Count -ne 0) {
            throw 'Private directory must be empty and restricted to this account and SYSTEM'
        }
    }
    'create' {
        [IO.Directory]::CreateDirectory($mount) | Out-Null
        Invoke-DiskPartCreate $image
        Mount-DiskImage -ImagePath $image -NoDriveLetter | Out-Null
        $mounted = Get-FixtureImage
        if (!$mounted.Attached) { throw 'New image was not attached' }
        $disk = Wait-FixtureDisk $mounted 'Unexpected disk for new fixture image'
        if ($disk.IsBoot -or $disk.IsSystem -or $disk.PartitionStyle -ne 'RAW' -or $disk.Size -ne 512MB) {
            throw 'Unexpected disk for new fixture image'
        }
        $part = Initialize-Disk -InputObject $disk -PartitionStyle MBR -PassThru |
            New-Partition -UseMaximumSize
        Format-Volume -Partition $part -FileSystem NTFS -NewFileSystemLabel RustFSTest -Force -Confirm:$false | Out-Null
        Add-PartitionAccessPath -InputObject $part -AccessPath $mount
        [IO.Directory]::CreateDirectory($physical) | Out-Null
        New-Item -ItemType Junction -Path $route -Target $mount | Out-Null
    }
    'detach' {
        Get-FixtureImage | Dismount-DiskImage | Out-Null
        if ((Get-FixtureImage).Attached -or [IO.File]::Exists((Join-Path $physical '.rustfs.sys\format.json'))) {
            throw 'Original medium is still available'
        }
    }
    'stage-recreated' {
        # Only the writer-race test opens a replacement tree. The ordinary offline
        # interval keeps the junction pointing at the missing original medium.
        if ((Get-FixtureImage).Attached) { throw 'Original disk must be detached' }
        if ([IO.Directory]::Exists($saved)) { throw 'Replacement route is already staged' }
        $spare = Join-Path $dir 'spare-route'
        $spareTarget = Resolve-LongPath $env:RUSTFS_E2E_SPARE_PARENT
        New-Item -ItemType Junction -Path $spare -Target $spareTarget | Out-Null
        try {
            Switch-Route $spare $saved
        } catch {
            $err = $_
            try {
                if ([IO.Directory]::Exists($spare)) {
                    [IO.Directory]::Delete($spare, $false)
                }
            } catch {
            }
            throw $err
        }
    }
    'attach' {
        Mount-DiskImage -ImagePath $image -NoDriveLetter | Out-Null
        $attached = Get-FixtureImage
        if (!$attached.Attached) { throw 'Private image was not attached' }
        $part = Wait-FixtureDataPartition $attached
        if (!(Test-MountPathAttached $part) -and [IO.Directory]::Exists($mount)) {
            $mountInfo = [IO.DirectoryInfo]::new($mount)
            if (($mountInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
                # Give MountMgr a brief window to finish populating AccessPaths
                # before replacing the stale mount-point reparse point.
                for ($poll = 0; $poll -lt 5; $poll++) {
                    Start-Sleep -Milliseconds 100
                    $part = Wait-FixtureDataPartition (Get-FixtureImage)
                    if (Test-MountPathAttached $part) {
                        break
                    }
                }
            }
        }
        if (!(Test-MountPathAttached $part)) {
            # While detached, degraded writes against the server's pinned mount path
            # can recreate host-side skeleton trees under $mount; clear them once we
            # have verified $mount is an unattached ordinary directory. If an
            # unattached mount-point reparse point remains from detach, remove only
            # the reparse point entry itself so Add-PartitionAccessPath can rebind.
            for ($attempt = 0; $attempt -lt 3; $attempt++) {
                if ($attempt -gt 0) {
                    $part = Wait-FixtureDataPartition (Get-FixtureImage)
                    if (Test-MountPathAttached $part) {
                        break
                    }
                }
                try {
                    if ([IO.Directory]::Exists($mount) -and
                        (([IO.DirectoryInfo]::new($mount).Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0)) {
                        if (Test-MountPathAttached $part) {
                            break
                        }
                        [IO.Directory]::Delete($mount, $false)
                        [IO.Directory]::CreateDirectory($mount) | Out-Null
                    } else {
                        Clear-DetachedMountDir
                    }
                    Add-PartitionAccessPath -InputObject $part -AccessPath $mount -ErrorAction Stop
                    break
                } catch {
                    $err = $_
                    $part = Wait-FixtureDataPartition (Get-FixtureImage)
                    if (Test-MountPathAttached $part) {
                        break
                    }
                    if ($attempt -eq 2) { throw $err }
                    Start-Sleep -Milliseconds 100
                }
            }
        }
        if (![IO.Directory]::Exists($physical)) { throw 'Private image data directory missing after attach' }
        if ([IO.Directory]::Exists($saved)) {
            $usedSpare = Join-Path $dir 'used-spare-route'
            if ([IO.Directory]::Exists($usedSpare)) {
                $usedSpareInfo = [IO.DirectoryInfo]::new($usedSpare)
                if (($usedSpareInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -eq 0) {
                    throw 'Unexpected non-reparse directory at used-spare-route'
                }
                [IO.Directory]::Delete($usedSpare, $false)
            }
            Switch-Route $saved $usedSpare
        }
    }
    'cleanup' {
        if (Test-Path -LiteralPath $image -PathType Leaf) {
            $found = @()
            try {
                $found = @(Get-DiskImage -ImagePath $image -ErrorAction Stop | Where-Object { $null -ne $_ })
            } catch {
                # A partial/0-byte/corrupt VHDX from an aborted create cannot stay attached;
                # attempt best-effort dismount so Rust cleanup can remove disk.vhdx.
                try { Dismount-DiskImage -ImagePath $image -ErrorAction SilentlyContinue | Out-Null } catch {}
                $found = @()
            }
            foreach ($img in $found) {
                if ($img.Attached) {
                    $img | Dismount-DiskImage | Out-Null
                    $stillAttached = @(Get-DiskImage -ImagePath $image -ErrorAction Stop | Where-Object { $null -ne $_ -and $_.Attached })
                    if ($stillAttached.Count -gt 0) { throw 'Private image is still attached' }
                }
            }
        }
        if ([IO.Directory]::Exists($mount)) {
            $mountInfo = [IO.DirectoryInfo]::new($mount)
            if (($mountInfo.Attributes -band [IO.FileAttributes]::ReparsePoint) -eq 0) {
                Remove-HostTreeNoFollow $mount
            }
        }
    }
    default { throw 'Unknown fixture operation' }
}
