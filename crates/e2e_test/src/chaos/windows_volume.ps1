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
        $command = 'create vdisk file="' + $image + '" maximum=512 type=expandable'
        if ($command -match '[^\x00-\x7f]') { throw 'DiskPart requires an ASCII fixture path' }
        @($command, 'exit') | & "$env:SystemRoot\System32\diskpart.exe"
        if ($LASTEXITCODE -ne 0 -or !(Test-Path -LiteralPath $image -PathType Leaf)) { throw 'Could not create private VHDX' }
        Mount-DiskImage -ImagePath $image -NoDriveLetter | Out-Null
        $mounted = Get-FixtureImage
        if (!$mounted.Attached) { throw 'New image was not attached' }
        $disk = $mounted | Get-Disk
        if (@($disk).Count -ne 1 -or $disk.IsBoot -or $disk.IsSystem -or $disk.PartitionStyle -ne 'RAW' -or $disk.Size -ne 512MB) {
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
        $spare = Join-Path $dir 'spare-route'
        $spareTarget = Resolve-LongPath $env:RUSTFS_E2E_SPARE_PARENT
        New-Item -ItemType Junction -Path $spare -Target $spareTarget | Out-Null
        Switch-Route $spare $saved
    }
    'attach' {
        Mount-DiskImage -ImagePath $image -NoDriveLetter | Out-Null
        $attached = Get-FixtureImage
        if (!$attached.Attached) { throw 'Private image was not attached' }
        if (![IO.Directory]::Exists($physical)) {
            $part = $attached | Get-Disk | Get-Partition | Where-Object Type -eq 'IFS'
            if (@($part).Count -ne 1) { throw 'Missing private image data partition' }
            Add-PartitionAccessPath -InputObject $part -AccessPath $mount
        }
        if ([IO.Directory]::Exists($saved)) {
            Switch-Route $saved (Join-Path $dir 'used-spare-route')
        }
    }
    'cleanup' {
        if ((Test-Path -LiteralPath $image -PathType Leaf) -and (Get-FixtureImage).Attached) {
            Get-FixtureImage | Dismount-DiskImage | Out-Null
            if ((Get-FixtureImage).Attached) { throw 'Private image is still attached' }
        }
    }
    default { throw 'Unknown fixture operation' }
}
