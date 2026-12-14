# Operate only on the image and paths owned by this instance of DiskFaultHarness.
$ErrorActionPreference = 'Stop'
$dir = $env:RUSTFS_E2E_VHD_DIR
$image = Join-Path $dir 'disk.vhdx'
$mount = Join-Path $dir 'mount'
$route = Join-Path $dir 'route'
$saved = Join-Path $dir 'original-route'
$physical = Join-Path $mount 'disk0'

function Get-FixtureImage {
    $found = @(Get-DiskImage -ImagePath $image)
    if ($found.Count -ne 1 -or $found[0].ImagePath -ne $image -or $found[0].Size -ne 512MB) {
        throw 'Unexpected image for private fixture'
    }
    $found[0]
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
        New-Item -ItemType Junction -Path $spare -Target $env:RUSTFS_E2E_SPARE_PARENT | Out-Null
        Switch-Route $spare $saved
    }
    'attach' {
        Mount-DiskImage -ImagePath $image -NoDriveLetter | Out-Null
        if (![IO.Directory]::Exists($physical)) {
            $part = Get-FixtureImage | Get-Disk | Get-Partition | Where-Object Type -eq 'IFS'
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
