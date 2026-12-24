# Invoke from the infra root with the native x64 MSVC developer environment active.
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$logs = New-Item -ItemType Directory -Force build/windows-lite-logs
$deps = New-Item -ItemType Directory -Force (Join-Path $env:RUNNER_TEMP 'bbt-lite-deps')
$env:BBT_COROUTINE_SOURCE_DIR = (Resolve-Path build/coroutine-pin).Path
$env:BBT_PROTOBUF_PREFIX = (New-Item -ItemType Directory -Force (Join-Path $deps.FullName 'protobuf')).FullName
$boost = Join-Path $deps.FullName 'boost'
$archive = Join-Path $deps.FullName 'openssl-3.5.10.zip'
$ssl = Join-Path $deps.FullName 'openssl'

function Invoke-Logged([string]$Log, [string]$Executable, [string[]]$Arguments) {
    & $Executable @Arguments 2>&1 | Tee-Object -FilePath (Join-Path $logs.FullName $Log)
    if ($LASTEXITCODE -ne 0) { throw "$Executable exited with $LASTEXITCODE (see $Log)" }
}

Invoke-Logged toolchain.log where.exe @('cl', 'ninja', 'dumpbin')
$boostScript = Join-Path $env:BBT_COROUTINE_SOURCE_DIR 'scripts/ci/prepare_boost.ps1'
& $boostScript -Prefix $boost -Jobs 2 -Variant release 2>&1 |
    Tee-Object -FilePath (Join-Path $logs.FullName 'boost.log')
if (-not (Test-Path (Join-Path $boost 'lib/cmake/Boost-1.90.0/BoostConfig.cmake'))) {
    throw 'Boost 1.90.0 prefix was not produced'
}

$pool = 'https://archive.ubuntu.com/ubuntu/pool/main/p/protobuf'
foreach ($name in @('protobuf_3.21.12.orig.tar.gz', 'protobuf_3.21.12-15ubuntu1.debian.tar.xz')) {
    # CMake validates both archive digests before extraction or running any code from them.
    Invoke-WebRequest -Uri "$pool/$name" -OutFile (Join-Path $env:BBT_PROTOBUF_PREFIX $name) -MaximumRetryCount 2
}
Invoke-WebRequest -Uri 'https://download.firedaemon.com/FireDaemon-OpenSSL/openssl-3.5.10.zip' `
    -OutFile $archive -MaximumRetryCount 2
if ((Get-FileHash -Algorithm SHA256 $archive).Hash -ne '4526dede16e734b270873920ff5c49b3902bdc00c63dd8fb140e76d225553c98') {
    throw 'OpenSSL 3.5.10 archive SHA256 mismatch'
}
Expand-Archive -LiteralPath $archive -DestinationPath $ssl
$sslRoot = Join-Path $ssl 'x64'
$sslBin = Join-Path $sslRoot 'bin'
$env:PATH = "$sslBin;$env:PATH"
$build = 'build/windows-lite'
$graph = Join-Path $logs.FullName 'variants.dot'
Invoke-Logged configure.log cmake @('--preset', 'windows-lite', "--graphviz=$graph", "-DCMAKE_PREFIX_PATH=$boost", "-DOPENSSL_ROOT_DIR=$sslRoot")
Invoke-Logged build.log cmake @('--build', '--preset', 'windows-lite', '--target',
    'infra_lite_tcp_consumer', 'infra_lite_http_consumer', 'infra_lite_rpc_consumer',
    'bbt_infra_header_selfcheck', 'bbt_infra_export_header_selfcheck', 'bbt_infra_common_header_selfcheck',
    'bbt_infra_net_header_selfcheck', 'bbt_infra_http_net_header_selfcheck',
    'bbt_infra_rpc_net_header_selfcheck', 'bbt_infra_rpc_public_header_leak_check')
Invoke-Logged closure.log python @('scripts/ci/check_shared_variant.py', '--variant', 'lite',
    '--library', "$build/bbt_infra_lite.dll", '--graph', $graph, '--closure', "$build/bbt_infra_lite-Release-closure.txt")
Invoke-Logged ctest.log ctest @('--test-dir', $build, '--no-tests=error', '--output-on-failure', '-j1',
    '-L', '^variant-smoke$', '--output-junit', (Join-Path $logs.FullName 'junit.xml'))

# This ephemeral loopback identity is not deployed or uploaded with the logs.
$cert = Join-Path $deps.FullName 'loopback.pem'
$key = Join-Path $deps.FullName 'loopback-key.pem'
$sslConfig = Join-Path $ssl 'ssl/openssl.cnf'
Invoke-Logged tls-setup.log (Join-Path $sslBin 'openssl.exe') @('req', '-config', $sslConfig, '-x509', '-newkey', 'rsa:2048', '-noenc',
    '-days', '1', '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1', '-out', $cert, '-keyout', $key)
Invoke-Logged tls.log "$build/infra_lite_http_consumer.exe" @($cert, $key)
