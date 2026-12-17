<#
=============================================================================
 pc_wm_w.ps1 · ORDENADOR 1: OFICINA METEOROLÓGICA (WM_W)

 Release 2: WM_W va en el PC 1 del laboratorio, junto a los operarios
 (pc_operarios.ps1). Consulta OpenWeather cada 4 s y avisa a API_Central
 (en Railway) de las alertas de helada o lluvia.

 Este script, en este ordenador:
   1. comprueba Docker y que API_Central responde;
   2. prepara la carpeta wm_w_datos\ (ciudades y claves de ESTE PC, que
      nunca se suben al repositorio);
   3. construye la imagen y abre una ventana con WM_W y su menú.

 USO (en PowerShell, desde la raíz del repo)
   powershell -ExecutionPolicy Bypass -File scripts\pc_wm_w.ps1
   powershell -ExecutionPolicy Bypass -File scripts\pc_wm_w.ps1 -Api https://otra-direccion
   powershell -ExecutionPolicy Bypass -File scripts\pc_wm_w.ps1 -Parar

 Claves: de claves.txt (en la carpeta del repo, fuera de Git) si está; si
 no, la primera vez el script las pregunta y las guarda en wm_w_datos\:
   wm_w_datos\openweather.key   API key de OpenWeather (openweathermap.org)
   wm_w_datos\wm_api.key        WM_API_KEY de API_Central (la de Railway)

 Ciudades: wm_w_datos\ciudades.txt, una WS por línea:  WS-01 = Alicante,ES
 Se pueden cambiar EN CALIENTE de dos formas, sin reiniciar nada:
   - desde el menú de la ventana de WM_W (opción 2), o
   - editando wm_w_datos\ciudades.txt con el Bloc de notas y guardando.
=============================================================================
#>
param(
    # Dominio público de API_Central (wm-api) en Railway
    [string]$Api = 'https://wm-api-production-67844574.up.railway.app',
    # Para y borra WM_W de este ordenador
    [switch]$Parar
)

$ErrorActionPreference = 'Continue'
$RepoUrl = 'https://github.com/ral44-ua/watermanagement-sd'
$Nombre = 'wmw'

# --------------------------------- Mensajes ----------------------------------
function Info([string]$t)  { Write-Host "==> $t" -ForegroundColor Cyan }
function Ok([string]$t)    { Write-Host " OK $t" -ForegroundColor Green }
function Aviso([string]$t) { Write-Host "AVISO $t" -ForegroundColor Yellow }
function Fallo([string]$t) {
    Write-Host "ERROR $t" -ForegroundColor Red
    Read-Host 'Pulsa Enter para salir' | Out-Null
    exit 1
}
function Q([string]$s) { "'" + ($s -replace "'", "''") + "'" }

function DockerListo {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { Fallo 'Falta Docker. Instala Docker Desktop.' }
    docker info *> $null
    if ($LASTEXITCODE -ne 0) { Fallo 'Docker no responde: abre Docker Desktop y espera a que arranque.' }
}

# Guarda un texto en UTF-8 sin BOM (Python lee mal el BOM de Windows).
function Guardar([string]$ruta, [string]$texto) {
    [IO.File]::WriteAllText($ruta, $texto, (New-Object Text.UTF8Encoding $false))
}

# Lee una clave de un fichero; si no existe, la pregunta (sin enseñarla en
# pantalla) y la guarda para la próxima vez.
function Clave([string]$ruta, [string]$pregunta) {
    if (Test-Path $ruta) { return (Get-Content $ruta -TotalCount 1).Trim() }
    $segura = Read-Host $pregunta -AsSecureString
    $texto = [Runtime.InteropServices.Marshal]::PtrToStringAuto(
        [Runtime.InteropServices.Marshal]::SecureStringToBSTR($segura)).Trim()
    if (-not $texto) { Fallo 'No se ha escrito ninguna clave.' }
    Guardar $ruta ($texto + "`n")
    return $texto
}

# ---------------------------------- Parar ------------------------------------
if ($Parar) {
    DockerListo
    docker rm -f $Nombre *> $null
    Ok 'WM_W parada'
    exit 0
}

# ------------------------------ Comprobaciones -------------------------------
if ($Api -notmatch '^https?://[A-Za-z0-9._:-]+/?$') { Fallo "'$Api' no es una URL válida (https://...)." }
Info 'Comprobando requisitos'
DockerListo; Ok 'Docker en marcha'
try {
    Invoke-RestMethod -Uri ($Api.TrimEnd('/') + '/') -TimeoutSec 10 | Out-Null
    Ok "API_Central responde en $Api"
} catch {
    # No se para: WM_W reintenta sola cada 4 s y avisa en su ventana.
    Aviso "API_Central no responde en $Api. WM_W arrancará igual y reintentará cada 4 s."
}

# --------------------------------- Código ------------------------------------
$Root = Split-Path -Parent $PSScriptRoot
if (-not ((Test-Path (Join-Path $Root 'WM_W')) -and (Test-Path (Join-Path $Root 'common')))) {
    if (-not (Get-Command git -ErrorAction SilentlyContinue)) { Fallo 'Falta git para descargar el repositorio.' }
    $Root = Join-Path $HOME 'watermanagement-sd'
    if (-not (Test-Path (Join-Path $Root '.git'))) {
        Info "Descargando el repositorio en $Root"
        git clone --depth 1 $RepoUrl $Root
        if ($LASTEXITCODE -ne 0) { Fallo 'No se pudo descargar el repositorio.' }
    }
}
if (Get-Command git -ErrorAction SilentlyContinue) {
    git -C $Root pull --ff-only *> $null
    if ($LASTEXITCODE -eq 0) { Ok 'Código al día' } else { Aviso 'Sin git pull: se usa el código que hay' }
}

# ------------------------------- Datos y claves ------------------------------
$Datos = Join-Path $Root 'wm_w_datos'
New-Item -ItemType Directory -Force -Path $Datos | Out-Null
$Ciudades = Join-Path $Datos 'ciudades.txt'
if (-not (Test-Path $Ciudades)) {
    # Ejemplo de partida: dos WS en Alicante (buen tiempo, normalmente).
    Guardar $Ciudades "# Ciudad de cada estación de riego (se aplica sin reiniciar)`nWS-01 = Alicante,ES`nWS-02 = Alicante,ES`n"
    Ok "Creado $Ciudades (WS-01 y WS-02 en Alicante)"
}
# Claves del fichero claves.txt (NO está en Git: el repositorio es público).
# Se copia a mano a la carpeta del repo (USB...). Formato, una por línea:
#   WM_REGISTRY_API_KEY = ...      (# para comentarios)
# Si no está, el script pregunta las claves como siempre.
function LeerClaves {
    $t = @{}
    foreach ($d in @((Split-Path -Parent $PSScriptRoot), (Get-Location).Path)) {
        $f = Join-Path $d 'claves.txt'
        if (Test-Path $f) {
            foreach ($l in (Get-Content $f -Encoding UTF8)) {
                if ($l -match '^\s*([A-Z_]+)\s*=\s*(\S+)\s*$') { $t[$Matches[1]] = $Matches[2] }
            }
            Ok "Claves leídas de $f"
            break
        }
    }
    return $t
}

$Claves = LeerClaves
$ClaveOw = if ($Claves['OPENWEATHER_API_KEY']) { $Claves['OPENWEATHER_API_KEY'] }
           else { Clave (Join-Path $Datos 'openweather.key') 'API key de OpenWeather' }
$ClaveApi = if ($Claves['WM_API_KEY']) { $Claves['WM_API_KEY'] }
            else { Clave (Join-Path $Datos 'wm_api.key') 'WM_API_KEY de API_Central' }
Ok 'Claves listas (de claves.txt o de wm_w_datos\, nunca del repositorio)'

# --------------------------------- Imagen ------------------------------------
Info 'Construyendo la imagen (la primera vez tarda un poco)'
docker build -q -f (Join-Path $Root 'WM_W\Dockerfile') -t wm-w $Root | Out-Null
if ($LASTEXITCODE -ne 0) { Fallo 'No se pudo construir la imagen de WM_W.' }
Ok 'Imagen wm-w'

# ---------------------------------- WM_W -------------------------------------
docker rm -f $Nombre *> $null
# Las claves van como variables del contenedor (-e), no en la línea de WM_W:
# así no aparecen en la lista de procesos. La carpeta wm_w_datos se monta en
# /datos: el contenedor ve los cambios de ciudades.txt al momento.
$cmd = "docker run -it --rm --name $Nombre -v $(Q ($Datos + ':/datos')) " +
       "-e OPENWEATHER_API_KEY=$(Q $ClaveOw) -e WM_API_KEY=$(Q $ClaveApi) wm-w $(Q $Api)"
$PsExe = (Get-Process -Id $PID).Path
$s = @"
`$Host.UI.RawUI.WindowTitle = 'WM_W · Oficina meteorológica'
Write-Host 'WM_W · Oficina meteorológica' -ForegroundColor Cyan
$cmd
Write-Host ''
Write-Host 'WM_W ha terminado. Puedes cerrar esta ventana.' -ForegroundColor Yellow
"@
$enc = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($s))
Start-Process -FilePath $PsExe -ArgumentList '-NoExit', '-NoProfile', '-EncodedCommand', $enc | Out-Null

$fin = (Get-Date).AddSeconds(30)
while (-not (docker ps -q -f "name=^$Nombre$") -and (Get-Date) -lt $fin) { Start-Sleep -Seconds 1 }
if (docker ps -q -f "name=^$Nombre$") { Ok 'WM_W en marcha' } else { Aviso 'WM_W no está en marcha: mira su ventana.' }

Write-Host ''
Write-Host '   En la ventana de WM_W: 1 = ver ciudades y clima, 2 = añadir o cambiar la'
Write-Host '   ciudad de una WS, 3 = quitar una WS. También vale editar y guardar:'
Write-Host "   $Ciudades"
Write-Host '   Una ciudad bajo cero (p. ej. WS-01 = Oslo,NO en invierno) para la WS.'
Write-Host '   Para pararla:  powershell -ExecutionPolicy Bypass -File scripts\pc_wm_w.ps1 -Parar'
