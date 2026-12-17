# WaterManagement · SD 26/27 (Release 2: API REST y seguridad)

Simulación de una red de riego de parques. Una central (**WM_Central**)
registra, vigila y controla estaciones de riego (**WM_WS**, formadas por un
Monitor y un Engine), y los operarios (**WM_FO**) piden riegos. La Release 2
añade:

- **WM_Registry:** API REST por HTTPS para dar de alta y de baja estaciones.
  Devuelve un token caducable.
- **Seguridad:** la estación se autentica en CENTRAL con ese token por un
  socket TLS y recibe una clave AES-256-GCM propia. Todo lo que va entre
  CENTRAL y la estación va cifrado con ella. CENTRAL puede restaurar
  (revocar) claves y guarda un registro de auditoría.
- **API_Central:** API REST pública con el estado de estaciones, operarios
  y riegos. WM_W la usa para mandar el clima y las alertas.
- **WM_W:** consulta OpenWeather cada 4 s y para las estaciones con helada
  o lluvia.
- **Front:** página web de monitorización (Node.js) que se puede abrir en
  varios navegadores a la vez.

Python 3.9+ (Docker: 3.12), Kafka con `confluent-kafka`, SQLite, Flask y
Node.js. Autores: ver `Nombres.txt`. Prompts de IA usados: carpeta `prompts/`.

## Dónde corre cada parte

```
Railway (cloud)   WM_Central + SQLite · Kafka · WM_Registry · API_Central · Front
PC 1 (aula)       WM_FO (varios operarios) · WM_W
PC 2 (aula)       WM_WS: Monitor (WM_WS_M) + Engine (WM_WS_E), varias estaciones

Monitor  --TLS + AES (sockets)--> WM_Central     Monitor --HTTPS--> WM_Registry
Engine   --Kafka + AES----------> WM_Central     WM_FO   --Kafka (sin cifrar)--> WM_Central
WM_W     --HTTPS--> API_Central --red interna--> WM_Central
Navegador --HTTPS--> Front --red interna--> API_Central
WM_Registry --red interna (avisos de alta y baja)--> WM_Central
```

## Estructura

```
WM_Central/      CENTRAL: sockets TLS, Kafka, BD, estados, claves, auditoría, panel web
WM_WS/WS_M/      Monitor de una WS (WM_WS_M.py) + Dockerfile
WM_WS/WS_E/      Engine de una WS (WM_WS_E.py) + Dockerfile
WM_FO/           Aplicación del operario (WM_FO.py, peticiones.txt) + Dockerfile
WM_Registry/     Alta y baja de las WS (API REST, HTTPS) + Dockerfile
API_Central/     API REST pública (Front, Postman, WM_W) + Dockerfile
WM_W/            Oficina meteorológica (OpenWeather cada 4 s) + Dockerfile
WM_Front/        Página de monitorización (Node.js + Express) + Dockerfile y tests
common/          Código compartido: tramas, mensajes Kafka, cifrado AES, tokens
certs/           Certificado PÚBLICO de CENTRAL (la clave privada nunca se sube)
scripts/         Scripts de los PCs del aula y utilidades de prueba
tests/           Tests (pytest), sin necesidad de Kafka
docs/            Guía de despliegue en Railway
prompts/         Prompts de IA usados (obligatorio)
```

Todos los módulos de Python se ejecutan **desde la raíz** del repositorio
(`python -m carpeta.Modulo ...`) para que funcione `from common import ...`.
Las imágenes de Docker se construyen también desde la raíz.

## 1. Parte cloud (Railway)

Cinco servicios en el proyecto de Railway, todos desde la rama `main` salvo
Kafka, que es una imagen. Cada `push` a `main` redespliega los servicios
cuyos ficheros cambian (CI/CD VS Code → GitHub → Railway). Paso a paso, con
todas las variables, en [`docs/railway.md`](docs/railway.md).

| Servicio | Dirección | Lo usan |
|---|---|---|
| Front | https://wm-front-production-2c1b1499.up.railway.app | Navegador |
| API_Central | https://wm-api-production-67844574.up.railway.app | Front, WM_W, Postman |
| WM_Registry | https://wm-registry-production-839f7a6a.up.railway.app | Monitores, Postman |
| Panel de CENTRAL | https://watermanagement-sd-production-447e.up.railway.app | Profesor (pide contraseña) |
| CENTRAL (sockets, TCP proxy) | `yamanote.proxy.rlwy.net:24727` | Monitores |
| Kafka (TCP proxy) | `thomas.proxy.rlwy.net:37949` | Engines y operarios |

**Secretos:** solo en las variables de Railway. Los genera Railway
(`${{secret(N)}}`) y los demás servicios los referencian, así que siempre
coinciden. Ninguno está en el repositorio, que es público.

**Red:** eduroam bloquea los puertos de los TCP proxy (Kafka y sockets de
CENTRAL). En el aula hay que conectarse por cable o con los datos del móvil.
Para comprobarlo (tiene que salir `True`):

```powershell
(Test-NetConnection thomas.proxy.rlwy.net -Port 37949).TcpTestSucceeded
```

## 2. Laboratorio con Docker

En los dos PCs: Docker Desktop abierto, el repositorio (clonado o el ZIP de
GitHub) y el fichero **`claves.txt`** en la carpeta del repositorio. Ese
fichero no está en Git (lo llevamos en un USB) y tiene una clave por línea:

```
WM_REGISTRY_API_KEY = ...
WM_API_KEY = ...
OPENWEATHER_API_KEY = ...
```

Los scripts lo leen solos; si no está, preguntan las claves. Construyen las
imágenes y abren una ventana por programa. Las direcciones de Railway ya
vienen puestas (se cambian con `-Central`, `-Kafka`, `-Registry` y `-Api`).

### PC 2 · estaciones (primero)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\pc_estaciones.ps1 -Numero 2
```

Abre el Monitor y el Engine de WS-01 y WS-02. La primera vez, en el menú de
cada Monitor: `1` (alta en WM_Registry). Después se autentica solo, también
al relanzarlo: el token queda en su volumen.

- Más estaciones: `-Numero 5` (de 1 a 10), o una concreta sin tocar las
  demás: `-Estaciones 'WS-03|Central Park'`.
- Parar y borrar las de este PC: `-Parar`. Ver qué haría sin arrancar nada:
  `-Simular`.

### PC 1 · operarios y WM_W

```powershell
powershell -ExecutionPolicy Bypass -File scripts\pc_operarios.ps1 -Numero 2 -Estaciones 2
powershell -ExecutionPolicy Bypass -File scripts\pc_wm_w.ps1
```

- `pc_operarios.ps1` genera un fichero de peticiones para cada operario
  (`peticiones_generadas\peticiones_FO-01.txt`, una línea por estación,
  `WS-01#10`) y se lo pasa con `--fichero`. Con el operario en marcha, la
  opción `3` de su menú lanza otro (`peticiones/peticiones_FO-01.txt`, o
  cualquiera que se deje en esa carpeta). Opciones: `-Segundos 15`,
  `-Vueltas 2`, `-Manual` (sin fichero), `-Kafka host:puerto`, `-Simular`
  y `-Parar`.
- `pc_wm_w.ps1` crea `wm_w_datos\ciudades.txt` (`WS-01 = Alicante,ES`, una
  WS por línea). Se cambia en caliente desde el menú de WM_W o editando el
  fichero: no hay que reiniciar nada. `-Parar` lo detiene.

### Sin scripts (docker run a mano)

Desde la raíz del repositorio. `CENTRAL`, `KAFKA`, `REGISTRY` y `API` son
las direcciones de la tabla de arriba e `IP_DEL_PC` la de este PC
(`ipconfig`). Las claves van en variables, no en la orden:
`$env:WM_REGISTRY_API_KEY = '...'`.

```powershell
docker build -f WM_WS/WS_M/Dockerfile -t wm-ws-m .
docker build -f WM_WS/WS_E/Dockerfile -t wm-ws-e .
docker build -f WM_FO/Dockerfile -t wm-fo .
docker build -f WM_W/Dockerfile -t wm-w .
docker network create wm

# PC 2: cada estación, primero el Monitor y después su Engine
docker run -it --rm --name ws01-m --network wm -v wm-ws01m:/datos -e WM_REGISTRY_API_KEY wm-ws-m 9100 CENTRAL WS-01 --ubicacion "River Park" --registry REGISTRY --ip IP_DEL_PC
docker run -it --rm --name ws01-e --network wm -v wm-ws01:/datos wm-ws-e KAFKA ws01-m:9100

# PC 1: operarios (un FO-<número> nuevo se da de alta solo) y WM_W
docker run -it --rm wm-fo KAFKA FO-12 --ip IP_DEL_PC
docker run -it --rm wm-fo KAFKA FO-07 --fichero WM_FO/peticiones.txt --ip IP_DEL_PC
docker run -it --rm --name wmw -v ${PWD}\wm_w_datos:/datos -e OPENWEATHER_API_KEY -e WM_API_KEY wm-w API
```

### Sin Docker (para desarrollo)

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

docker compose up -d                                  # Kafka local
python -m WM_Central.WM_Central 9000 127.0.0.1:9092   # panel en http://127.0.0.1:8080; necesita
                                                      # WM_TOKEN_SECRET, WM_CLAVE_MAESTRA, WM_INTERNO_CLAVE
                                                      # y la clave privada TLS (--key o WM_CENTRAL_KEY_PEM)
python -m WM_Registry.WM_Registry --puerto 8443        # con WM_REGISTRY_API_KEY y WM_TOKEN_SECRET; con
                                                      # WM_CENTRAL_URL y WM_INTERNO_CLAVE avisa a CENTRAL
python -m API_Central.API_Central --puerto 5000         # con WM_INTERNO_CLAVE y WM_API_KEY
python -m WM_WS.WS_M.WM_WS_M 9100 127.0.0.1:9000 WS-04 --ubicacion "River Park" --registry http://127.0.0.1:8443
python -m WM_WS.WS_E.WM_WS_E 127.0.0.1:9092 127.0.0.1:9100
python -m WM_FO.WM_FO 127.0.0.1:9092 FO-12
python -m WM_W.WM_W http://127.0.0.1:5000              # con OPENWEATHER_API_KEY y WM_API_KEY

cd WM_Front && npm install                            # Front (Node.js 20 o más)
API_CENTRAL_URL=http://127.0.0.1:5000 npm start       # en http://127.0.0.1:3000
```

Para probar el Front sin CENTRAL: `node WM_Front/test/api_falsa.js 8000` y
`API_CENTRAL_URL=http://127.0.0.1:8000` (datos de ejemplo con la misma forma
que el `GET /estado` de API_Central).

## 3. Uso

| Módulo | Qué se ve / qué se puede hacer |
|---|---|
| Panel de CENTRAL | Cada WS con su estado en color, caudal, volumen, agua total, operario, token, clima y motivo. Botones: iniciar riego, bloquear, activar y **restaurar claves**, en una WS o en todas. Errores y últimos eventos. |
| Front | Estaciones (estado, motivo, registro, autenticación, token, clima, alerta, caudal, volumen, agua total, operario), alertas climáticas, riegos en curso, operarios, errores, eventos y qué servicios responden (API_Central, WM_Central, WM_W, OpenWeather). Se actualiza cada segundo. |
| Monitor | Menú: `1` alta en WM_Registry · `2` renovar token · `3` autenticarse en CENTRAL · `4` baja · `5` estado · `q` salir. |
| Engine | Menú: `k` avería on/off · `c` alterar/restaurar la clave de cifrado · `p` parar riego · `r` pedir riego · `q` salir. Telemetría de cada segundo. |
| Operario | Menú: `1` ver estaciones · `2` pedir riego (`WS-04#30`) · `3` lanzar un fichero de peticiones. Con `--fichero`: envía una, espera a que termine, espera 4 s y envía la siguiente. |
| WM_W | Menú: `1` ver ciudades y clima · `2` añadir o cambiar la ciudad de una WS · `3` quitar una WS · `q` salir. |

Estados de una WS: Disponible (verde), Regando (verde parpadeante), Fuga
(rojo), Fuera de Servicio (naranja; el motivo dice si es bloqueo, alerta
climática o claves restauradas), Desconectada (gris).

### APIs REST

**WM_Registry** (todas las de `/ws` con `Authorization: Bearer <WM_REGISTRY_API_KEY>`;
sin ella, 401). En Postman: *Authorization → Bearer Token* y *Body → raw → JSON*.

| Método y ruta | Qué hace |
|---|---|
| `GET /` | ¿Está vivo? y avisos pendientes para CENTRAL (sin clave) |
| `GET /ws` · `GET /ws/WS-04` | Estaciones registradas · una estación |
| `PUT /ws/WS-04` con `{"ubicacion": "River Park"}` | Alta: devuelve el token (201; 409 si ya existe) |
| `PUT /ws/WS-04/token` | Token nuevo |
| `DELETE /ws/WS-04` | Baja |

**API_Central** (lectura pública; escritura solo WM_W con
`Authorization: Bearer <WM_API_KEY>`). Si CENTRAL no responde, contesta 503.

| Método y ruta | Qué hace |
|---|---|
| `GET /estado` | Todo junto (lo que pinta el Front) |
| `GET /ws` · `/ws/WS-04` · `/operarios` · `/riegos` | Estaciones, operarios, riegos en curso y terminados |
| `GET /auditoria?limite=50` | Últimos eventos de auditoría |
| `PUT /clima/WS-04` | Clima de una WS (con `alerta` true/false) |
| `DELETE /clima/WS-04/alerta` | Fin de la alerta |
| `DELETE /clima/WS-04` | WM_W deja de vigilar esa WS: CENTRAL olvida su clima |
| `PUT /clima/openweather` | Si OpenWeather responde o por qué no |

## 4. Seguridad

| Qué | Cómo |
|---|---|
| Monitor ↔ WM_Registry | HTTPS con el certificado del dominio de Railway; clave de API en la cabecera |
| Credenciales | Token `datos.firma` (HMAC-SHA256 con `WM_TOKEN_SECRET`), caduca en 1 h. CENTRAL lo comprueba sin preguntar a Registry |
| Monitor ↔ CENTRAL | Socket TLS; el Monitor solo acepta `certs/central.crt`. Tras el `AUTH`, CENTRAL devuelve la clave de la WS |
| Cifrado | AES-256-GCM con una clave distinta por WS (`common/cifrado.py`): tramas del socket y todo Kafka entre CENTRAL y el Engine. Una clave distinta en un extremo da «mensajes no comprensibles» en el Engine, el Monitor, CENTRAL y el Front |
| Restaurar claves | Botón del panel: la WS queda Fuera de Servicio hasta que su Monitor se autentica con la opción `3` |
| Auditoría | Fecha, quién, IP (de la WS y del FO), acción y parámetros. Tabla `auditoria` de CENTRAL y `/data/auditoria.jsonl`; se consulta en `GET /auditoria` |
| Claves | Ninguna en el código: variables de Railway y `claves.txt` (en `.gitignore`) |

No se han hecho las partes opcionales (certificado de la WS, autenticación
por API REST entre WS y CENTRAL, seguridad propia de Kafka).

## 5. Resiliencia

| Qué se cae | Qué pasa |
|---|---|
| **CENTRAL** | Las WS terminan su riego. El Monitor, el Engine y el FO muestran **«Imposible conectar con WM_Central»** y no envían peticiones; el Front, «WM_Central no responde». Al volver, CENTRAL recupera estaciones y claves de su BD, los Monitores se autentican solos con su token y no se pierde ningún riego. |
| **Engine** | El Monitor avisa de FUGA y CENTRAL cierra el riego. El Engine guarda el riego en curso en su volumen; al relanzarlo, envía el final y CENTRAL corrige los totales. |
| **Monitor** | CENTRAL marca la WS Desconectada (5 s sin ALIVE) y corta el riego. Al relanzarlo se autentica solo con el token guardado. |
| **FO** | El riego sigue. Al relanzarlo con el mismo ID recibe los avisos perdidos, marcados como `[PENDIENTE]`. |
| **WM_Registry** | El Monitor muestra «WM_Registry no responde» al pedir alta, baja o token. Las WS ya registradas siguen entrando. Las altas y bajas que no llegan a CENTRAL se reintentan cada 5 s (`avisos_pendientes` en `GET /`). |
| **API_Central / Front / WM_W** | Los riegos siguen. El Front avisa («API_Central no responde», WM_W en rojo) y se recupera solo; WM_W reenvía el clima cada 4 s. |
| **OpenWeather** | WM_W y el Front lo muestran en rojo con el motivo; las alertas se quedan como estaban. |

**Relanzar tras un cierre brusco:** para simular una caída, `docker kill
<nombre>` (por ejemplo `ws02-e`) o Ctrl+C en su ventana. Cerrar la ventana
de `docker run -it` puede dejar el contenedor funcionando por detrás
(`docker ps`). Los consumidores de Kafka usan `session.timeout.ms` de 10 s
para reengancharse rápido.

## 6. Cambios respecto al contrato entre módulos

1. **Release 2: el alta es solo por WM_Registry.** Desaparece la trama
   `REGISTER` de la Release 1. `AUTH#WS-04#<token>#AUTO|MANUAL#<ip>` →
   `OK#AUTH#<clave>` o `KO#AUTH#<motivo>` (`NO_REGISTRADA`, `TOKEN_INVALIDO`,
   `TOKEN_CADUCADO`, `CLAVE_REVOCADA`). Tras el AUTH, las tramas van como
   `C#<cifrado>`. Monitor → Engine: `CLAVE#<clave>` y `SINCLAVE`.
2. **`START`, `STARTED`, `TELEMETRIA` y `FINISHED` llevan `fo_id` y `origen`**,
   para que una CENTRAL reiniciada sepa de quién es un riego.
3. **`DENEGADA` en `wm.ws.commands`**: cuando CENTRAL deniega un riego pedido
   desde la propia WS, se lo dice a su Engine.
4. **Release 2: el Engine ya no lee `wm.ws.status`** (va sin cifrar). Sabe que
   CENTRAL sigue viva, y su hora, por el `LATIDO` cifrado que CENTRAL le manda
   cada 5 s por `wm.ws.commands`; el Engine manda el suyo por `wm.ws.telemetry`.
5. **El FO lee `wm.fo.notifications` desde el último offset de su grupo**,
   para recibir los avisos atrasados.
6. **Operarios**: un `FO-<número>` desconocido se da de alta en su primera
   petición; un ID con otro formato se deniega.
7. Motivo `DESCONEXION` en `FINISHED`: el Engine corta el riego al perder el Monitor.
8. **Release 2: todo lo que va entre CENTRAL y el Engine va cifrado** con la
   clave de la WS: sobre `{"v":1,"ws_id":"WS-04","datos":"<AES-256-GCM>"}`.
   Mensajes nuevos en `wm.ws.commands`: `LATIDO`, `PARADA_CLIMA` y `FIN_CLIMA`.
   Motivo nuevo en `FINISHED`: `CLAVE_REVOCADA`. Motivos nuevos en
   `START_REJECTED`: `SIN_CLAVE` y `ALERTA_CLIMA`.
9. **Release 2: `SOLICITUD_RIEGO` lleva `ip`**, la IP del PC del operario, para
   la auditoría (`null` en las que pide la propia WS). El FO sigue sin cifrar,
   como permite el enunciado.
10. **Release 2: API interna de CENTRAL** (`/interno/...`, con
    `Authorization: Bearer <WM_INTERNO_CLAVE>`), por la red interna de
    Railway: la usan API_Central (estado y clima) y WM_Registry (altas y bajas).

## 7. Tests

```bash
pip install pytest
python -m pytest tests
```

No necesitan Kafka: usan un productor falso y sockets en `localhost`. Los
de la Release 2 están, entre otros, en `test_cifrado.py`,
`test_credenciales.py`, `test_registry.py`, `test_registry_avisos.py`,
`test_r2_central.py`, `test_wm_w_api.py` e `test_integracion_r2.py`.
Los del Front (Node.js): `cd WM_Front && npm test`.
