# WaterManagement · SD 26/27 (Release 1)

Simulación de una red de riego de parques: una central (**WM_Central**) que
registra, vigila y controla estaciones de riego (**WM_WS**, formadas por un
Monitor y un Engine), y una aplicación para los operarios (**WM_FO**).

- Lenguaje: Python 3.9+ · Kafka con `confluent-kafka` · BD SQLite.
- Sockets TCP con tramas `<STX>DATA<ETX><LRC>` para autenticación y salud.
- Kafka para todo lo asíncrono (peticiones, órdenes, telemetría, avisos).
- Despliegue: CENTRAL, su BD y Kafka en **Railway**; WM_WS y WM_FO en los
  PCs del laboratorio, todo con **Docker**.

Autores: ver `Nombres.txt`.

## Estructura

```
WM_Central/      CENTRAL: WM_Central.py, sockets, Kafka, BD, panel web, Dockerfile
WM_WS/WS_M/      Monitor de una WS (WM_WS_M.py) + Dockerfile
WM_WS/WS_E/      Engine de una WS (WM_WS_E.py) + Dockerfile
WM_FO/           Aplicación del operario (WM_FO.py, peticiones.txt) + Dockerfile
WM_Registry/     Release 2: alta y baja de las WS (API REST, HTTPS) + Dockerfile
WM_Front/        Release 2: página de monitorización (Node.js + Express) + Dockerfile
API_Central/     R2: API REST pública (Front, Postman, WM_W) + Dockerfile
WM_W/            R2: oficina meteorológica (OpenWeather cada 4 s) + Dockerfile
certs/           R2: certificado público de CENTRAL (TLS con los Monitores)
common/          Código compartido: protocolo de tramas, mensajes Kafka, utilidades
tests/           Tests (pytest), sin necesidad de Kafka
docs/            Enunciado, contrato entre módulos y guía de Railway
prompts/         Prompts de IA usados (obligatorio)
scripts/         Utilidades de prueba (crear topics, probar Kafka...)
```

Todos los módulos se ejecutan **desde la raíz** del repositorio
(`python -m carpeta.Modulo ...`) para que funcione `from common import ...`.
Las imágenes de Docker se construyen también desde la raíz.

## 1. Parte cloud (Railway)

CENTRAL (con su BD SQLite en un volumen) y Kafka se despliegan en Railway.
Paso a paso en [`docs/railway.md`](docs/railway.md). Al acabar tendréis:

| | Ejemplo | Lo usan |
|---|---|---|
| Kafka (TCP proxy) | `shuttle.proxy.rlwy.net:15140` | Engines y FO |
| CENTRAL sockets (TCP proxy) | `maglev.proxy.rlwy.net:41234` | Monitores |
| Panel web de CENTRAL | `https://algo.up.railway.app` | profesor / vosotros |

Cada `push` a `main` redespliega CENTRAL (CI/CD VS Code → GitHub → Railway).

## 2. Laboratorio con Docker

En cada PC, una vez, desde la raíz del repo:

```bash
docker build -f WM_WS/WS_M/Dockerfile -t wm-ws-m .
docker build -f WM_WS/WS_E/Dockerfile -t wm-ws-e .
docker build -f WM_FO/Dockerfile     -t wm-fo .
docker network create wm          # red para que el Engine encuentre a su Monitor
```

Sustituid `CENTRAL`, `KAFKA` y `REGISTRY` por las direcciones de Railway e
`IP_DEL_PC` por la IP de este PC (`ipconfig`). La clave de WM_Registry va en una
variable, no en la orden: en Git Bash `export WM_REGISTRY_API_KEY=...`.

**PC 1 · estaciones** (cada una en su terminal; primero el Monitor, después su Engine).
La primera vez, en el menú del Monitor: `1` (alta en WM_Registry); después se
autentica solo, también al relanzarlo (el token queda en su volumen).

```bash
docker run -it --rm --name ws04-m --network wm -v wm-ws04m:/datos -e WM_REGISTRY_API_KEY wm-ws-m 9100 CENTRAL WS-04 --ubicacion "River Park" --registry https://REGISTRY --ip IP_DEL_PC
docker run -it --rm --name ws04-e --network wm -v wm-ws04:/datos wm-ws-e KAFKA ws04-m:9100

docker run -it --rm --name ws11-m --network wm -v wm-ws11m:/datos -e WM_REGISTRY_API_KEY wm-ws-m 9100 CENTRAL WS-11 --ubicacion "Riverside Gardens" --registry https://REGISTRY --ip IP_DEL_PC
docker run -it --rm --name ws11-e --network wm -v wm-ws11:/datos wm-ws-e KAFKA ws11-m:9100
```

**PC 2 · operarios:**

```bash
docker run -it --rm wm-fo KAFKA FO-12 --ip IP_DEL_PC
docker run -it --rm wm-fo KAFKA FO-07 --fichero WM_FO/peticiones.txt --ip IP_DEL_PC
```

Se pueden lanzar tantas WS y FO como se quiera: cada WS con su ID, su
nombre de contenedor y su volumen; cada FO con su ID (`FO-<número>`; un ID
nuevo se da de alta solo en su primera petición).

### Scripts que lo lanzan todo (Windows)

En lugar de escribir los `docker run` a mano, dos scripts de PowerShell
construyen las imágenes y abren una ventana por programa. El número de
estaciones y de operarios se elige de 1 a 10:

```powershell
# PC 1 · 5 estaciones (WS-01 a WS-05), cada una con su Monitor y su Engine
powershell -ExecutionPolicy Bypass -File scripts\pc_estaciones.ps1 -Numero 5

# PC 2 · 3 operarios (FO-01 a FO-03) que piden riegos a esas 5 estaciones
powershell -ExecutionPolicy Bypass -File scripts\pc_operarios.ps1 -Numero 3 -Estaciones 5
```

`pc_operarios.ps1` **genera un fichero de peticiones para cada operario** en
`peticiones_generadas\` (una línea por estación, `WS-01#10`) y se lo pasa con
`--fichero`. Cada operario empieza por una estación distinta. Con el operario
ya en marcha, la opción `3` de su menú lanza otro fichero sin reiniciarlo: uno
del repo (`WM_FO/peticiones.txt`) o cualquiera que se deje en esa carpeta
(dentro del operario se llama `peticiones/NOMBRE.txt`). Opciones:
`-Segundos 15` (duración de cada riego), `-Vueltas 2`, `-Manual` (sin fichero),
`-Kafka` / `-Central host:puerto`, `-Simular` (enseña lo que haría sin arrancar
nada) y `-Parar` (para y borra los contenedores).

### Sin Docker (para desarrollo)

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

docker compose up -d                                  # Kafka local
python -m WM_Central.WM_Central 9000 127.0.0.1:9092   # panel web en http://127.0.0.1:8080
python -m WM_Registry.WM_Registry --puerto 8443        # con WM_REGISTRY_API_KEY y WM_TOKEN_SECRET;
                                                      # con WM_CENTRAL_URL=http://127.0.0.1:8080 y
                                                      # WM_INTERNO_CLAVE avisa a CENTRAL de altas y bajas
python -m API_Central.API_Central --puerto 5000         # con WM_INTERNO_CLAVE y WM_API_KEY
python -m WM_WS.WS_M.WM_WS_M 9100 127.0.0.1:9000 WS-04 --ubicacion "River Park" --registry http://127.0.0.1:8443
python -m WM_WS.WS_E.WM_WS_E 127.0.0.1:9092 127.0.0.1:9100
python -m WM_FO.WM_FO 127.0.0.1:9092 FO-12

cd WM_Front && npm install                            # Front (Node.js 20 o más)
API_CENTRAL_URL=http://127.0.0.1:5000 npm start       # en http://127.0.0.1:3000
```

Para probar el Front sin CENTRAL: `node WM_Front/test/api_falsa.js 8000` y
`API_CENTRAL_URL=http://127.0.0.1:8000` (datos de ejemplo con la misma forma
que el `GET /estado` de API_Central).

## 3. Uso

| Módulo | Qué se ve / qué se puede hacer |
|---|---|
| CENTRAL (panel web y consola) | ID, ubicación, estado con color, caudal, volumen, **agua total suministrada** y operario de cada WS. Botones: iniciar riego, bloquear y activar, en una WS o en todas. |
| Monitor | Autenticación, Engine conectado, OK o FUGA, errores de conexión con CENTRAL. |
| Engine | Menú: `k` avería on/off · `p` parar riego · `r` pedir riego · `q` salir. Telemetría de cada segundo. |
| FO | Menú: `1` ver estaciones · `2` pedir riego (`WS-04#30`) · `3` lanzar un fichero de peticiones. Con `--fichero`, lanza las peticiones del fichero una a una al arrancar. |

Estados de una WS: Disponible (verde), Regando (verde parpadeante), Fuga
(rojo), Fuera de Servicio (naranja), Desconectada (gris).

## 4. Resiliencia

| Qué se cae | Qué pasa |
|---|---|
| **Monitor** | CENTRAL marca la WS como Desconectada (socket cerrado o 5 s sin ALIVE) y corta el riego. El Engine muestra **AVERIADA**, corta su riego y rechaza riegos (también los manuales) hasta que el Monitor vuelve. |
| **Engine** | El Monitor avisa de FUGA y CENTRAL cierra el riego con la última telemetría y avisa al operario. El Engine guarda el riego en curso en disco (`riego_WS-04.json`, en el volumen `/datos`); al volver a lanzarlo, **envía el estado final** y CENTRAL corrige los totales. |
| **FO** | El riego sigue. Al relanzar el FO **con el mismo ID**, recibe los avisos que se perdió (el RESUMEN), marcados como `[PENDIENTE]`. Tarda unos 10 s en reengancharse a Kafka si se cerró de golpe (ver abajo). |
| **CENTRAL** | Las WS terminan su riego. El Monitor muestra que no puede conectar y reintenta cada 3 s. El FO y el Engine muestran **"Imposible conectar con WM_Central"** (en 15 s no llega el estado de la red al FO, ni el LATIDO al Engine) y no envían peticiones. Al volver, CENTRAL recupera el riego que siguiera en marcha (lo "adopta" con la telemetría) o lo guarda si terminó mientras estaba caída, y manda el RESUMEN: **no se pierde ningún riego**. |

**Relanzar tras un cierre brusco** (cerrar la ventana, `docker kill`): el
programa no se despide de Kafka, y Kafka espera `session.timeout.ms` antes de
dar por muerto a su consumidor viejo; hasta entonces el nuevo no recibe
mensajes. Todos los consumidores usan **10 s** (Kafka trae 45 s por defecto):
con 45 s el FO relanzado se rendía ("Kafka no responde") y el Engine tardaba
45 s en volver a recibir órdenes.

**Con Docker**, cerrar la ventana de `docker run -it` cierra el cliente de
Docker, pero el contenedor puede seguir funcionando por detrás (compruébese con
`docker ps`). Para simular una caída de forma segura: Ctrl+C en su ventana o
`docker kill <nombre>` desde otra.

## 5. Cambios respecto al contrato entre módulos

Añadidos durante la revisión con la guía de corrección (todos compatibles con
los mensajes anteriores):

1. **Registro separado de la autenticación** (sockets Monitor → CENTRAL):
   - `AUTH` de una WS que no está en la BD → `KO#AUTH#WS no registrada`.
   - Nueva trama `REGISTER#WS-04#River Park` → `OK#REGISTER` o
     `KO#REGISTER#motivo` (ya registrada, ID no válido).
   - El Monitor, al recibir "no registrada", se registra y repite el `AUTH`.
     Con `--sin-registro` no lo hace (para enseñar la denegación).
2. **`START`, `STARTED`, `TELEMETRIA` y `FINISHED` llevan `fo_id` y `origen`**.
   El Engine los copia del `START`. Sirven para que una CENTRAL reiniciada sepa
   de quién es un riego que ya no tiene en memoria (también si lo primero que
   relee de ese riego es el `STARTED`).
3. **`DENEGADA` en `wm.ws.commands`** (clave `ws_id`): cuando CENTRAL deniega
   un riego pedido desde la propia WS (`origen: "WS"`), se lo dice a su Engine.
4. **Release 2: el Engine ya no lee `wm.ws.status`** (va sin cifrar). Sabe que
   CENTRAL sigue viva, y su hora, por el `LATIDO` cifrado que CENTRAL le manda
   cada 5 s por `wm.ws.commands`. El Engine también manda el suyo cada 5 s por
   `wm.ws.telemetry`.
5. **El FO lee `wm.fo.notifications` desde el último offset de su grupo**
   (antes saltaba al final), para recibir los avisos atrasados.
6. **Operarios**: un `FO-<número>` desconocido se da de alta en su primera
   petición; un ID con otro formato se deniega.
7. Motivo `DESCONEXION` en `FINISHED`: el Engine corta el riego al perder el Monitor.
8. **Release 2: todo lo que va entre CENTRAL y el Engine va cifrado** con la
   clave de la WS: sobre `{"v":1,"ws_id":"WS-04","datos":"<AES-256-GCM>"}`
   (`common/cifrado.py`). Mensajes nuevos en `wm.ws.commands`: `LATIDO`,
   `PARADA_CLIMA` y `FIN_CLIMA`. Motivo nuevo en `FINISHED`: `CLAVE_REVOCADA`.
   Motivos nuevos en `START_REJECTED`: `SIN_CLAVE` y `ALERTA_CLIMA`.
9. **Release 2: `SOLICITUD_RIEGO` lleva `ip`**, la IP del PC del operario, para
   la auditoría de CENTRAL (`null` en las que pide la propia WS: su IP llega en
   el `AUTH` del Monitor). El FO sigue sin cifrar, como permite el enunciado.

## 6. Tests

```bash
pip install pytest
python -m pytest tests
```

No necesitan Kafka: usan un productor falso y sockets en `localhost`.
Los del Front (Node.js): `cd WM_Front && npm test`.
Los de la guía de corrección están en `test_resiliencia_central.py`,
`test_engine.py`, `test_fo_resiliencia.py` y `test_monitor_registro.py`.
