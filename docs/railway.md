# Despliegue en Railway: Kafka y WM_Central (con su BD)

El enunciado pide **WM_Central, la BD y Kafka en Railway**, y los WM_WS y WM_FO
en los PCs del laboratorio. Esta guía cubre la parte de Railway.

```
 PC LAB 1                        RAILWAY                         PC LAB 2
 WM_FO ──Kafka──►  kafka   (TCP proxy :9092)  ◄──Kafka──  WM_WS_E
                     ▲                                     │ socket
                     │ Kafka                               ▼
                   wm-central (TCP proxy :9000) ◄─socket── WM_WS_M
                     │  panel web (https, puerto 8080)
                     └─ volumen /data  →  wm_central.db (SQLite)
```

Servicios en el mismo proyecto de Railway (los dos primeros, Release 1):

| Servicio | De dónde sale | Puertos públicos |
|---|---|---|
| `kafka` | imagen `apache/kafka:3.9.1` (la misma que en local) | TCP proxy → 9092 |
| `wm-central` | este repositorio de GitHub (`WM_Central/Dockerfile`) | TCP proxy → 9000 (Monitores) y dominio web → 8080 (panel) |
| `wm-registry` | `WM_Registry/Dockerfile` (R2, apartado 2b) | dominio web → 8443 (alta y baja de las WS) |
| `wm-api` | `API_Central/Dockerfile` (R2, apartado 2c) | dominio web → 5000 (API REST pública) |
| `wm-front` | `WM_Front/Dockerfile` (R2, apartado 2d) | dominio web → 3000 (página de monitorización) |

Release 2, quién habla con quién dentro de Railway (red interna
`*.railway.internal`, no sale a Internet):

```
 navegador ──https──► wm-front ──► wm-api ──► wm-central ◄── wm-registry
                                     ▲        (/interno)     (avisos de alta y baja)
 WM_W (PC 1) ──https─────────────────┘
 Monitor (PC 2) ──https──► wm-registry (alta, token)   ──TLS──► wm-central (AUTH)
```

**Por qué TCP proxy:** Railway da por defecto direcciones web (HTTP). Kafka y
nuestros sockets no son HTTP, son TCP. El *TCP proxy* da una dirección pública
`algo.proxy.rlwy.net:PUERTO` que reenvía la conexión tal cual al puerto del
servicio.

---

## 0. Antes de empezar

1. **Cuenta de Railway.** Entra en https://railway.com con la cuenta de GitHub.
2. **Quién crea el proyecto.** El repositorio es de Rubén (`ral44-ua`). Para que
   Railway lo pueda desplegar en cada `push`, la *GitHub App* de Railway tiene
   que tener acceso al repo, y eso solo lo puede dar su dueño. Lo más sencillo:
   - Rubén crea el proyecto en Railway con su cuenta, y
   - en *Project Settings → Members* invita a David.
3. **Plan.** El plan de prueba (*Trial*) tiene crédito limitado; para la
   corrección el proyecto tiene que estar encendido. Mirad el consumo en
   *Usage* y apagad (*Remove deployment*) lo que no uséis.

---

## 1. Servicio `kafka`

1. En el proyecto: **+ Create → Docker Image** → `apache/kafka:3.9.1` → Enter.
2. Cambia el nombre del servicio a `kafka` (*Settings → Service name*). El
   nombre importa: el servicio de CENTRAL lo usa en sus variables.
3. **TCP proxy:** *Settings → Networking → TCP Proxy* → puerto **9092**.
   Railway te da una dirección como `shuttle.proxy.rlwy.net:15140`. Apúntala:
   es la **dirección pública de Kafka** (Engines y FO del laboratorio).
4. **Variables:** *Variables → Raw Editor*, pega esto y guarda:

   ```
   KAFKA_NODE_ID=1
   KAFKA_PROCESS_ROLES=broker,controller
   KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
   KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://${{RAILWAY_TCP_PROXY_DOMAIN}}:${{RAILWAY_TCP_PROXY_PORT}}
   KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
   KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
   KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093
   KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
   KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
   KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1
   KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0
   KAFKA_NUM_PARTITIONS=3
   KAFKA_HEAP_OPTS=-Xmx256m -Xms256m
   ```

   Son las mismas que en nuestro `docker-compose.yml`, con dos cambios:
   - **`KAFKA_ADVERTISED_LISTENERS`**: es la dirección que Kafka le da a cada
     cliente para que vuelva a conectarse. En local es `localhost:9092`; aquí
     tiene que ser la **dirección pública del TCP proxy**, porque los clientes
     están fuera de Railway. `${{RAILWAY_TCP_PROXY_DOMAIN}}` y
     `${{RAILWAY_TCP_PROXY_PORT}}` las rellena Railway con los datos del paso 3.
     Si al desplegar salen vacías, escribe la dirección a mano:
     `PLAINTEXT://shuttle.proxy.rlwy.net:15140`.
   - **`KAFKA_HEAP_OPTS`**: limita la memoria de Java a 256 MB. Para nuestro
     uso sobra, y así no se pasa del límite del plan.

5. Despliega (*Deploy*). En *Deployments → View logs* tiene que salir
   `Kafka Server started`.
6. **Comprobar desde tu PC** (con el `.venv` activado, en la raíz del repo):
   ```bash
   python -m scripts.prueba_kafka shuttle.proxy.rlwy.net:15140
   ```
   Tiene que acabar en `OK: el mensaje ha ido y vuelto por Kafka.`

> Kafka no lleva volumen: si se redespliega, empieza vacío. No importa, porque
> sus mensajes son de paso (lo que hay que guardar está en la BD de CENTRAL) y
> CENTRAL crea los 5 topics cada vez que arranca.

---

## 2. Servicio `wm-central`

1. **+ Create → GitHub Repo** → `ral44-ua/watermanagement-sd`. Nombre del
   servicio: `wm-central`.
2. **Variables** (*Raw Editor*):

   ```
   RAILWAY_DOCKERFILE_PATH=WM_Central/Dockerfile
   BROKER=${{kafka.RAILWAY_TCP_PROXY_DOMAIN}}:${{kafka.RAILWAY_TCP_PROXY_PORT}}
   PUERTO_SOCKETS=9000
   PORT=8080
   WM_PANEL_CLAVE=pon-aqui-una-clave
   ```

   - `RAILWAY_DOCKERFILE_PATH`: el Dockerfile no está en la raíz del repo.
   - `BROKER`: CENTRAL se conecta a Kafka por la misma dirección pública que
     los PCs del laboratorio. `${{kafka.X}}` lee la variable X del servicio
     `kafka`. Si sale vacía, escribe la dirección a mano.
   - `WM_PANEL_CLAVE`: el panel web es público en Internet; con esto pide
     clave (el usuario da igual). Sin la variable, no pide nada.
3. **Volumen para la BD:** clic derecho sobre el servicio (o `Ctrl+K`) →
   *Attach Volume* → mount path **`/data`**. La BD está en
   `/data/wm_central.db`: sin volumen se borraría en cada despliegue.
4. **Red** (*Settings → Networking*):
   - **Generate Domain** → puerto **8080**. Te da `https://algo.up.railway.app`:
     es el **panel de CENTRAL**.
   - **TCP Proxy** → puerto **9000**. Te da `algo.proxy.rlwy.net:NNNNN`: es la
     **dirección de CENTRAL para los Monitores**.
5. Despliega. En los logs tiene que salir:
   ```
   CENTRAL arrancada: 0 estaciones en BD ...
   Kafka: topics creados [...]          (solo la primera vez)
   Kafka: conectado a ...proxy.rlwy.net:...
   Servidor de sockets escuchando en el puerto 9000
   Panel web en el puerto 8080 (con clave)
   ```
6. Abre el dominio web: tiene que pedir la clave y enseñar el panel vacío.

### CI/CD (VS Code → GitHub → Railway)

Con el servicio conectado al repo, **cada `push` a `main` redespliega
CENTRAL** solo. Para que no se redespliegue cuando cambia algo que no le
afecta (por ejemplo, el FO): *Settings → Source → Watch Paths*:
```
WM_Central/**
common/**
requirements.txt
```

### Release 2: variables nuevas de `wm-central`

Añade en *Variables* (todas son secretos: solo aquí, nunca en el repositorio):

```
WM_TOKEN_SECRET=el-mismo-valor-que-en-wm-registry
WM_CLAVE_MAESTRA=<sale de: python -m WM_Central.WM_Central --nueva-clave>
WM_INTERNO_CLAVE=pon-aqui-otra-clave-larga
WM_CENTRAL_KEY_PEM=<contenido entero del fichero central.key>
```

- `WM_TOKEN_SECRET`: CENTRAL comprueba con él los tokens que firma
  WM_Registry. Si no coincide, todas las WS reciben `TOKEN_INVALIDO`.
- `WM_CLAVE_MAESTRA`: cifra en la BD la clave de cada WS, para que sobrevivan
  a un reinicio de CENTRAL. Base64 de 32 bytes: genérala con el comando de
  arriba. Si se cambia, las WS reciben una clave nueva al reconectarse.
- `WM_INTERNO_CLAVE`: protege la API interna de CENTRAL (`/interno/...`), la que
  usan API_Central y WM_Registry. **La misma en `wm-api`** (y en `wm-registry`
  si avisa de altas y bajas).
- `WM_CENTRAL_KEY_PEM`: la **clave privada** del certificado TLS de CENTRAL.
  El certificado público (`certs/central.crt`) está en el repositorio porque
  el Monitor lo necesita para comprobar que habla con nuestra CENTRAL; la
  clave privada no se sube nunca. Pega el fichero entero, incluidas las
  líneas `-----BEGIN PRIVATE KEY-----` y `-----END PRIVATE KEY-----`.
  Si se genera un certificado nuevo (`certs/README.md`), hay que subir el
  `central.crt` nuevo y reconstruir también la imagen del Monitor.

La auditoría queda en la BD (tabla `auditoria`) y en `/data/auditoria.jsonl`
(una línea JSON por evento), los dos en el volumen.

Watch Paths de la Release 2 (añade `certs/**`):
```
WM_Central/**
common/**
certs/**
requirements.txt
```

---

## 2b. Servicio `wm-registry` (Release 2)

1. **+ Create → GitHub Repo** → el mismo repositorio. Nombre: `wm-registry`.
2. **Variables** (*Raw Editor*):

   ```
   RAILWAY_DOCKERFILE_PATH=WM_Registry/Dockerfile
   PORT=8443
   WM_REGISTRY_API_KEY=pon-aqui-una-clave-larga
   WM_TOKEN_SECRET=pon-aqui-un-secreto-de-32-caracteres-o-mas
   WM_TOKEN_DURACION_S=3600
   WM_CENTRAL_URL=http://wm-central.railway.internal:8080
   WM_INTERNO_CLAVE=el-mismo-valor-que-en-wm-central
   ```

   - `WM_REGISTRY_API_KEY`: la que envían el Monitor y Postman en la cabecera
     `Authorization: Bearer ...`. Sin ella, Registry no arranca.
   - `WM_TOKEN_SECRET`: firma los tokens. **CENTRAL tiene que tener el mismo
     valor** (variable `WM_TOKEN_SECRET` en `wm-central`) para poder
     comprobarlos. Mínimo 32 caracteres.
   - `WM_CENTRAL_URL` y `WM_INTERNO_CLAVE`: Registry avisa a CENTRAL de cada
     alta y baja (`PUT`/`DELETE /interno/ws/WS-04`) por la red interna. Si
     CENTRAL está caída, el aviso queda apuntado en la BD de Registry y se
     reintenta cada 5 s. La clave interna es la misma que en `wm-central` y
     `wm-api`.
   - Las claves no van en el código ni en el repositorio: solo aquí.
3. **Volumen:** *Attach Volume* → mount path **`/data`** (la BD es
   `/data/wm_registry.db`).
4. **Red:** *Settings → Networking → Generate Domain* → puerto **8443**. Te da
   `https://algo.up.railway.app`: es la **dirección de WM_Registry**. Railway
   pone el certificado: la conexión ya es HTTPS.
5. **Watch Paths** (para que no se redespliegue con cada cambio de otro
   módulo):
   ```
   WM_Registry/**
   common/**
   requirements.txt
   ```
6. Comprobar desde el PC (Git Bash):
   ```bash
   curl https://algo.up.railway.app/
   curl -X PUT https://algo.up.railway.app/ws/WS-04 -H "Authorization: Bearer <clave>" -H "Content-Type: application/json" -d '{"ubicacion":"River Park"}'
   ```
   El primero responde `{"ok":true,"servicio":"WM_Registry","avisos_pendientes":0}`
   (si no es 0, CENTRAL no está recibiendo los avisos); el segundo, el token. En Postman: *Authorization → Bearer Token* y *Body → raw → JSON*.

## 2c. Servicio `wm-api` (API_Central, Release 2)

1. **+ Create → GitHub Repo** → el mismo repositorio. Nombre: **`wm-api`**.
2. **Variables** (*Raw Editor*):

   ```
   RAILWAY_DOCKERFILE_PATH=API_Central/Dockerfile
   PORT=5000
   WM_CENTRAL_URL=http://wm-central.railway.internal:8080
   WM_INTERNO_CLAVE=el-mismo-valor-que-en-wm-central
   WM_API_KEY=pon-aqui-la-clave-de-wm-w
   ```

   - `WM_CENTRAL_URL`: API_Central habla con CENTRAL por la **red privada** de
     Railway (`<servicio>.railway.internal`), sin salir a Internet. Por eso no
     abre la BD de CENTRAL: le pregunta a ella. Si CENTRAL está caída,
     API_Central contesta 503 y el Front lo enseña.
   - `WM_API_KEY`: la que manda WM_W (PC 1) para escribir el clima. Leer es
     público (el Front y Postman no necesitan clave).
3. **Sin volumen**: no guarda nada.
4. **Red:** *Generate Domain* → puerto **5000**. Ese `https://...` es la
   **dirección de API_Central**: la usan el Front y WM_W.
5. **Watch Paths:** `API_Central/**` y `requirements.txt`.
6. Comprobar: `curl https://<dominio>/estado` tiene que devolver el JSON con
   `"central": true`. En Postman, los GET no llevan clave; los PUT y DELETE de
   `/clima/...` llevan *Authorization → Bearer Token* = `WM_API_KEY`.

---

## 2d. Servicio `wm-front` (Release 2)

La página de monitorización (Node.js). Solo lee: pide el estado a API_Central
por la red interna de Railway, así que no necesita volumen ni claves.

1. **+ Create → GitHub Repo** → el mismo repositorio. Nombre: `wm-front`.
2. **Variables** (*Raw Editor*):

   ```
   RAILWAY_DOCKERFILE_PATH=WM_Front/Dockerfile
   PORT=3000
   API_CENTRAL_URL=http://wm-api.railway.internal:5000
   ```

   El Front llega a API_Central (servicio `wm-api`, puerto 5000) por la red
   interna (`*.railway.internal`): sin TCP proxy ni dominio, y el navegador
   nunca ve esa dirección.
3. **Red:** *Settings → Networking → Generate Domain* → puerto **3000**. Te da
   `https://algo.up.railway.app`: es la **dirección del Front** (se abre en el
   navegador, también desde eduroam: es el puerto 443).
4. **Watch Paths:**
   ```
   WM_Front/**
   ```
   (No depende de `common/` ni de `requirements.txt`: es Node.js.)
5. Comprobar: abrir la dirección en el navegador. Si API_Central está parada,
   la página lo dice en rojo («API_Central no responde») y sigue enseñando los
   últimos datos, atenuados; cuando vuelve, se recupera sola.

---

## 2e. Cómo está montado en nuestro proyecto (Release 2)

Proyecto de Railway `zooming-upliftment`, entorno `production`. Todos los
servicios despliegan la rama **`main`** del repositorio (Kafka es una imagen).
En nuestro proyecto el servicio de CENTRAL se llama **`watermanagement-sd`**
(no `wm-central`): donde esta guía dice `wm-central`, es ese.

| Servicio | Dirección pública | Volumen |
|---|---|---|
| `watermanagement-sd` (CENTRAL) | `https://watermanagement-sd-production-447e.up.railway.app` (panel) y TCP proxy (sockets) | `/data` |
| `wm-registry` | `https://wm-registry-production-839f7a6a.up.railway.app` | `/data` |
| `wm-api` (API_Central) | `https://wm-api-production-67844574.up.railway.app` | — |
| `wm-front` | `https://wm-front-production-2c1b1499.up.railway.app` | — |
| `kafka` | TCP proxy (ver *Settings → Networking*) | — |

**Secretos:** nadie los ha tecleado. En `watermanagement-sd` los generó
Railway con su función `${{secret(N)}}`; los demás servicios los
**referencian** en vez de copiarlos, así que siempre coinciden:

```
# watermanagement-sd
WM_TOKEN_SECRET=${{secret(48)}}
WM_INTERNO_CLAVE=${{secret(40)}}
WM_CLAVE_MAESTRA=${{secret(43, "ABC...xyz0123456789+/")}}=     # base64 de 32 bytes
WM_CENTRAL_KEY_PEM=<la clave privada de certs/central.crt; la pone David>

# wm-registry
WM_REGISTRY_API_KEY=${{secret(40)}}
WM_TOKEN_SECRET=${{watermanagement-sd.WM_TOKEN_SECRET}}
WM_INTERNO_CLAVE=${{watermanagement-sd.WM_INTERNO_CLAVE}}
WM_CENTRAL_URL=http://${{watermanagement-sd.RAILWAY_PRIVATE_DOMAIN}}:8080

# wm-api
WM_API_KEY=${{secret(40)}}
WM_INTERNO_CLAVE=${{watermanagement-sd.WM_INTERNO_CLAVE}}
WM_CENTRAL_URL=http://${{watermanagement-sd.RAILWAY_PRIVATE_DOMAIN}}:8080

# wm-front
API_CENTRAL_URL=http://${{wm-api.RAILWAY_PRIVATE_DOMAIN}}:5000
```

Para ver un valor (por ejemplo `WM_REGISTRY_API_KEY`, que piden los Monitores,
o `WM_API_KEY`, que pide WM_W): servicio → *Variables* → el ojo de la
variable.

**En los PCs del aula** no hace falta escribirlas: se copia a la carpeta del
repositorio un fichero `claves.txt` (está en `.gitignore`, nunca se sube) con
una clave por línea, y `pc_estaciones.ps1` y `pc_wm_w.ps1` lo leen solos:

```
WM_REGISTRY_API_KEY = ...
WM_API_KEY = ...
OPENWEATHER_API_KEY = ...
```

## 3. Laboratorio: conectar las estaciones y los operarios

Con las dos direcciones de Railway (ejemplo):

| | Dirección |
|---|---|
| CENTRAL (TCP proxy 9000) | `maglev.proxy.rlwy.net:41234` |
| Kafka (TCP proxy 9092) | `shuttle.proxy.rlwy.net:15140` |

**PC LAB 2 · estaciones** (Monitor primero, después su Engine):
```bash
python -m WM_WS.WS_M.WM_WS_M 9100 maglev.proxy.rlwy.net:41234 WS-04 --ubicacion "River Park"
python -m WM_WS.WS_E.WM_WS_E shuttle.proxy.rlwy.net:15140 127.0.0.1:9100
python -m WM_WS.WS_M.WM_WS_M 9101 maglev.proxy.rlwy.net:41234 WS-11 --ubicacion "Riverside Gardens"
python -m WM_WS.WS_E.WM_WS_E shuttle.proxy.rlwy.net:15140 127.0.0.1:9101
```

**PC LAB 1 · operarios:**
```bash
python -m WM_FO.WM_FO shuttle.proxy.rlwy.net:15140 FO-12
python -m WM_FO.WM_FO shuttle.proxy.rlwy.net:15140 FO-07 --fichero WM_FO/peticiones.txt
```

Release 2: el alta ya no es automática. La WS se da de alta en WM_Registry
desde el menú del Monitor (opción 1) y después se autentica en CENTRAL con el
token. Sin alta, CENTRAL contesta `KO#AUTH#NO_REGISTRADA`.

Con Docker (obligatorio en la corrección), los mismos argumentos en
`docker run`: ver el apartado 2 del `Readme.md` y los Dockerfiles de
`WM_WS/WS_M/`, `WM_WS/WS_E/` y `WM_FO/`.

---

## 3b. Release 2: PC 1 con WM_W

WM_W (oficina meteorológica) va en el **PC 1**, con los operarios:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\pc_wm_w.ps1 -Api https://<dominio de wm-api>
```

La primera vez pregunta la API key de OpenWeather y la `WM_API_KEY` y las
guarda en `wm_w_datos\` (fuera del repositorio). Las ciudades están en
`wm_w_datos\ciudades.txt` (`WS-01 = Alicante,ES`) y se cambian en caliente
desde el menú de WM_W o editando el fichero.

---

## 4. Problemas frecuentes

| Síntoma | Causa y solución |
|---|---|
| El cliente conecta a Kafka y luego falla con `localhost:9092` o con una dirección vacía | `KAFKA_ADVERTISED_LISTENERS` está mal: Kafka anuncia una dirección que el cliente no alcanza. Pon a mano la del TCP proxy y redespliega `kafka`. |
| En los logs de CENTRAL: `AVISO Kafka: no se han podido comprobar los topics` | Kafka aún no estaba listo. Redespliega `wm-central` cuando Kafka diga `Kafka Server started`. |
| Las estaciones salen DESCONECTADA tras redesplegar CENTRAL | Normal durante unos segundos: los Monitores reconectan solos cada 3 s. |
| La BD está vacía tras cada despliegue | Falta el volumen en `/data` (paso 2.3). |
| El panel no carga | El dominio web tiene que apuntar al puerto **8080** (paso 2.4). |
| `Address already in use` en el PC del laboratorio | Hay otro Monitor usando ese puerto del Engine: usa 9100, 9101, 9102... |
| CENTRAL no arranca: `No se puede cargar el certificado de CENTRAL` | Falta `WM_CENTRAL_KEY_PEM` o no es la clave de `certs/central.crt`. |
| Todas las WS reciben `TOKEN_INVALIDO` | `WM_TOKEN_SECRET` distinto en `wm-central` y `wm-registry`. |
| El Monitor dice que el certificado no es el esperado (MITM) | Su imagen tiene otro `central.crt`: reconstruye la imagen del Monitor con el del repo. |
| API_Central devuelve 502 «no tienen la misma WM_INTERNO_CLAVE» | Pon el mismo valor en `wm-api` y `wm-central`. |
| API_Central devuelve 503 | CENTRAL está caída o `WM_CENTRAL_URL` está mal (red interna, puerto 8080). |
| `GET /` de Registry da `avisos_pendientes` > 0 | Registry no llega a CENTRAL: revisa `WM_CENTRAL_URL` (red interna, puerto 8080) y que `WM_INTERNO_CLAVE` sea la misma en los dos. El log de Registry dice cuál de las dos. |
| El Front dice «API_Central no responde» | `API_CENTRAL_URL` de `wm-front` mal (tiene que ser `http://wm-api.railway.internal:5000`) o `wm-api` parado. |
| WM_W: «API key no válida o aún no activada» | Las API keys nuevas de OpenWeather tardan un rato en activarse. |
