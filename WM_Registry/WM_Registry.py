"""
WM_Registry: alta y baja de las estaciones de riego (WS) mediante una API REST.

Uso (desde la raíz del repo):
    python -m WM_Registry.WM_Registry [--puerto N] [--bd RUTA]

Configuración por variables de entorno (nunca en el código):
    WM_REGISTRY_API_KEY   clave que tiene que enviar quien use la API
    WM_TOKEN_SECRET       secreto para firmar los tokens (el mismo en CENTRAL)
    WM_TOKEN_DURACION_S   validez de cada token en segundos (por defecto 3600)
    WM_CENTRAL_URL        dirección del servidor web de CENTRAL, para avisarle de
                          altas y bajas. En Railway, por la red interna:
                          http://wm-central.railway.internal:8080
    WM_INTERNO_CLAVE      clave de la API interna de CENTRAL (la misma en los dos)
    PORT                  puerto (lo pone Railway; por defecto 8443)

API (todas las rutas de /ws piden la cabecera "Authorization: Bearer <clave>"):
    GET    /                  ¿está vivo? (sin clave). Dice cuántos avisos a
                              CENTRAL quedan pendientes.
    GET    /ws                lista de estaciones registradas
    GET    /ws/WS-04          datos de una estación (404 si no está registrada)
    PUT    /ws/WS-04          alta. Cuerpo {"ubicacion": "River Park"}.
                              Devuelve el token que la WS usará en CENTRAL.
    PUT    /ws/WS-04/token    token nuevo (el anterior caduca o ha caducado)
    DELETE /ws/WS-04          baja

Seguridad del canal: en Railway la API se publica en su dominio https://...
Railway pone el certificado y cifra la conexión (HTTPS), así que la clave de
API, el ID y el token nunca viajan en claro por Internet.

Avisos a CENTRAL (altas y bajas):
    CENTRAL tiene que saber que una WS se ha dado de baja para rechazar su
    token aunque no haya caducado. Cada alta o baja se apunta en la tabla
    "avisos" y un hilo la manda a CENTRAL (PUT o DELETE /interno/ws/WS-04).
    Si CENTRAL está caída, el aviso se queda apuntado y se reintenta cada
    5 s: Registry sigue funcionando sin CENTRAL y ningún aviso se pierde.
    De cada WS solo se guarda el último aviso (lo que importa es cómo está
    ahora): si se da de baja y de alta otra vez con CENTRAL caída, le llega
    solo el alta.

Por qué PUT y no POST para el alta: el ID lo elige la WS (va en la URL), así
que la petición dice "crea el recurso /ws/WS-04". POST se usa cuando el
servidor elige el ID.
"""

import argparse
import hmac
import os
import re
import sqlite3
import threading
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, request

from common.credenciales import crear_token

DURACION_POR_DEFECTO = 3600         # 1 hora
MAX_UBICACION = 100
REINTENTO_AVISOS = 5                # s entre reintentos si CENTRAL no contesta
TIMEOUT_CENTRAL = 3                 # s máximos esperando a CENTRAL


def log(texto: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {texto}", flush=True)


class AvisosCentral:
    """Lleva a CENTRAL los avisos de alta y baja apuntados en la tabla avisos.

    enviar() manda todos los pendientes, del más antiguo al más nuevo, y
    borra cada uno cuando CENTRAL contesta que lo ha recibido. Si CENTRAL no
    responde, para y los deja para el siguiente intento. arrancar() lanza el
    hilo que llama a enviar() cada 5 s, o al momento si hay un aviso nuevo.
    """

    def __init__(self, bd, url_central: str, clave_interna: str):
        self.bd = bd                            # función que abre la BD
        self.url = url_central.rstrip("/")
        self.clave = clave_interna
        self.hay_nuevo = threading.Event()      # despierta al hilo sin esperar 5 s
        self.lock = threading.Lock()            # un solo envío a la vez
        self.central_ok = True                  # para avisar solo de los cambios

    def apuntar(self, conn, metodo: str, ws_id: str, ubicacion, ip: str) -> None:
        """Apunta un aviso dentro de la misma transacción que el alta o la
        baja: o se guardan los dos o ninguno. Antes borra el que quedara de
        esa WS: solo cuenta el último."""
        conn.execute("DELETE FROM avisos WHERE ws_id = ?", (ws_id,))
        conn.execute("INSERT INTO avisos (metodo, ws_id, ubicacion, ip) VALUES (?, ?, ?, ?)",
                     (metodo, ws_id, ubicacion, ip))

    def pendientes(self) -> int:
        with self.bd() as conn:
            return conn.execute("SELECT COUNT(*) FROM avisos").fetchone()[0]

    def enviar(self) -> int:
        """Manda los avisos pendientes. Devuelve cuántos quedan."""
        with self.lock:
            with self.bd() as conn:
                avisos = conn.execute("SELECT * FROM avisos ORDER BY id").fetchall()
            for aviso in avisos:
                if not self._enviar_uno(aviso):
                    break
                with self.bd() as conn:
                    conn.execute("DELETE FROM avisos WHERE id = ?", (aviso["id"],))
            return self.pendientes()

    def _enviar_uno(self, aviso) -> bool:
        """True si CENTRAL lo ha recibido (o no hace falta mandarlo)."""
        metodo, ws_id = aviso["metodo"], aviso["ws_id"]
        que = "ALTA" if metodo == "PUT" else "BAJA"
        try:
            r = requests.request(
                metodo, f"{self.url}/interno/ws/{ws_id}", timeout=TIMEOUT_CENTRAL,
                json={"ubicacion": aviso["ubicacion"]} if metodo == "PUT" else None,
                # X-WM-IP: quién hizo el alta o la baja, para la auditoría de CENTRAL.
                headers={"Authorization": f"Bearer {self.clave}", "X-WM-IP": aviso["ip"] or ""})
        except requests.RequestException as ex:
            self._caida(f"no responde ({ex.__class__.__name__})")
            return False
        # 404 en una baja: CENTRAL no conocía la WS, no hay nada que quitar.
        if r.ok or (metodo == "DELETE" and r.status_code == 404):
            if not self.central_ok:
                log("CENTRAL vuelve a responder: se le mandan los avisos pendientes")
                self.central_ok = True
            log(f"CENTRAL avisada: {que} de {ws_id}")
            return True
        motivo = ("clave interna distinta (WM_INTERNO_CLAVE)" if r.status_code == 401
                  else f"HTTP {r.status_code}")
        self._caida(motivo)
        return False

    def _caida(self, motivo: str) -> None:
        if self.central_ok:
            log(f"[ERROR] Imposible avisar a CENTRAL: {motivo}. "
                f"Los avisos quedan apuntados y se reintenta cada {REINTENTO_AVISOS} s")
            self.central_ok = False

    def arrancar(self) -> None:
        def bucle():
            while True:
                self.hay_nuevo.wait(REINTENTO_AVISOS)
                self.hay_nuevo.clear()
                try:
                    self.enviar()
                except Exception as ex:     # el hilo no debe morir nunca
                    log(f"[ERROR] Avisos a CENTRAL: {ex}")
        threading.Thread(target=bucle, daemon=True).start()


def crear_app(ruta_bd: str, api_key: str, secreto: str,
              duracion_s: float = DURACION_POR_DEFECTO,
              url_central: str = "", clave_interna: str = "",
              hilo_avisos: bool = True) -> Flask:
    """Crea la aplicación Flask. Recibe la configuración por parámetro para
    que los tests puedan usar una BD temporal y sus propias claves.

    Sin url_central no se avisa a CENTRAL (para probar Registry solo). Los
    tests pasan hilo_avisos=False y llaman a app.avisos.enviar() a mano."""
    # Mejor no arrancar que arrancar abierto a cualquiera o firmando con un
    # secreto débil. (crear_token ya comprueba el secreto; aquí se ve antes.)
    if not api_key:
        raise ValueError("Falta WM_REGISTRY_API_KEY")
    crear_token("WS-0", secreto, 1)

    app = Flask(__name__)
    app.json.ensure_ascii = False       # las tildes tal cual en el JSON
    app.json.sort_keys = False          # los campos en el orden en que se escriben

    # --------------------------------------------------------------- BD
    # Una conexión nueva en cada petición: Flask atiende cada petición en un
    # hilo, y así ningún hilo comparte la conexión con otro.
    def bd():
        conn = sqlite3.connect(ruta_bd)
        conn.row_factory = sqlite3.Row  # filas que se leen por nombre: fila["ws_id"]
        return conn

    with bd() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS estaciones (
                            ws_id      TEXT PRIMARY KEY,
                            ubicacion  TEXT NOT NULL,
                            alta       TEXT NOT NULL)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS avisos (
                            id         INTEGER PRIMARY KEY AUTOINCREMENT,
                            metodo     TEXT NOT NULL,      -- PUT (alta) o DELETE (baja)
                            ws_id      TEXT NOT NULL,
                            ubicacion  TEXT,
                            ip         TEXT)""")

    avisos = AvisosCentral(bd, url_central, clave_interna) if url_central else None
    app.avisos = avisos
    if avisos is not None and hilo_avisos:
        avisos.arrancar()
        avisos.hay_nuevo.set()          # los que quedaran de antes de reiniciar

    def avisar(conn, metodo: str, ws_id: str, ubicacion=None) -> None:
        if avisos is not None:
            avisos.apuntar(conn, metodo, ws_id, ubicacion, quien())

    # ---------------------------------------------------------- ayudas
    def error(codigo: int, mensaje: str):
        return jsonify(ok=False, mensaje=mensaje), codigo

    def nuevo_token(ws_id: str) -> dict:
        token = crear_token(ws_id, secreto, duracion_s)
        expira = datetime.now(timezone.utc).timestamp() + duracion_s
        return {"token": token,
                "expira": datetime.fromtimestamp(expira, timezone.utc)
                                  .isoformat(timespec="seconds")}

    def quien() -> str:
        # Detrás de Railway, la IP real del cliente llega en X-Forwarded-For.
        return request.headers.get("X-Forwarded-For", request.remote_addr or "?").split(",")[0]

    # ------------------------------------------------ autenticación
    @app.before_request
    def comprobar_clave():
        """Se ejecuta antes de cada petición. Todo /ws necesita la clave."""
        if not request.path.startswith("/ws"):
            return None
        cabecera = request.headers.get("Authorization", "")
        enviada = cabecera[len("Bearer "):] if cabecera.startswith("Bearer ") else ""
        # compare_digest tarda lo mismo acierte o no (con == se podría
        # adivinar la clave midiendo el tiempo de respuesta).
        if not hmac.compare_digest(enviada.encode("utf-8"), api_key.encode("utf-8")):
            log(f"Clave de API incorrecta desde {quien()}: {request.method} {request.path}")
            return error(401, "Clave de API incorrecta o ausente")
        return None

    # ---------------------------------------------------------- rutas
    @app.get("/")
    def vivo():
        return jsonify(ok=True, servicio="WM_Registry",
                       avisos_pendientes=avisos.pendientes() if avisos else None)

    @app.get("/ws")
    def listar():
        with bd() as conn:
            filas = conn.execute("SELECT * FROM estaciones ORDER BY ws_id").fetchall()
        return jsonify([dict(f) for f in filas])

    @app.get("/ws/<ws_id>")
    def consultar(ws_id):
        with bd() as conn:
            fila = conn.execute("SELECT * FROM estaciones WHERE ws_id = ?",
                                (ws_id,)).fetchone()
        if fila is None:
            return error(404, f"{ws_id} no está registrada")
        return jsonify(dict(fila))

    @app.put("/ws/<ws_id>")
    def alta(ws_id):
        if not re.fullmatch(r"WS-\d+", ws_id):
            return error(400, "ID no válido (formato WS-<número>)")
        # silent=True: si el cuerpo no es JSON (o no está en UTF-8), devuelve
        # None en vez de lanzar un error.
        datos = request.get_json(silent=True)
        if not isinstance(datos, dict):
            return error(400, 'El cuerpo tiene que ser JSON en UTF-8: '
                              '{"ubicacion": "..."}')
        ubicacion = datos.get("ubicacion")
        # '#' separa los campos de las tramas de socket: no puede ir dentro.
        if (not isinstance(ubicacion, str) or not ubicacion.strip()
                or "#" in ubicacion or len(ubicacion) > MAX_UBICACION):
            return error(400, f"Falta la ubicación (texto de 1 a {MAX_UBICACION} "
                              "caracteres, sin '#')")
        ubicacion = ubicacion.strip()
        ahora = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            with bd() as conn:
                conn.execute("INSERT INTO estaciones VALUES (?, ?, ?)",
                             (ws_id, ubicacion, ahora))
                avisar(conn, "PUT", ws_id, ubicacion)
        except sqlite3.IntegrityError:                  # ws_id es clave primaria
            return error(409, f"{ws_id} ya está registrada")
        log(f"ALTA de {ws_id} ({ubicacion}) desde {quien()}")
        if avisos is not None:
            avisos.hay_nuevo.set()
        return jsonify(ws_id=ws_id, ubicacion=ubicacion, **nuevo_token(ws_id)), 201

    @app.put("/ws/<ws_id>/token")
    def renovar(ws_id):
        with bd() as conn:
            existe = conn.execute("SELECT 1 FROM estaciones WHERE ws_id = ?",
                                  (ws_id,)).fetchone()
        if existe is None:
            return error(404, f"{ws_id} no está registrada")
        log(f"Token renovado para {ws_id} desde {quien()}")
        return jsonify(ws_id=ws_id, **nuevo_token(ws_id))

    @app.delete("/ws/<ws_id>")
    def baja(ws_id):
        with bd() as conn:
            borradas = conn.execute("DELETE FROM estaciones WHERE ws_id = ?",
                                    (ws_id,)).rowcount
            if borradas:
                avisar(conn, "DELETE", ws_id)
        if borradas == 0:
            return error(404, f"{ws_id} no está registrada")
        log(f"BAJA de {ws_id} desde {quien()}")
        if avisos is not None:
            avisos.hay_nuevo.set()
        return jsonify(ok=True, mensaje=f"{ws_id} dada de baja")

    return app


def main():
    p = argparse.ArgumentParser(description="WM_Registry: alta y baja de las WS")
    p.add_argument("--puerto", type=int, default=int(os.environ.get("PORT", 8443)))
    p.add_argument("--bd", default=os.environ.get("BD", "wm_registry.db"))
    args = p.parse_args()

    try:
        app = crear_app(args.bd,
                        os.environ.get("WM_REGISTRY_API_KEY", ""),
                        os.environ.get("WM_TOKEN_SECRET", ""),
                        float(os.environ.get("WM_TOKEN_DURACION_S", DURACION_POR_DEFECTO)),
                        os.environ.get("WM_CENTRAL_URL", ""),
                        os.environ.get("WM_INTERNO_CLAVE", ""))
    except ValueError as ex:
        raise SystemExit(f"[ERROR] Configuración: {ex}")
    if app.avisos is None:
        print("[AVISO] Falta WM_CENTRAL_URL: CENTRAL no se enterará de las bajas", flush=True)
    elif not os.environ.get("WM_INTERNO_CLAVE"):
        print("[AVISO] Falta WM_INTERNO_CLAVE: CENTRAL rechazará los avisos", flush=True)
    print(f"WM_Registry escuchando en el puerto {args.puerto} (BD {args.bd})"
          + (f", avisa a CENTRAL en {app.avisos.url}" if app.avisos else ""), flush=True)
    # 0.0.0.0: atiende en todas las interfaces (necesario en Docker y Railway).
    # threaded=True: cada petición en su hilo, así varias WS a la vez no se esperan.
    app.run(host="0.0.0.0", port=args.puerto, threaded=True)


if __name__ == "__main__":
    main()
