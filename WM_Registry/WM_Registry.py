"""
WM_Registry: alta y baja de las estaciones de riego (WS) mediante una API REST.

Uso (desde la raíz del repo):
    python -m WM_Registry.WM_Registry [--puerto N] [--bd RUTA]

Configuración por variables de entorno (nunca en el código):
    WM_REGISTRY_API_KEY   clave que tiene que enviar quien use la API
    WM_TOKEN_SECRET       secreto para firmar los tokens (el mismo en CENTRAL)
    WM_TOKEN_DURACION_S   validez de cada token en segundos (por defecto 3600)
    PORT                  puerto (lo pone Railway; por defecto 8443)

API (todas las rutas de /ws piden la cabecera "Authorization: Bearer <clave>"):
    GET    /                  ¿está vivo? (sin clave)
    GET    /ws                lista de estaciones registradas
    GET    /ws/WS-04          datos de una estación (404 si no está registrada)
    PUT    /ws/WS-04          alta. Cuerpo {"ubicacion": "River Park"}.
                              Devuelve el token que la WS usará en CENTRAL.
    PUT    /ws/WS-04/token    token nuevo (el anterior caduca o ha caducado)
    DELETE /ws/WS-04          baja

Seguridad del canal: en Railway la API se publica en su dominio https://...
Railway pone el certificado y cifra la conexión (HTTPS), así que la clave de
API, el ID y el token nunca viajan en claro por Internet.

Por qué PUT y no POST para el alta: el ID lo elige la WS (va en la URL), así
que la petición dice "crea el recurso /ws/WS-04". POST se usa cuando el
servidor elige el ID.
"""

import argparse
import hmac
import os
import re
import sqlite3
from datetime import datetime, timezone

from flask import Flask, jsonify, request

from common.credenciales import crear_token

DURACION_POR_DEFECTO = 3600         # 1 hora
MAX_UBICACION = 100


def crear_app(ruta_bd: str, api_key: str, secreto: str,
              duracion_s: float = DURACION_POR_DEFECTO) -> Flask:
    """Crea la aplicación Flask. Recibe la configuración por parámetro para
    que los tests puedan usar una BD temporal y sus propias claves."""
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

    def log(texto: str) -> None:
        print(f"[{datetime.now():%H:%M:%S}] {texto}", flush=True)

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
        return jsonify(ok=True, servicio="WM_Registry")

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
        except sqlite3.IntegrityError:                  # ws_id es clave primaria
            return error(409, f"{ws_id} ya está registrada")
        log(f"ALTA de {ws_id} ({ubicacion}) desde {quien()}")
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
        if borradas == 0:
            return error(404, f"{ws_id} no está registrada")
        log(f"BAJA de {ws_id} desde {quien()}")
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
                        float(os.environ.get("WM_TOKEN_DURACION_S", DURACION_POR_DEFECTO)))
    except ValueError as ex:
        raise SystemExit(f"[ERROR] Configuración: {ex}")
    print(f"WM_Registry escuchando en el puerto {args.puerto} (BD {args.bd})", flush=True)
    # 0.0.0.0: atiende en todas las interfaces (necesario en Docker y Railway).
    # threaded=True: cada petición en su hilo, así varias WS a la vez no se esperan.
    app.run(host="0.0.0.0", port=args.puerto, threaded=True)


if __name__ == "__main__":
    main()
