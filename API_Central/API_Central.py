"""
API_Central: API REST pública de WaterManagement (Release 2, D6).

Uso (desde la raíz del repo):
    python -m API_Central.API_Central [--puerto N] [--central URL]

Configuración por variables de entorno (los secretos nunca en el código):
    WM_CENTRAL_URL     dirección del servidor web de CENTRAL. En Railway, por la
                       red interna: http://wm-central.railway.internal:8080
    WM_INTERNO_CLAVE   clave de la API interna de CENTRAL (la misma en los dos)
    WM_API_KEY         clave que tiene que mandar WM_W para escribir (PUT/DELETE)
    PORT               puerto (lo pone Railway; por defecto 5000)

Qué es y por qué es un proceso aparte:
  - El enunciado pide una API REST que permita consultar el estado de los
    operarios, las WS y los riegos en curso (la consume el Front) y que WM_W
    use para avisar de las alertas climáticas y de su cancelación.
  - Es un servicio separado de CENTRAL (arquitectura SOA): si API_Central se
    cae, CENTRAL sigue funcionando (sockets, Kafka, panel) y al revés.
  - NO abre la BD de CENTRAL. En Railway un volumen no se puede compartir
    entre servicios y, además, una BD con dos dueños escribiendo a la vez da
    problemas. API_Central pregunta a CENTRAL por su API interna. Si CENTRAL
    no responde, devuelve 503 y el Front lo muestra.

API (JSON):
  Lectura, pública (Front, navegador, Postman):
    GET    /                   ¿está vivo?
    GET    /estado             todo junto en un JSON (el Front lo pide cada segundo)
    GET    /ws                 estaciones: estado, registro, token, error, clima...
    GET    /ws/WS-04           una estación
    GET    /operarios          operarios y en qué WS están regando
    GET    /riegos             riegos en curso y últimos terminados
    GET    /auditoria?limite=N últimos eventos de auditoría
  Escritura, solo WM_W ("Authorization: Bearer <WM_API_KEY>"):
    PUT    /clima/WS-04             {"ciudad","temp","lluvia","alerta","descripcion"}
    DELETE /clima/WS-04/alerta      cancelar la alerta
    DELETE /clima/WS-04             WM_W deja de vigilar esa WS: CENTRAL olvida su clima
    PUT    /clima/openweather       {"ok": false, "detalle": "..."} si OpenWeather falla

Nunca se publica el token ni la clave de una WS: solo su estado.
"""

import argparse
import hmac
import os
import re

import requests
from flask import Flask, jsonify, request

TIMEOUT_CENTRAL = 3          # s; si CENTRAL tarda más, se da por caída (503)
RE_WS = re.compile(r"WS-\d+")


def crear_app(url_central: str, clave_interna: str, api_key: str) -> Flask:
    """Crea la aplicación Flask. Se separa de main() para poder probarla."""
    app = Flask(__name__)
    # Que Flask no reordene las claves del JSON (sale en el orden del contrato).
    app.json.sort_keys = False
    url_central = url_central.rstrip("/")

    # ------------------------------------------------------------ utilidades
    def ip_cliente() -> str:
        """IP real de quien llama. Detrás del proxy de Railway llega en
        X-Forwarded-For; se pasa a CENTRAL para la auditoría."""
        reenviada = request.headers.get("X-Forwarded-For", "")
        return reenviada.split(",")[0].strip() or request.remote_addr or ""

    def error(codigo: int, mensaje: str, **extra):
        return jsonify(ok=False, mensaje=mensaje, **extra), codigo

    def a_central(metodo: str, ruta: str, **extra):
        """Reenvía la petición a la API interna de CENTRAL.

        Devuelve la respuesta de Flask: la misma que dé CENTRAL o, si CENTRAL
        no responde, 503 con "central": false (el Front lo enseña).
        """
        try:
            r = requests.request(
                metodo, f"{url_central}/interno{ruta}", timeout=TIMEOUT_CENTRAL,
                headers={"Authorization": f"Bearer {clave_interna}", "X-WM-IP": ip_cliente()},
                **extra)
        except requests.RequestException as e:
            return error(503, f"CENTRAL no responde ({e.__class__.__name__})", central=False)
        try:
            datos = r.json()
        except ValueError:
            return error(502, f"Respuesta no válida de CENTRAL (HTTP {r.status_code})")
        if r.status_code == 401:
            # Es un fallo de configuración NUESTRO (WM_INTERNO_CLAVE distinta),
            # no de quien llama: no le devolvemos un 401 que le confunda.
            return error(502, "API_Central y CENTRAL no tienen la misma WM_INTERNO_CLAVE")
        return jsonify(datos), r.status_code

    def comprobar_api_key():
        """Las rutas de escritura piden la clave de WM_W. compare_digest
        compara en tiempo constante (no se puede adivinar midiendo tiempos)."""
        cabecera = request.headers.get("Authorization", "")
        dada = cabecera[7:] if cabecera.startswith("Bearer ") else ""
        if not api_key or not hmac.compare_digest(dada.encode(), api_key.encode()):
            return error(401, "Clave de API incorrecta")
        return None

    def ws_valida(ws_id: str):
        if not RE_WS.fullmatch(ws_id):
            return error(400, "ID de estación no válido (formato WS-<número>)")
        return None

    # El Front puede estar en otro dominio (otro servicio de Railway) y pedir
    # los datos desde el navegador: hay que permitirlo con CORS. Solo afecta
    # a la lectura: escribir sigue necesitando la clave de API.
    @app.after_request
    def cors(respuesta):
        respuesta.headers["Access-Control-Allow-Origin"] = "*"
        respuesta.headers["Access-Control-Allow-Headers"] = "Authorization, Content-Type"
        respuesta.headers["Access-Control-Allow-Methods"] = "GET, PUT, DELETE, OPTIONS"
        respuesta.headers["Cache-Control"] = "no-store"
        return respuesta

    # --------------------------------------------------------------- lectura
    @app.get("/")
    def vivo():
        return jsonify(servicio="API_Central", ok=True)

    @app.get("/estado")
    def estado():
        return a_central("GET", "/estado")

    @app.get("/ws")
    def lista_ws():
        return a_central("GET", "/ws")

    @app.get("/ws/<ws_id>")
    def una_ws(ws_id):
        if (mal := ws_valida(ws_id)) is not None:
            return mal
        respuesta, codigo = a_central("GET", "/ws")
        if codigo != 200:
            return respuesta, codigo
        for ws in respuesta.get_json():
            if ws["ws_id"] == ws_id:
                return jsonify(ws)
        return error(404, f"{ws_id} no existe")

    @app.get("/operarios")
    def operarios():
        return a_central("GET", "/operarios")

    @app.get("/riegos")
    def riegos():
        return a_central("GET", "/riegos")

    @app.get("/auditoria")
    def auditoria():
        limite = request.args.get("limite", "100")
        if not limite.isdigit():
            return error(400, "limite tiene que ser un número")
        return a_central("GET", "/auditoria", params={"limite": limite})

    # ------------------------------------------------------- escritura (WM_W)
    @app.put("/clima/openweather")
    def openweather():
        if (mal := comprobar_api_key()) is not None:
            return mal
        datos = request.get_json(silent=True)
        if not isinstance(datos, dict) or not isinstance(datos.get("ok"), bool):
            return error(400, 'Cuerpo: {"ok": true|false, "detalle": "..."}')
        return a_central("PUT", "/clima/openweather",
                         json={"ok": datos["ok"], "detalle": str(datos.get("detalle", ""))[:200]})

    @app.put("/clima/<ws_id>")
    def clima(ws_id):
        if (mal := comprobar_api_key()) is not None:
            return mal
        if (mal := ws_valida(ws_id)) is not None:
            return mal
        datos = request.get_json(silent=True)
        # Todo lo que llega de fuera se valida antes de pasárselo a CENTRAL.
        if not isinstance(datos, dict):
            return error(400, "El cuerpo tiene que ser JSON")
        temp = datos.get("temp")
        if not isinstance(temp, (int, float)) or isinstance(temp, bool):
            return error(400, "temp tiene que ser un número")
        if not isinstance(datos.get("alerta"), bool):
            return error(400, "alerta tiene que ser true o false")
        limpio = {"ciudad": str(datos.get("ciudad", ""))[:80], "temp": temp,
                  "lluvia": bool(datos.get("lluvia")), "alerta": datos["alerta"],
                  "descripcion": str(datos.get("descripcion", ""))[:80]}
        return a_central("PUT", f"/clima/{ws_id}", json=limpio)

    @app.delete("/clima/<ws_id>/alerta")
    def cancelar(ws_id):
        if (mal := comprobar_api_key()) is not None:
            return mal
        if (mal := ws_valida(ws_id)) is not None:
            return mal
        return a_central("DELETE", f"/clima/{ws_id}/alerta")

    @app.delete("/clima/<ws_id>")
    def quitar(ws_id):
        if (mal := comprobar_api_key()) is not None:
            return mal
        if (mal := ws_valida(ws_id)) is not None:
            return mal
        return a_central("DELETE", f"/clima/{ws_id}")

    return app


def main():
    p = argparse.ArgumentParser(description="API_Central de WaterManagement")
    p.add_argument("--puerto", type=int, default=int(os.environ.get("PORT", 5000)))
    p.add_argument("--central", default=os.environ.get("WM_CENTRAL_URL", "http://127.0.0.1:8080"),
                   help="URL del servidor web de CENTRAL")
    args = p.parse_args()
    clave_interna = os.environ.get("WM_INTERNO_CLAVE", "")
    api_key = os.environ.get("WM_API_KEY", "")
    if not clave_interna:
        print("[AVISO] Falta WM_INTERNO_CLAVE: CENTRAL rechazará todas las consultas")
    if not api_key:
        print("[AVISO] Falta WM_API_KEY: WM_W no podrá enviar el clima")
    app = crear_app(args.central, clave_interna, api_key)
    print(f"API_Central en el puerto {args.puerto}, CENTRAL en {args.central}", flush=True)
    # host 0.0.0.0: atiende en todas las interfaces (necesario en Docker/Railway).
    # threaded=True: cada petición en su hilo (el Front pregunta cada segundo).
    app.run(host="0.0.0.0", port=args.puerto, threaded=True)


if __name__ == "__main__":
    main()
