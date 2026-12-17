"""
Servidor web de CENTRAL. Dos usos:

1. Panel de CENTRAL (para el operador): el mismo panel que la consola, en el
   navegador, y los botones de las órdenes del punto 11 del enunciado
   (iniciar riego, bloquear y activar, en una WS o en todas) y, en la
   Release 2, "Restaurar claves" (D3).
   Por qué web: en Railway CENTRAL no tiene pantalla ni teclado; Railway sí da
   una dirección https pública a un puerto web.

2. API interna (Release 2) para los otros servicios del sistema:
     - API_Central (D6) pregunta aquí el estado y reenvía lo que manda WM_W.
       API_Central es un proceso aparte que NO abre la BD de CENTRAL: en
       Railway un volumen no se puede compartir entre servicios, y así la BD
       tiene un solo dueño (decisión 2 del reparto).
     - WM_Registry avisa aquí de las altas y bajas de las WS.
   Va protegida con otra clave (WM_INTERNO_CLAVE), que solo conocen esos
   servicios: "Authorization: Bearer <clave>".

Se usa http.server, de la biblioteca estándar de Python: no hace falta
instalar nada. ThreadingHTTPServer atiende cada petición en su propio hilo.

Rutas del panel (clave WM_PANEL_CLAVE con autenticación básica de HTTP):
  GET  /             -> la página (panel.html). Pide /api/estado cada segundo.
  GET  /api/estado   -> JSON con la foto de la red (Central.foto()).
  POST /api/orden    -> {"orden": "iniciar"|"bloquear"|"activar"|"restaurar",
                         "ws_id": "WS-04" o "TODAS",
                         "duracion_s": 30 (solo para "iniciar")}

Rutas internas (Bearer WM_INTERNO_CLAVE):
  GET    /interno/estado              todo junto (formato del contrato)
  GET    /interno/ws                  estaciones
  GET    /interno/operarios           operarios
  GET    /interno/riegos              en curso y últimos terminados
  GET    /interno/auditoria?limite=N  últimos eventos de auditoría
  PUT    /interno/clima/WS-04         dato de clima de WM_W
  DELETE /interno/clima/WS-04/alerta  WM_W cancela la alerta
  DELETE /interno/clima/WS-04         WM_W deja de vigilar esa WS (se olvida su clima)
  PUT    /interno/clima/openweather   WM_W dice si OpenWeather responde
  PUT    /interno/ws/WS-04            WM_Registry: alta {"ubicacion": "..."}
  DELETE /interno/ws/WS-04            WM_Registry: baja
La cabecera opcional X-WM-IP lleva la IP de quien llamó a API_Central (para
la auditoría): si no, CENTRAL solo vería la IP de API_Central.
"""

from __future__ import annotations      # "X | None" en Python 3.9

import base64
import hmac
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from WM_Central import auditoria as au

HTML = Path(__file__).with_name("panel.html")
MAX_CUERPO = 10_000          # bytes; una orden ocupa menos de 100
MAX_DURACION = 3600          # s; límite razonable para un riego pedido a mano
RE_WS = re.compile(r"WS-\d+")


class ErrorPeticion(Exception):
    """Petición incorrecta: lleva el código HTTP y el mensaje que se devuelve."""

    def __init__(self, codigo: int, mensaje: str):
        super().__init__(mensaje)
        self.codigo = codigo
        self.mensaje = mensaje


class PanelWeb:
    def __init__(self, central, puerto: int, clave: str | None = None,
                 clave_interna: str | None = None):
        self.central = central
        self.puerto = puerto
        self.clave = clave or None                   # "" se trata como "sin clave"
        self.clave_interna = clave_interna or None   # sin ella, /interno no funciona

    def arrancar(self) -> int:
        """Abre el puerto y atiende en un hilo aparte. Devuelve el puerto real
        (con puerto 0 lo elige el sistema: lo usan los tests)."""
        panel = self

        # El servidor crea un objeto Manejador por petición. Se define aquí
        # dentro para que vea "panel" (y con él la Central).
        class Manejador(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass                         # sin una línea por petición

            # Los cuatro métodos HTTP pasan por el mismo sitio.
            def do_GET(self):
                self._atender("GET")

            def do_POST(self):
                self._atender("POST")

            def do_PUT(self):
                self._atender("PUT")

            def do_DELETE(self):
                self._atender("DELETE")

            def _atender(self, metodo):
                largo = int(self.headers.get("Content-Length") or 0)
                if largo > MAX_CUERPO:
                    # No leemos 10 KB+ de nadie; cerramos la conexión.
                    self.close_connection = True
                    return self._json(413, {"ok": False, "mensaje": "Demasiado grande"})
                # El cuerpo se lee SIEMPRE, antes de mirar la clave o la ruta.
                # Si respondiéramos 401/404 sin leerlo, al cerrar la conexión
                # quedarían bytes sin leer en el socket y Windows la corta de
                # golpe (RST): el navegador vería "conexión anulada" en vez de
                # la respuesta. Linux no lo hace, por eso solo fallaba en Windows.
                cuerpo = self.rfile.read(largo) if largo else b""
                url = urlsplit(self.path)
                try:
                    if url.path.startswith("/interno/"):
                        codigo, datos = panel.interno(self, metodo, url, cuerpo)
                    else:
                        if not panel._autorizado(self):
                            return
                        codigo, datos = panel.ruta_panel(self, metodo, url.path, cuerpo)
                except ErrorPeticion as ex:
                    codigo, datos = ex.codigo, {"ok": False, "mensaje": ex.mensaje}
                except ValueError as ex:          # JSON roto o datos inválidos
                    codigo, datos = 400, {"ok": False, "mensaje": str(ex)}
                if codigo == 200 and isinstance(datos, bytes):
                    return self._responder(200, datos, "text/html; charset=utf-8")
                self._json(codigo, datos)

            def _json(self, codigo, datos):
                cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
                self._responder(codigo, cuerpo, "application/json; charset=utf-8")

            def _responder(self, codigo, cuerpo, tipo, extra=None):
                self.send_response(codigo)
                self.send_header("Content-Type", tipo)
                self.send_header("Content-Length", str(len(cuerpo)))
                self.send_header("Cache-Control", "no-store")
                for k, v in (extra or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(cuerpo)

        # 0.0.0.0: atiende en todas las interfaces (necesario en Docker/Railway).
        self.servidor = ThreadingHTTPServer(("0.0.0.0", self.puerto), Manejador)
        self.servidor.daemon_threads = True  # los hilos mueren al cerrar CENTRAL
        self.puerto = self.servidor.server_address[1]
        threading.Thread(target=self.servidor.serve_forever, daemon=True).start()
        self.central.log(f"Panel web en el puerto {self.puerto}"
                         + (" (con clave)" if self.clave else "")
                         + ("" if self.clave_interna else " · API interna DESACTIVADA "
                            "(falta WM_INTERNO_CLAVE)"))
        return self.puerto

    # ---------------------------------------------------------- utilidades
    @staticmethod
    def ip_cliente(manejador) -> str:
        """IP de quien hace la petición. Detrás del proxy de Railway, la IP
        real va en la cabecera X-Forwarded-For (la primera de la lista)."""
        reenviada = manejador.headers.get("X-Forwarded-For", "")
        return reenviada.split(",")[0].strip() or manejador.client_address[0]

    def _autorizado(self, manejador) -> bool:
        """Clave del panel. Si falta o es mala, responde 401 y devuelve False.

        La cabecera es "Authorization: Basic <base64 de usuario:clave>".
        hmac.compare_digest compara en tiempo constante: con == un atacante
        podría deducir la clave midiendo cuánto tarda la respuesta.
        """
        if self.clave is None:
            return True
        cabecera = manejador.headers.get("Authorization", "")
        if cabecera.startswith("Basic "):
            try:
                _, _, clave = base64.b64decode(cabecera[6:]).decode("utf-8").partition(":")
                if hmac.compare_digest(clave.encode("utf-8"), self.clave.encode("utf-8")):
                    return True
            except ValueError:               # base64 o UTF-8 inválidos
                pass
            # Solo se audita si se intentó con una clave: la primera petición
            # de cualquier navegador va sin ella (por eso sale la ventana).
            self.central.auditar("PANEL", au.ACCESO_DENEGADO, self.ip_cliente(manejador),
                                 ruta=manejador.path)
        manejador._responder(401, b"Clave necesaria", "text/plain; charset=utf-8",
                             {"WWW-Authenticate": 'Basic realm="WM_Central"'})
        return False

    @staticmethod
    def _cuerpo_json(cuerpo: bytes) -> dict:
        datos = json.loads(cuerpo or b"{}")
        if not isinstance(datos, dict):
            raise ValueError("El cuerpo tiene que ser un objeto JSON")
        return datos

    # --------------------------------------------------------- panel
    def ruta_panel(self, manejador, metodo, ruta, cuerpo):
        if metodo == "GET" and ruta == "/":
            return 200, HTML.read_bytes()
        if metodo == "GET" and ruta == "/api/estado":
            return 200, self.central.foto()
        if metodo == "POST" and ruta == "/api/orden":
            codigo, mensaje = self.ejecutar_orden(self._cuerpo_json(cuerpo),
                                                  self.ip_cliente(manejador))
            return codigo, {"ok": codigo == 200, "mensaje": mensaje}
        raise ErrorPeticion(404, "No existe")

    def ejecutar_orden(self, orden: dict, ip: str | None = None) -> tuple[int, str]:
        """Valida la orden del navegador y la ejecuta.

        Todo lo que llega del navegador se comprueba: no nos fiamos de que la
        página mande siempre datos correctos (cualquiera puede hacer un POST).
        """
        if not isinstance(orden, dict):
            raise ValueError("La orden tiene que ser un objeto JSON")
        tipo = orden.get("orden")
        ws_id = orden.get("ws_id")
        if tipo not in ("iniciar", "bloquear", "activar", "restaurar"):
            raise ValueError("Orden desconocida")
        if not isinstance(ws_id, str):
            raise ValueError("Falta ws_id")
        todas = ws_id == "TODAS"
        if not todas and self.central.red.get(ws_id) is None:
            return 404, f"La estación {ws_id} no existe"

        if tipo == "restaurar":
            # Restaurar claves es de UNA estación (lo dice el enunciado): con
            # "Todas" sería demasiado fácil dejar la red entera sin servicio.
            if todas:
                raise ValueError("Restaurar claves se hace estación a estación")
            self.central.restaurar_claves(ws_id, "CENTRAL", ip)
            return 200, (f"Claves de {ws_id} restauradas: queda fuera de servicio "
                         f"hasta que se autentique desde el menú de su Monitor")

        kafka = self.central.kafka
        if kafka is None:
            return 503, "CENTRAL no está conectada a Kafka"
        if tipo == "iniciar":
            duracion = orden.get("duracion_s")
            # bool es un tipo de int en Python: True pasaría como 1 sin esto.
            if (not isinstance(duracion, int) or isinstance(duracion, bool)
                    or not 1 <= duracion <= MAX_DURACION):
                raise ValueError(f"La duración tiene que ser de 1 a {MAX_DURACION} s")
            self.central.log(f"Orden de CENTRAL: regar {ws_id} durante {duracion} s")
            if todas:
                kafka.iniciar_todas(duracion)
            else:
                kafka.iniciar_riego(ws_id, duracion)
        elif tipo == "bloquear":
            if todas:
                kafka.bloquear_todas(ip)
            else:
                kafka.bloquear_ws(ws_id, ip)
        else:
            if todas:
                kafka.activar_todas(ip)
            else:
                kafka.activar_ws(ws_id, ip)
        return 200, f"Orden '{tipo}' enviada a {'todas las estaciones' if todas else ws_id}"

    # ------------------------------------------------------ API interna
    def interno(self, manejador, metodo, url, cuerpo):
        """Rutas /interno/... Devuelve (código, datos JSON)."""
        ip = manejador.headers.get("X-WM-IP") or self.ip_cliente(manejador)
        if self.clave_interna is None:
            raise ErrorPeticion(503, "API interna desactivada (falta WM_INTERNO_CLAVE)")
        cabecera = manejador.headers.get("Authorization", "")
        dada = cabecera[7:] if cabecera.startswith("Bearer ") else ""
        if not hmac.compare_digest(dada.encode("utf-8"), self.clave_interna.encode("utf-8")):
            self.central.auditar("API_INTERNA", au.ACCESO_DENEGADO, ip, ruta=url.path)
            raise ErrorPeticion(401, "Clave interna incorrecta")

        partes = url.path.strip("/").split("/")[1:]    # sin el "interno"
        c = self.central
        if metodo == "GET":
            if partes == ["estado"]:
                return 200, c.estado_api()
            if partes == ["ws"]:
                return 200, c.estado_api()["ws"]
            if partes == ["operarios"]:
                return 200, c.operarios_api()
            if partes == ["riegos"]:
                return 200, {"en_curso": c.estado_api()["riegos"],
                             "terminados": c.bd.ultimos_riegos()}
            if partes == ["auditoria"]:
                limite = parse_qs(url.query).get("limite", ["100"])[0]
                if not limite.isdigit():
                    raise ValueError("limite tiene que ser un número")
                return 200, c.bd.listar_auditoria(min(int(limite), 1000))
        elif metodo == "PUT" and partes == ["clima", "openweather"]:
            datos = self._cuerpo_json(cuerpo)
            c.estado_openweather(bool(datos.get("ok")), str(datos.get("detalle") or ""), ip)
            return 200, {"ok": True}
        elif metodo == "PUT" and len(partes) == 2 and partes[0] == "clima":
            datos = self._cuerpo_json(cuerpo)
            if not c.recibir_clima(self._ws(partes[1]), datos, ip):
                raise ErrorPeticion(404, f"La estación {partes[1]} no existe")
            return 200, {"ok": True}
        elif metodo == "DELETE" and len(partes) == 2 and partes[0] == "clima":
            if not c.quitar_clima(self._ws(partes[1]), ip):
                raise ErrorPeticion(404, f"La estación {partes[1]} no existe")
            return 200, {"ok": True}
        elif metodo == "DELETE" and len(partes) == 3 and partes[0] == "clima" \
                and partes[2] == "alerta":
            if not c.cancelar_alerta_clima(self._ws(partes[1]), ip):
                raise ErrorPeticion(404, f"La estación {partes[1]} no existe")
            return 200, {"ok": True}
        elif metodo == "PUT" and len(partes) == 2 and partes[0] == "ws":
            ubicacion = self._cuerpo_json(cuerpo).get("ubicacion")
            # '#' separa los campos de las tramas de socket: no puede ir dentro.
            if not isinstance(ubicacion, str) or not ubicacion.strip() or "#" in ubicacion:
                raise ValueError("Falta la ubicación (texto sin '#')")
            c.alta_registry(self._ws(partes[1]), ubicacion.strip()[:100], ip)
            return 200, {"ok": True}
        elif metodo == "DELETE" and len(partes) == 2 and partes[0] == "ws":
            if not c.baja_registry(self._ws(partes[1]), ip):
                raise ErrorPeticion(404, f"La estación {partes[1]} no existe")
            return 200, {"ok": True}
        raise ErrorPeticion(404, "No existe")

    @staticmethod
    def _ws(ws_id: str) -> str:
        if not RE_WS.fullmatch(ws_id):
            raise ValueError("ID de estación no válido (formato WS-<número>)")
        return ws_id
