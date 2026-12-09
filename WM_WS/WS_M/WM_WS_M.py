"""
WM_WS_M · Monitor de una Watering Station (WS). Release 2.

Uso (siempre desde la raíz del repositorio, para que funcione 'from common ...'):
    python -m WM_WS.WS_M.WM_WS_M <puerto_engine> <ip_central:puerto> <ws_id>
           --registry https://... [--ubicacion "..."] [--cert-central RUTA]
           [--datos CARPETA] [--ip IP_DEL_PC]

    La clave de API de WM_Registry se pasa en la variable de entorno
    WM_REGISTRY_API_KEY (no en la línea de órdenes: ahí se queda en el historial).

Qué hace:
  1. WM_Registry (HTTPS, API REST), desde el menú:
       1 = alta: guarda el token que devuelve (fichero credenciales_WS-04.json)
       2 = renovar el token          4 = baja
  2. CENTRAL (socket con TLS). Comprueba que el certificado es el de NUESTRA
     CENTRAL (fichero central.crt) antes de enviar nada. Después:
       ENQ -> ACK
       AUTH#WS-04#<token>#<AUTO|MANUAL>#<ip del PC> -> OK#AUTH#<clave AES>
     CENTRAL devuelve la clave de cifrado de esta WS. Desde ahí, todas las
     tramas van cifradas con ella:  C#<cifrado de "ALIVE#WS-04">
  3. ALIVE cada 2 s. Si se pierde CENTRAL, reconecta solo (AUTO). Si CENTRAL
     dice que el token ha caducado, lo renueva en Registry y reintenta.
  4. Si CENTRAL revoca la clave (restaurar claves), la WS queda fuera de
     servicio y NO reconecta sola: hay que autenticarse con la opción 3 del
     menú (MANUAL), como pide el enunciado.
  5. Engine (socket local): ENQ -> ACK, HELLO -> ID#WS-04. Le pasa la clave
     (CLAVE#<clave>, o SINCLAVE si se revoca) y le manda HEALTH cada segundo.
     Si contesta KO, tarda más de 3 s o se desconecta: LEAK a CENTRAL.

Hilos:
  - Principal: el menú (teclado).
  - hilo_engine: servidor del Engine y latido HEALTH.
  - hilo_alive: ALIVE cada 2 s y reconexión con CENTRAL.
El socket de CENTRAL lo usan varios hilos: todo intercambio va dentro de
'lock_central'. Los intentos de conexión van dentro de 'lock_conexion'.
"""
import argparse
import json
import os
import re
import socket
import ssl
import sys
import threading
import time
from datetime import datetime

import requests

from common.cifrado import ErrorCifrado, cifrar, descifrar
from common.protocol import ACK, ENQ, EOT, enviar_trama, leer_byte, peticion, recibir_trama
from common.utilidades import crear_servidor, ip_puerto, log

INTERVALO_ALIVE = 2      # s entre ALIVE (CENTRAL desconecta la WS a los 5 s sin ALIVE)
INTERVALO_HEALTH = 1     # s entre HEALTH al Engine (lo pide el enunciado)
TIMEOUT_ENGINE = 3       # s sin respuesta del Engine = fuga (contrato)
TIMEOUT_CENTRAL = 5      # s máximos esperando a CENTRAL antes de darla por caída
TIMEOUT_REGISTRY = 5     # s máximos esperando a WM_Registry

# Resultados de un intento de autenticación
OK = "OK"
DENEGADA = "DENEGADA"            # CENTRAL dice que no: se espera al menú
SIN_CONEXION = "SIN_CONEXION"    # no se pudo hablar con CENTRAL: se reintenta solo

# ---------------------------------------------------------------------------
# Validación de argumentos (argparse llama a estas funciones con el texto tal cual)
# ---------------------------------------------------------------------------

def id_ws(texto: str) -> str:
    """Los IDs llevan guion (contrato): WS-04, WS-11..."""
    if not re.fullmatch(r"WS-\d+", texto):
        raise argparse.ArgumentTypeError(f"'{texto}' no es un ID válido (ejemplo: WS-04)")
    return texto


def ubicacion_valida(texto: str) -> str:
    """'#' separa los campos de la trama: si la ubicación lo llevara, CENTRAL leería
    campos de más. Por eso se prohíbe aquí, antes de enviarla."""
    if not texto.strip() or "#" in texto:
        raise argparse.ArgumentTypeError("la ubicación no puede estar vacía ni contener '#'")
    return texto.strip()


def ip_local(destino: tuple) -> str:
    """IP de este equipo hacia 'destino'. Un socket UDP con connect() no envía
    nada: solo pregunta al sistema qué IP usaría. Dentro de Docker da la del
    contenedor; por eso el script de PowerShell pasa la del PC con --ip."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(destino)
            return s.getsockname()[0]
    except OSError:
        return "desconocida"


def hora_local(iso) -> str:
    """'2026-12-09T09:23:56+00:00' (UTC, como lo da Registry) -> '09/12 10:23:56'
    en la hora de este PC. Si no se entiende, se devuelve tal cual."""
    try:
        return datetime.fromisoformat(iso).astimezone().strftime("%d/%m %H:%M:%S")
    except (TypeError, ValueError):
        return str(iso)


def contexto_tls(ruta_cert: str) -> ssl.SSLContext:
    """TLS que SOLO acepta el certificado de nuestra CENTRAL.

    cafile = el certificado público de CENTRAL (autofirmado): es la única
    "autoridad" en la que confiamos. Si alguien se pone en medio (MITM) con
    otro certificado, la conexión falla antes de enviar el token.
    check_hostname = False: la dirección de CENTRAL en Railway (el TCP proxy)
    puede cambiar; lo que comprobamos es el certificado, no el nombre.
    """
    ctx = ssl.create_default_context(cafile=ruta_cert)
    ctx.check_hostname = False
    return ctx


# ---------------------------------------------------------------------------
# Cliente de WM_Registry (API REST por HTTPS)
# ---------------------------------------------------------------------------

class ErrorRegistry(Exception):
    """WM_Registry no responde, o responde con un error (401, 404, 409...)."""


class ClienteRegistry:
    def __init__(self, url: str, api_key: str):
        self.url = url.rstrip("/")
        self.api_key = api_key

    def _pedir(self, metodo: str, ruta: str, **extra) -> dict:
        try:
            # requests comprueba el certificado HTTPS por defecto (verify=True).
            r = requests.request(metodo, self.url + ruta, timeout=TIMEOUT_REGISTRY,
                                 headers={"Authorization": f"Bearer {self.api_key}"},
                                 **extra)
        except requests.RequestException as e:
            raise ErrorRegistry(f"WM_Registry no responde ({e.__class__.__name__})") from None
        try:
            datos = r.json()
        except ValueError:
            datos = {}
        if r.status_code >= 400:
            raise ErrorRegistry(f"{r.status_code}: {datos.get('mensaje', r.reason)}")
        return datos

    def alta(self, ws_id: str, ubicacion: str) -> dict:
        return self._pedir("PUT", f"/ws/{ws_id}", json={"ubicacion": ubicacion})

    def renovar(self, ws_id: str) -> dict:
        return self._pedir("PUT", f"/ws/{ws_id}/token")

    def baja(self, ws_id: str) -> None:
        self._pedir("DELETE", f"/ws/{ws_id}")


# ---------------------------------------------------------------------------
# Monitor
# ---------------------------------------------------------------------------

class Monitor:
    def __init__(self, ws_id: str, ubicacion: str, dir_central: tuple,
                 registry: ClienteRegistry, ruta_cert: str, dir_datos: str = ".",
                 ip: str = None):
        self.ws_id = ws_id
        self.ubicacion = ubicacion
        self.dir_central = dir_central
        self.registry = registry
        self.ctx_tls = contexto_tls(ruta_cert)
        self.ip = ip or ip_local(dir_central)

        self.lock_central = threading.Lock()     # uso del socket de CENTRAL
        self.lock_conexion = threading.Lock()    # un solo intento de conexión a la vez
        self.sock_central = None                 # None = sin conexión con CENTRAL
        self.clave = None                        # clave AES de la WS (la da CENTRAL)
        # True cuando CENTRAL nos ha denegado (sin token, revocada, baja...): no
        # se reintenta solo, se espera a una opción del menú.
        self.esperando_menu = False
        self.error_cifrado = False               # para avisar solo en los cambios

        # Token de WM_Registry, guardado en disco para sobrevivir a un reinicio.
        self.ruta_credenciales = os.path.join(dir_datos, f"credenciales_{ws_id}.json")
        self.token = None
        self.expira = None
        self.cargar_credenciales()

        # Solo los modifica el hilo del Engine; los demás solo los leen
        # (leer un bool o un str es atómico en Python).
        self.fuga = False
        self.motivo_fuga = ""
        self.engine_conectado = False

    # --------------------------- credenciales ---------------------------

    def cargar_credenciales(self) -> None:
        try:
            with open(self.ruta_credenciales, encoding="utf-8") as f:
                datos = json.load(f)
            if datos.get("ws_id") == self.ws_id:
                self.token, self.expira = datos["token"], datos.get("expira")
                log(f"Token de WM_Registry cargado de {self.ruta_credenciales}")
        except FileNotFoundError:
            pass
        except (ValueError, KeyError, OSError) as e:
            log(f"[AVISO] No se puede leer {self.ruta_credenciales} ({e}): se ignora")

    def guardar_credenciales(self, datos: dict) -> None:
        self.token, self.expira = datos["token"], datos.get("expira")
        try:
            with open(self.ruta_credenciales, "w", encoding="utf-8") as f:
                json.dump({"ws_id": self.ws_id, "token": self.token,
                           "expira": self.expira}, f)
        except OSError as e:
            log(f"[AVISO] No se pudo guardar el token en disco ({e})")

    def borrar_credenciales(self) -> None:
        self.token = self.expira = None
        try:
            os.remove(self.ruta_credenciales)
        except FileNotFoundError:
            pass

    # --------------------------- WM_Registry ---------------------------

    def registrarse(self) -> bool:
        """Opción 1 del menú: alta en WM_Registry."""
        try:
            datos = self.registry.alta(self.ws_id, self.ubicacion)
        except ErrorRegistry as e:
            log(f"[ERROR] Alta en WM_Registry: {e}")
            if str(e).startswith("409"):
                log("        Ya está registrada: usa la opción 2 para pedir un token nuevo.")
            return False
        self.guardar_credenciales(datos)
        log(f"[OK] {self.ws_id} registrada en WM_Registry ({self.ubicacion}). "
            f"Token válido hasta {hora_local(self.expira)}")
        self.esperando_menu = False           # el hilo ALIVE se autentica ya
        return True

    def renovar_token(self) -> bool:
        """Opción 2 del menú, y automático si CENTRAL dice TOKEN_CADUCADO."""
        try:
            datos = self.registry.renovar(self.ws_id)
        except ErrorRegistry as e:
            log(f"[ERROR] Renovar el token: {e}")
            return False
        self.guardar_credenciales(datos)
        log(f"[OK] Token renovado. Válido hasta {hora_local(self.expira)}")
        self.esperando_menu = False
        return True

    def darse_de_baja(self) -> bool:
        """Opción 4 del menú: baja en WM_Registry y fin de la sesión con CENTRAL."""
        try:
            self.registry.baja(self.ws_id)
        except ErrorRegistry as e:
            log(f"[ERROR] Baja en WM_Registry: {e}")
            return False
        self.borrar_credenciales()
        self.esperando_menu = True            # ya no se autentica sola
        self.cerrar()
        self.clave = None
        log(f"[OK] {self.ws_id} dada de baja en WM_Registry. Sesión con CENTRAL cerrada.")
        return True

    # ---------------------------- CENTRAL ----------------------------

    def autenticar(self, modo: str = "AUTO") -> str:
        """Un intento de conexión TLS y AUTH con CENTRAL. Devuelve OK,
        DENEGADA o SIN_CONEXION.

        modo: AUTO (reconexión automática) o MANUAL (opción 3 del menú). Tras
        restaurar claves, CENTRAL solo acepta MANUAL.
        Sin token se intenta igual (con "-"): así se ve la denegación de CENTRAL.
        """
        with self.lock_conexion:
            if self.sock_central is not None:
                return OK
            renovado = False
            while True:
                crudo = sock = None
                try:
                    crudo = socket.create_connection(self.dir_central, timeout=TIMEOUT_CENTRAL)
                    # Aquí se hace el saludo TLS: si el certificado no es el de
                    # nuestra CENTRAL, falla y no se llega a enviar el token.
                    sock = self.ctx_tls.wrap_socket(crudo, server_hostname=self.dir_central[0])
                    sock.sendall(ENQ)
                    if leer_byte(sock) != ACK:
                        raise ConnectionError("CENTRAL no respondió ACK al ENQ")
                    campos = peticion(sock, f"AUTH#{self.ws_id}#{self.token or '-'}"
                                            f"#{modo}#{self.ip}")
                except ssl.SSLCertVerificationError:
                    # (es un tipo de OSError: tiene que ir antes)
                    crudo.close()
                    log("[ERROR] El certificado de CENTRAL no es el esperado: posible "
                        "suplantación (MITM). No se envía el token.")
                    return SIN_CONEXION
                except OSError as e:
                    for s in (sock, crudo):
                        if s is not None:
                            s.close()
                    ip, puerto = self.dir_central
                    log(f"[ERROR] Imposible conectar con WM_Central en {ip}:{puerto} ({e})")
                    return SIN_CONEXION

                if campos[:2] == ["OK", "AUTH"] and len(campos) > 2:
                    with self.lock_central:
                        self.sock_central = sock
                        self.clave = campos[2]
                        self.esperando_menu = False
                        self.error_cifrado = False
                        log(f"[OK] Autenticado en CENTRAL como {self.ws_id} "
                            f"({modo}). Clave de cifrado recibida.")
                        # Al autenticarse, CENTRAL da la WS por sana. Si se reconecta
                        # en mitad de una fuga, hay que recordárselo.
                        if self.fuga:
                            self._peticion_central(f"LEAK#{self.ws_id}#{self.motivo_fuga}")
                    return OK

                sock.close()
                motivo = campos[2] if len(campos) > 2 else "sin motivo"
                if motivo == "TOKEN_CADUCADO" and not renovado:
                    log("[AVISO] CENTRAL: token caducado. Pidiendo uno nuevo a WM_Registry...")
                    renovado = True
                    if self.renovar_token():
                        continue                    # se reintenta con el token nuevo
                if motivo == "YA_CONECTADA":
                    # Puede que CENTRAL aún no haya notado que la conexión
                    # anterior se cayó: se reintentará sola.
                    log("[AVISO] CENTRAL: esta WS ya figura conectada. Reintentando...")
                    return SIN_CONEXION
                self.esperando_menu = True
                log(f"[ERROR] CENTRAL deniega la autenticación: {motivo}")
                log(f"        {self._consejo(motivo)}")
                return DENEGADA

    @staticmethod
    def _consejo(motivo: str) -> str:
        if motivo == "CLAVE_REVOCADA":
            return "Claves revocadas por CENTRAL: autentícate con la opción 3 del menú."
        if motivo == "TOKEN_CADUCADO":
            return "Token caducado y WM_Registry no lo renueva: prueba la opción 2."
        return "Date de alta (opción 1) o renueva el token (opción 2)."

    def _peticion_central(self, texto: str) -> bool:
        """Envía 'texto' cifrado a CENTRAL y comprueba que responde OK.

        Hay que llamarla con lock_central cogido. El lock cubre la petición ENTERA
        (enviar + esperar respuesta): si no, un hilo podría leerse la respuesta del
        otro (tomar el OK#ALIVE como respuesta a su LEAK).
        """
        if self.sock_central is None:
            return False                      # sin CENTRAL: el hilo ALIVE reconectará
        try:
            enviar_trama(self.sock_central, "C#" + cifrar(self.clave, texto, self.ws_id))
            respuesta = recibir_trama(self.sock_central)
        except ErrorCifrado as e:             # nuestra clave no es válida
            self._aviso_cifrado(True, str(e))
            return False
        except OSError as e:
            log(f"[ERROR] Imposible conectar con WM_Central: conexión perdida ({e})")
            self._soltar_central()
            return False

        if respuesta.startswith("C#"):        # respuesta cifrada: la normal
            try:
                campos = descifrar(self.clave, respuesta[2:], self.ws_id).split("#")
            except ErrorCifrado:
                self._aviso_cifrado(True, "no entendemos las respuestas de CENTRAL")
                return False
        else:                                 # en claro: solo errores de CENTRAL
            campos = respuesta.split("#")

        if campos[0] == "OK":
            self._aviso_cifrado(False)
            return True
        if "CLAVE_REVOCADA" in campos:
            self._clave_revocada()
        elif "CIFRADO" in campos:
            self._aviso_cifrado(True, "CENTRAL no entiende nuestros mensajes")
        else:
            log(f"[AVISO] CENTRAL responde: {'#'.join(campos)}")
        return False

    def _aviso_cifrado(self, hay_error: bool, detalle: str = "") -> None:
        """Avisa solo en los cambios, no en cada ALIVE."""
        if hay_error and not self.error_cifrado:
            log(f"[ERROR] Mensajes con WM_Central no comprensibles ({detalle})")
        elif not hay_error and self.error_cifrado:
            log("[OK] Los mensajes con WM_Central vuelven a ser comprensibles")
        self.error_cifrado = hay_error

    def _clave_revocada(self) -> None:
        """CENTRAL ha restaurado (borrado) nuestras claves. Con lock_central cogido."""
        log(f"[AVISO] CENTRAL ha revocado las claves de {self.ws_id}: FUERA DE SERVICIO.")
        log("        Para volver, autentícate con la opción 3 del menú.")
        self.clave = None
        self.esperando_menu = True
        self._soltar_central()

    def _soltar_central(self) -> None:
        """Cierra el socket de CENTRAL. Con lock_central cogido."""
        if self.sock_central is not None:
            self.sock_central.close()
            self.sock_central = None

    def enviar_central(self, texto: str) -> bool:
        with self.lock_central:
            return self._peticion_central(texto)

    def hilo_alive(self) -> None:
        """Al arrancar y cada 2 s: ALIVE si hay conexión; si no, reconecta
        (salvo que CENTRAL nos haya denegado: entonces se espera al menú)."""
        while True:
            if self.sock_central is not None:
                self.enviar_central(f"ALIVE#{self.ws_id}")
            elif not self.esperando_menu:
                self.autenticar("AUTO")
            time.sleep(INTERVALO_ALIVE)

    # ------------------------------ Salud ------------------------------

    def marcar_fuga(self, motivo: str) -> None:
        """Avisa a CENTRAL solo en el cambio OK -> FUGA, no cada segundo.
        Si CENTRAL está caída, el aviso se pierde, pero 'fuga' queda en True y
        autenticar() lo reenvía al reconectar."""
        if self.fuga:
            return
        self.fuga = True
        self.motivo_fuga = motivo
        log(f"[FUGA] {motivo} -> aviso a CENTRAL (LEAK)")
        self.enviar_central(f"LEAK#{self.ws_id}#{motivo}")

    def marcar_ok(self) -> None:
        """Avisa a CENTRAL solo en el cambio FUGA -> OK."""
        if not self.fuga:
            return
        self.fuga = False
        log("[OK] El Engine vuelve a responder bien -> aviso a CENTRAL (RECOVERED)")
        self.enviar_central(f"RECOVERED#{self.ws_id}")

    # ------------------------------ Engine ------------------------------

    def servidor_engine(self, srv: socket.socket) -> None:
        """Atiende a su Engine (uno solo por WS). srv ya está abierto: se abre
        en main() para que, si el puerto está ocupado, el error se vea allí."""
        puerto = srv.getsockname()[1]
        srv.listen(1)
        log(f"Esperando al Engine en el puerto {puerto}...")
        while True:
            conn, addr = srv.accept()
            self.atender_engine(conn, addr)
            log(f"Esperando de nuevo al Engine en el puerto {puerto}...")

    def atender_engine(self, conn: socket.socket, addr) -> None:
        """Presentación con el Engine, entrega de la clave y latido HEALTH."""
        presentado = False
        try:
            # 3 s para cualquier recv(): un Engine mudo provoca socket.timeout = fuga.
            conn.settimeout(TIMEOUT_ENGINE)

            # El ENQ hay que leerlo a mano: recibir_trama() lo descartaría como basura.
            if leer_byte(conn) != ENQ:
                raise ConnectionError("no empezó con ENQ")
            conn.sendall(ACK)
            if recibir_trama(conn) != "HELLO":
                raise ConnectionError("no se presentó con HELLO")
            enviar_trama(conn, f"ID#{self.ws_id}")    # el Engine recibe su ID de nosotros
            presentado = True
            self.engine_conectado = True
            log(f"[OK] Engine conectado desde {addr[0]}:{addr[1]}")

            enviada = object()          # distinto de cualquier clave: se envía la primera vez
            while True:
                # Si la clave ha cambiado (nueva autenticación o revocación),
                # se la pasamos al Engine antes del siguiente HEALTH.
                clave = self.clave
                if clave != enviada:
                    enviar_trama(conn, f"CLAVE#{clave}" if clave else "SINCLAVE")
                    enviada = clave
                enviar_trama(conn, "HEALTH")
                if recibir_trama(conn) == "OK#HEALTH":
                    self.marcar_ok()
                else:                                  # KO#HEALTH o cualquier cosa rara
                    self.marcar_fuga("Engine KO")
                time.sleep(INTERVALO_HEALTH)

        except OSError as e:
            if presentado:
                log(f"[AVISO] Engine perdido ({e})")
                self.marcar_fuga("Engine sin respuesta")
            else:
                # Alguien conectó al puerto pero no habla nuestro protocolo: se ignora.
                log(f"[AVISO] Conexión de {addr[0]} descartada ({e})")
        finally:
            self.engine_conectado = False
            conn.close()

    # ------------------------------ Menú ------------------------------

    def estado(self) -> None:
        if self.sock_central is not None:
            central = "AUTENTICADA" + (" (mensajes NO comprensibles)" if self.error_cifrado else "")
        elif self.esperando_menu:
            central = "sin autenticar (esperando una opción del menú)"
        else:
            central = "sin conexión (reintentando)"
        print(f"  WS:          {self.ws_id} · {self.ubicacion} · IP {self.ip}")
        print(f"  Registry:    {self.registry.url}")
        print(f"  Token:       {'válido hasta ' + hora_local(self.expira) if self.token else 'no hay'}")
        print(f"  CENTRAL:     {central}")
        print(f"  Clave AES:   {'recibida' if self.clave else 'no hay'}")
        print(f"  Engine:      {'conectado' if self.engine_conectado else 'no conectado'}"
              f"{' · FUGA (' + self.motivo_fuga + ')' if self.fuga else ''}")

    def menu(self) -> None:
        opciones = {"1": self.registrarse, "2": self.renovar_token,
                    "3": self.autenticar_manual, "4": self.darse_de_baja,
                    "5": self.estado}
        while True:
            print(f"\n=== {self.ws_id} · 1 alta en Registry · 2 renovar token · "
                  "3 autenticarse en CENTRAL · 4 baja · 5 estado · q salir ===")
            eleccion = input().strip().lower()
            if eleccion == "q":
                return
            if eleccion in opciones:
                opciones[eleccion]()

    def autenticar_manual(self) -> None:
        """Opción 3 del menú."""
        if self.sock_central is not None:
            log("Ya está autenticada en CENTRAL.")
            return
        self.esperando_menu = False
        if self.autenticar("MANUAL") == SIN_CONEXION:
            log("Se seguirá reintentando sola.")

    # ------------------------------ Cierre ------------------------------

    def cerrar(self) -> None:
        """EOT = cierre ordenado: CENTRAL sabe que nos vamos a propósito."""
        with self.lock_central:
            if self.sock_central:
                try:
                    self.sock_central.sendall(EOT)
                except OSError:
                    pass
                self._soltar_central()


def main() -> None:
    parser = argparse.ArgumentParser(description="WM_WS_M: Monitor de una Watering Station")
    parser.add_argument("puerto_engine", type=int, help="puerto donde se conectará el Engine")
    parser.add_argument("central", type=ip_puerto, help="IP y puerto de WM_Central (ip:puerto)")
    parser.add_argument("ws_id", type=id_ws, help="ID de la estación, por ejemplo WS-04")
    parser.add_argument("--ubicacion", type=ubicacion_valida, default="Sin ubicación",
                        help='parque o zona, por ejemplo "River Park"')
    parser.add_argument("--registry", default=os.environ.get("WM_REGISTRY_URL", ""),
                        help="dirección de WM_Registry, por ejemplo https://algo.up.railway.app")
    parser.add_argument("--cert-central", default=os.environ.get("WM_CERT_CENTRAL",
                                                                 "certs/central.crt"),
                        help="certificado público de CENTRAL (por defecto certs/central.crt)")
    parser.add_argument("--datos", default=os.environ.get("WM_ESTADO_DIR", "."),
                        help="carpeta donde se guarda el token (en Docker, el volumen)")
    parser.add_argument("--ip", help="IP de este PC para la auditoría de CENTRAL "
                                     "(por defecto se calcula)")
    args = parser.parse_args()

    if not args.registry:
        sys.exit("[ERROR] Falta la dirección de WM_Registry (--registry).")
    if not args.registry.startswith("https://"):
        log("[AVISO] WM_Registry sin https://: el token viajaría sin cifrar. "
            "Solo para pruebas en local.")
    api_key = os.environ.get("WM_REGISTRY_API_KEY", "")
    if not api_key:
        log("[AVISO] Falta la variable WM_REGISTRY_API_KEY: WM_Registry rechazará el alta.")
    try:
        registry = ClienteRegistry(args.registry, api_key)
        monitor = Monitor(args.ws_id, args.ubicacion, args.central, registry,
                          args.cert_central, args.datos, args.ip)
    except (OSError, ssl.SSLError) as e:
        sys.exit(f"[ERROR] No se puede leer el certificado de CENTRAL "
                 f"'{args.cert_central}' ({e}).")

    log(f"=== WM_WS_M · {args.ws_id} · {args.ubicacion} ===")
    try:
        srv = crear_servidor(args.puerto_engine)
    except OSError as e:
        sys.exit(f"[ERROR] No se puede usar el puerto {args.puerto_engine} para el "
                 f"Engine ({e}). ¿Hay otro Monitor usándolo?")
    try:
        # daemon=True: los hilos mueren solos cuando termina el principal.
        threading.Thread(target=monitor.servidor_engine, args=(srv,), daemon=True).start()
        threading.Thread(target=monitor.hilo_alive, daemon=True).start()
        monitor.menu()
    except (KeyboardInterrupt, EOFError):
        pass
    finally:
        log("Cerrando el Monitor...")
        monitor.cerrar()


if __name__ == "__main__":
    main()
