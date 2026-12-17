"""
WM_Central: central de control de WaterManagement.

Uso (desde la raíz del repo):
    python -m WM_Central.WM_Central <puerto> <broker ip:puerto> [opciones]
    python -m WM_Central.WM_Central 9000 127.0.0.1:9092

Opciones:
    --bd RUTA          fichero SQLite (por defecto wm_central.db)
    --puerto-web N     puerto del panel web (por defecto $PORT o 8080)
    --sin-panel        no pinta el panel en consola: escribe los eventos línea
                       a línea. Para Docker y Railway, donde no hay pantalla.
    --cert RUTA        certificado TLS de CENTRAL (por defecto certs/central.crt)
    --key RUTA         su clave privada (o variables WM_CENTRAL_KEY / _KEY_PEM)
    --auditoria RUTA   fichero JSON Lines con la auditoría (además de la BD)

Variables de entorno (Release 2; secretos, nunca en el repositorio):
    WM_TOKEN_SECRET    secreto con el que WM_Registry firma los tokens (el mismo)
    WM_CLAVE_MAESTRA   clave (base64 de 32 bytes) que cifra en la BD las claves
                       de las WS. Generarla: python -m WM_Central.WM_Central --nueva-clave
    WM_PANEL_CLAVE     contraseña del panel web
    WM_INTERNO_CLAVE   clave de la API interna (la usan API_Central y WM_Registry)

Al arrancar:
  1. Inicializa la BD (todas las WS salen DESCONECTADA).
  2. Carga la Red (máquina de estados) con las estaciones de la BD.
  3. Arranca la parte Kafka (peticiones, telemetría, avisos, estado de red).
  4. Arranca el servidor de sockets para los Monitores.
  5. Arranca el panel web: estado en tiempo real y órdenes (punto 11).
  6. Pinta el panel de consola cada segundo (si no se usa --sin-panel).

Panel (enunciado, "CENTRAL"): ID, ubicación, agua suministrada y estado con
su color de fondo: verde (disponible), verde parpadeando (regando, con caudal,
volumen y operario), rojo (fuga), naranja "Fuera de Servicio" y gris
(desconectada).
"""

from __future__ import annotations      # "X | None" en Python 3.9

import argparse
import os
import signal
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone

from WM_Central import auditoria as au
from WM_Central.auditoria import Auditoria
from WM_Central.claves import AlmacenClaves
from WM_Central.db import BD
from WM_Central.estados import ORDEN_ESTADOS, REGANDO, Red, texto_no_comprensible
from WM_Central.kafka_central import KafkaCentral
from WM_Central.panel_web import PanelWeb
from WM_Central.socket_server import ServidorSockets, contexto_tls

SEG_WM_W = 15        # sin noticias de WM_W en 15 s (envía cada 4 s): caído

# Texto que se enseña para cada estado (en BD y en Kafka va el código).
ETIQUETAS = {
    "DISPONIBLE": "Disponible",
    "RESERVADA": "Reservada",
    "REGANDO": "Regando",
    "FUGA": "Fuga",
    "FUERA_SERVICIO": "Fuera de Servicio",
    "DESCONECTADA": "Desconectada",
}


class Central:
    """Lo que comparten todos los hilos de CENTRAL: BD, red, claves, auditoría
    y log de eventos."""

    def __init__(self, bd: BD, red: Red, claves: AlmacenClaves | None = None,
                 auditoria: Auditoria | None = None, secreto_token: str | None = None):
        self.bd = bd
        self.red = red
        # Parte de Kafka. Mientras sea None, las acciones que piden mensajes
        # Kafka solo se anotan en el log (lo usan los tests de sockets).
        self.kafka = None
        # Servidor de sockets: lo usa restaurar/baja para echar a un Monitor.
        self.sockets = None
        self.eventos = deque(maxlen=12)       # últimos eventos para el panel
        self.errores = deque(maxlen=10)       # últimos errores (panel y Front)
        self.lock_eventos = threading.Lock()
        # True con --sin-panel: cada evento se escribe también por pantalla,
        # para verlo en "docker logs" o en los logs de Railway.
        self.eco = False
        # ---- Release 2 ----
        # Claves AES de las WS (sin clave maestra: solo en memoria).
        self.claves = claves or AlmacenClaves(bd, None, log=lambda t: None)
        self.auditoria = auditoria or Auditoria(bd)
        # Secreto para comprobar los tokens que firma WM_Registry (el mismo
        # WM_TOKEN_SECRET en los dos). Sin él, ningún AUTH puede salir bien.
        self.secreto_token = secreto_token
        # WM_W y OpenWeather (D5/D7): cuándo habló WM_W por última vez y si
        # OpenWeather le está respondiendo.
        self.wm_w_visto = None                # time.monotonic()
        self.openweather = {"ok": None, "detalle": "Sin datos todavía", "hora": None}
        # Estado que se auditó por última vez de cada WS: para registrar
        # CAMBIO_ESTADO solo cuando cambia de verdad.
        for est in red.todas():
            est.estado_auditado = est.estado_visible()

    def log(self, texto: str) -> None:
        linea = f"[{datetime.now():%H:%M:%S}] {texto}"
        with self.lock_eventos:
            self.eventos.append(linea)
            if self.eco:
                print(linea, flush=True)

    def error(self, texto: str) -> None:
        """Como log(), pero además queda en la lista de errores, que el panel
        y el Front enseñan aparte para que no se pierdan entre los eventos."""
        self.log(f"ERROR: {texto}")
        with self.lock_eventos:
            self.errores.append(f"[{datetime.now():%H:%M:%S}] {texto}")

    def auditar(self, quien, accion, ip=None, **parametros) -> None:
        self.auditoria.registrar(quien, accion, ip, **parametros)

    def foto(self) -> dict:
        """Copia del estado de toda la red, para pintarla (consola y web).

        Se toma estación a estación con su lock, y luego se pinta sin tener
        ningún lock: pintar es lento y no debe frenar a los demás hilos.
        """
        estaciones = []
        for est in self.red.todas():
            with est.lock:
                estado = est.estado_visible()
                regando = estado == "REGANDO"
                estaciones.append({
                    "ws_id": est.ws_id,
                    "ubicacion": est.ubicacion,
                    "estado": estado,
                    "etiqueta": ETIQUETAS[estado],
                    # Caudal, volumen y operario solo tienen sentido regando.
                    "caudal": round(est.caudal, 1) if regando else None,
                    "volumen": round(est.volumen, 2) if regando else None,
                    "operario": (est.fo_actual or est.origen) if regando else None,
                    # Agua suministrada por la WS desde siempre: la de los
                    # riegos terminados (BD) más la del riego en curso.
                    "agua_total": round(est.agua_total + (est.volumen if regando else 0), 2),
                    # ---- Release 2 ----
                    "detalle": est.detalle(),
                    "error": texto_error(est),
                    "registrada": est.registrada,
                    "autenticada": est.conectada and self.claves.get(est.ws_id) is not None,
                    "token": estado_token(est),
                    "ip": est.ip,
                    "clima": dict(est.clima) if est.clima else None,
                    "fo_id": est.fo_actual if regando else None,
                    "req_id": est.req_actual if regando else None,
                })
        resumen = {}
        for e in estaciones:
            resumen[e["estado"]] = resumen.get(e["estado"], 0) + 1
        with self.lock_eventos:
            eventos = list(self.eventos)
            errores = list(self.errores)
        return {"hora": f"{datetime.now():%H:%M:%S}", "estaciones": estaciones,
                "resumen": {e: resumen.get(e, 0) for e in ORDEN_ESTADOS},
                "eventos": eventos, "errores": errores,
                "wm_w": self.wm_w_vivo(), "openweather": dict(self.openweather)}

    def estado_api(self) -> dict:
        """Todo el estado en el formato del contrato de API_Central (GET /estado).

        Nunca incluye el token ni la clave de una WS: solo su estado
        (VALIDO, CADUCADO, REVOCADO). Lo pide el contrato y es lo lógico: el
        Front es una web pública.
        """
        f = self.foto()
        ws = [{k: e[k] for k in ("ws_id", "ubicacion", "estado", "etiqueta", "detalle",
                                 "registrada", "autenticada", "token", "error",
                                 "caudal", "volumen", "operario", "agua_total", "clima")}
              for e in f["estaciones"]]
        riegos = [{"req_id": e["req_id"], "ws_id": e["ws_id"], "operario": e["operario"],
                   "caudal": e["caudal"], "volumen": e["volumen"]}
                  for e in f["estaciones"] if e["estado"] == REGANDO]
        return {"hora": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "central": True, "wm_w": f["wm_w"],
                "openweather": f["openweather"]["ok"],
                "openweather_detalle": f["openweather"]["detalle"],
                "ws": ws, "operarios": self.operarios_api(f), "riegos": riegos,
                "resumen": f["resumen"], "eventos": f["eventos"], "errores": f["errores"]}

    def operarios_api(self, foto: dict | None = None) -> list:
        """Operarios dados de alta y, si están regando, en qué WS."""
        foto = foto or self.foto()
        regando = {e["fo_id"]: e["ws_id"] for e in foto["estaciones"] if e.get("fo_id")}
        return [{"fo_id": o["fo_id"], "nombre": o["nombre"],
                 "regando_en": regando.get(o["fo_id"])} for o in self.bd.listar_operarios()]

    def wm_w_vivo(self) -> bool:
        return (self.wm_w_visto is not None
                and time.monotonic() - self.wm_w_visto < SEG_WM_W)

    def aplicar(self, est, evento, *args, motivo: str = "", **extra) -> list:
        """Ejecuta un evento de la máquina de estados y todo lo que conlleva.

        Ejemplo: central.aplicar(est, est.fuga_detectada, motivo="FUGA")

        Con el lock de la estación cogido: copia los datos del riego actual
        (el evento puede borrarlos y luego hacen falta para el RESUMEN) y
        lanza el evento. Después, ya sin el lock, tras_evento().
        """
        with est.lock:
            datos = est.datos_riego()
            acciones = evento(*args)
        self.tras_evento(est, acciones, datos, motivo, **extra)
        return acciones

    def tras_evento(self, est, acciones, datos=None, motivo="", **extra) -> None:
        """Guarda las banderas en BD y ejecuta las acciones del evento.

        IMPORTANTE: se llama SIN tener cogido el lock de ninguna estación.
        Publicar el estado de la red recorre todas las estaciones cogiendo su
        lock; si un hilo tuviera el de WS-04 y quisiera el de WS-05 mientras
        otro tiene el de WS-05 y quiere el de WS-04, se bloquearían los dos
        para siempre (interbloqueo).
        """
        # Leemos las banderas y las guardamos con el lock cogido: así se
        # guarda siempre el estado más reciente, aunque otro hilo cambie la
        # estación justo a la vez.
        with est.lock:
            self.bd.actualizar_flags(est.ws_id, **est.flags())
            nuevo = est.estado_visible()
            anterior = getattr(est, "estado_auditado", None)
            est.estado_auditado = nuevo
        if nuevo != anterior:
            self.auditar(est.ws_id, au.CAMBIO_ESTADO, est.ip, de=anterior, a=nuevo,
                         detalle=est.detalle(), motivo=motivo or None)
        if self.kafka is None:
            if acciones:
                self.log(f"{est.ws_id}: acciones pendientes de Kafka {acciones}")
            return
        try:
            self.kafka.ejecutar(est, acciones, datos, motivo, **extra)
            self.kafka.publicar_estado()
        except Exception as ex:      # un fallo de Kafka no debe tirar el hilo
            self.log(f"ERROR Kafka: {ex}")


    # ======================================================= Release 2
    # ------------------------------------- mensajes no comprensibles (D2)
    def marcar_error_cifrado(self, est, hay_error: bool, canal: str) -> None:
        """Marca o quita el error "mensajes no comprensibles" de una WS.

        Lo llaman el socket (trama C# que no se descifra) y Kafka (sobre que
        no se abre). Solo avisa en los cambios: si no, con un ALIVE cada 2 s
        y un LATIDO cada 5 s el log se llenaría. El primer mensaje correcto
        quita el error (contrato).
        """
        with est.lock:
            cambia = est.error_cifrado != hay_error
            est.error_cifrado = hay_error
        if not cambia:
            return
        if hay_error:
            self.error(f"{texto_no_comprensible(est.ws_id)} ({canal})")
            self.auditar(est.ws_id, au.CIFRADO_ERROR, est.ip, canal=canal)
        else:
            self.log(f"{est.ws_id}: los mensajes vuelven a ser comprensibles ({canal})")
            self.auditar(est.ws_id, au.CIFRADO_OK, est.ip, canal=canal)
        self.tras_evento(est, [])     # que el panel, la BD y los FO lo vean ya

    # ---------------------------------------- restaurar claves (D3)
    def restaurar_claves(self, ws_id: str, quien: str = "CENTRAL", ip=None) -> bool:
        """Botón "Restaurar claves" del panel. Borra la clave de la WS, que
        queda FUERA DE SERVICIO hasta que su Monitor se autentique a mano.

        Orden importante: primero el evento (si regaba, se manda el STOP
        cifrado con la clave que aún existe) y DESPUÉS se borra la clave.
        El Monitor se entera en su siguiente ALIVE (KO#CLAVE_REVOCADA) y le
        pasa SINCLAVE al Engine.
        """
        est = self.red.get(ws_id)
        if est is None:
            return False
        self.log(f"{ws_id}: CLAVES RESTAURADAS desde el panel. Fuera de servicio "
                 f"hasta autenticación manual")
        self.aplicar(est, est.revocar, motivo="CLAVES_RESTAURADAS")
        self.claves.borrar(ws_id)
        self.auditar(quien, au.CLAVES_RESTAURADAS, ip, ws_id=ws_id)
        return True

    # ------------------------------------------- alta y baja (WM_Registry)
    def alta_registry(self, ws_id: str, ubicacion: str, ip=None) -> None:
        """WM_Registry avisa de que ha dado de alta una WS."""
        nueva = self.bd.alta_registry(ws_id, ubicacion)
        est = self.red.agregar(ws_id, ubicacion)
        self.aplicar(est, est.alta, ubicacion)
        self.log(f"{ws_id}: ALTA en WM_Registry ({ubicacion})"
                 + ("" if nueva else " (ya existía en CENTRAL)"))
        self.auditar("WM_Registry", au.ALTA_WS, ip, ws_id=ws_id, ubicacion=ubicacion)

    def baja_registry(self, ws_id: str, ip=None) -> bool:
        """WM_Registry avisa de una baja: se corta lo que hubiera, se borra la
        clave, se expulsa a su Monitor y, desde ahora, cualquier token de esa
        WS emitido antes de este momento se rechaza (NO_REGISTRADA)."""
        est = self.red.get(ws_id)
        if est is None or not self.bd.baja_registry(ws_id, time.time()):
            return False
        self.aplicar(est, est.baja, motivo="BAJA")
        self.claves.borrar(ws_id)
        if self.sockets is not None:
            self.sockets.expulsar(ws_id)
        self.log(f"{ws_id}: BAJA en WM_Registry")
        self.auditar("WM_Registry", au.BAJA_WS, ip, ws_id=ws_id)
        return True

    # ------------------------------------------------- clima (D5, WM_W)
    def recibir_clima(self, ws_id: str, datos: dict, ip=None) -> bool:
        """PUT /clima/WS-04 de WM_W (cada 4 s). Guarda el dato y, si trae
        alerta, la aplica. Devuelve False si la WS no existe."""
        est = self.red.get(ws_id)
        if est is None:
            return False
        self.wm_w_visto = time.monotonic()
        alerta = bool(datos.get("alerta"))
        with est.lock:
            est.clima = {"ciudad": datos.get("ciudad"), "temp": datos.get("temp"),
                         "lluvia": bool(datos.get("lluvia")), "alerta": alerta,
                         "descripcion": datos.get("descripcion"),
                         "hora": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        if alerta:
            acciones = self.aplicar(est, est.iniciar_alerta_clima, motivo="ALERTA_CLIMA")
            if acciones:
                self.log(f"{ws_id}: ALERTA CLIMÁTICA en {datos.get('ciudad')} "
                         f"({datos.get('temp')} ºC, {datos.get('descripcion')}). "
                         f"Fuera de servicio" + (" al acabar el riego" if est.regando else ""))
                self.auditar("WM_W", au.ALERTA_CLIMA, ip, ws_id=ws_id, **est.clima)
        else:
            # El contrato cancela con DELETE, pero si llega un PUT sin
            # alerta también vale: el clima ya es bueno.
            self.cancelar_alerta_clima(ws_id, ip)
        return True

    def cancelar_alerta_clima(self, ws_id: str, ip=None) -> bool:
        """DELETE /clima/WS-04/alerta de WM_W: el clima vuelve a ser bueno."""
        est = self.red.get(ws_id)
        if est is None:
            return False
        self.wm_w_visto = time.monotonic()
        if self.aplicar(est, est.cancelar_alerta_clima, motivo="FIN_ALERTA_CLIMA"):
            self.log(f"{ws_id}: fin de la alerta climática, la estación se restaura")
            self.auditar("WM_W", au.FIN_ALERTA_CLIMA, ip, ws_id=ws_id)
        return True

    def quitar_clima(self, ws_id: str, ip=None) -> bool:
        """DELETE /clima/WS-04 de WM_W: la han quitado de sus ciudades y ya no
        vigila su clima. Se olvida el último dato (si no, el Front y el panel
        seguirían enseñando un clima viejo como si fuera de ahora) y, si tenía
        alerta, se quita: sin datos no tiene sentido dejarla parada."""
        est = self.red.get(ws_id)
        if est is None:
            return False
        self.cancelar_alerta_clima(ws_id, ip)
        with est.lock:
            habia = est.clima is not None
            est.clima = None
        if habia:
            self.log(f"{ws_id}: WM_W deja de vigilar su clima")
        return True

    def estado_openweather(self, ok: bool, detalle: str, ip=None) -> None:
        """PUT /clima/openweather de WM_W: OpenWeather responde o no. Se avisa
        solo en los cambios, no cada 4 s."""
        self.wm_w_visto = time.monotonic()
        antes = self.openweather["ok"]
        self.openweather = {"ok": bool(ok), "detalle": detalle or "",
                            "hora": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        if not ok and antes is not False:
            self.error(f"WM_W: OpenWeather no disponible ({detalle}). Las alertas "
                       f"se quedan como estaban")
            self.auditar("WM_W", au.OPENWEATHER_ERROR, ip, detalle=detalle)
        elif ok and antes is False:
            self.log("WM_W: OpenWeather vuelve a responder")


def estado_token(est) -> str | None:
    """VALIDO, CADUCADO o REVOCADO (para el Front). None si nunca se autenticó.
    Nunca se publica el token en sí."""
    if est.revocada:
        return "REVOCADO"
    if est.token_exp is None:
        return None
    return "VALIDO" if time.time() < est.token_exp else "CADUCADO"


def texto_error(est) -> str | None:
    """El error que hay que enseñar de la WS, o None."""
    return texto_no_comprensible(est.ws_id) if est.error_cifrado else None


# ------------------------------------------------------- panel de consola
# Colores con códigos ANSI: "\033[<texto>;<fondo>m" cambia el color hasta el
# siguiente "\033[0m". 41 = fondo rojo, 42 = verde, 102 = verde claro,
# 100 = gris, 48;5;208 = naranja (paleta de 256 colores); 30 = texto negro,
# 97 = texto blanco. Funcionan en Git Bash, en Linux y en la consola de
# Windows 10/11 (allí hay que activarlos, ver activar_colores()).
FONDO = {
    "DISPONIBLE": "\033[30;42m",
    "RESERVADA": "\033[30;42m",
    "FUGA": "\033[97;41m",
    "FUERA_SERVICIO": "\033[30;48;5;208m",
    "DESCONECTADA": "\033[97;100m",
}
# "Verde parpadeando": cada segundo se alterna entre verde claro y verde.
REGANDO_A, REGANDO_B = "\033[30;102m", "\033[97;42m"
RESET = "\033[0m"
ANCHO = 95                       # ancho de cada fila del panel de consola
BORRAR_LINEA = "\033[K"          # borra desde el cursor hasta el final de la línea


def activar_colores() -> None:
    """En la consola de Windows (cmd, PowerShell), los códigos ANSI vienen
    desactivados. Ejecutar cualquier comando con os.system() los activa: es un
    truco conocido y no hace nada en Linux ni en Git Bash."""
    if os.name == "nt":
        os.system("")


def texto_panel(foto: dict, cabecera: str, parpadeo: bool) -> str:
    """Construye el panel entero como un único texto."""
    lineas = [f"=== WM_Central · {cabecera} · {foto['hora']} ===", "",
              f"{'ID':<8}{'UBICACIÓN':<22}{'ESTADO':<20}{'CAUDAL':>11}"
              f"{'VOLUMEN':>11}{'AGUA TOTAL':>13}  OPERARIO",
              "-" * ANCHO]
    for e in foto["estaciones"]:
        total = f"{e['agua_total']:>11.2f} L"
        if e["estado"] == "REGANDO":
            color = REGANDO_A if parpadeo else REGANDO_B
            datos = (f"{e['caudal']:>7.1f} L/m{e['volumen']:>9.2f} L{total}"
                     f"  {e['operario']}")
        else:
            color = FONDO[e["estado"]]
            datos = f"{'-':>11}{'-':>11}{total}  -"
        fila = f"{e['ws_id']:<8}{e['ubicacion'][:21]:<22}{e['etiqueta']:<20}{datos}"
        lineas.append(f"{color}{fila:<{ANCHO}}{RESET}")
        # Release 2: debajo de la fila, el clima de su zona y el porqué de su
        # estado (alerta climática, claves restauradas, error de cifrado...).
        extra = []
        if e["clima"]:
            c = e["clima"]
            extra.append(f"Clima {c['ciudad']}: {c['temp']} ºC, {c['descripcion']}"
                         + (" ALERTA" if c["alerta"] else ""))
        if e["detalle"]:
            extra.append(e["detalle"])
        if extra:
            lineas.append(f"        └ {' · '.join(extra)}"[:ANCHO + 20])
    if not foto["estaciones"]:
        lineas.append("(no hay estaciones: dad de alta una WS en WM_Registry)")
    ow = foto["openweather"]
    lineas += ["", " · ".join(f"{ETIQUETAS[k]}: {v}"
                              for k, v in foto["resumen"].items()),
               f"WM_W: {'conectado' if foto['wm_w'] else 'SIN NOTICIAS'} · OpenWeather: "
               + {True: "OK", False: f"NO DISPONIBLE ({ow['detalle']})",
                  None: "sin datos"}[ow["ok"]]]
    if foto["errores"]:
        lineas += ["", "Errores:"] + ["  " + er for er in foto["errores"][-5:]]
    lineas += ["", "Últimos eventos:"]
    lineas += ["  " + ev for ev in foto["eventos"]]
    return "\n".join(lineas)


def pintar_panel(central: Central, cabecera: str, parpadeo: bool) -> None:
    """Redibuja el panel encima del anterior.

    "\\033[H" lleva el cursor arriba del todo y "\\033[J" borra lo que quede
    debajo. Es mejor que borrar la pantalla entera (cls/clear) cada segundo,
    que hace que parpadee todo el panel y no solo las filas que riegan.
    """
    texto = texto_panel(central.foto(), cabecera, parpadeo)
    salida = "\033[H" + texto.replace("\n", BORRAR_LINEA + "\n") + BORRAR_LINEA + "\033[J"
    sys.stdout.write(salida)
    sys.stdout.flush()


def main():
    p = argparse.ArgumentParser(description="CENTRAL de WaterManagement")
    p.add_argument("puerto", type=int,
                   help="puerto del servidor de sockets para los WM_WS_M")
    p.add_argument("broker", help="ip:puerto del bróker Kafka")
    p.add_argument("--bd", default="wm_central.db", help="fichero SQLite")
    # Railway dice en la variable PORT en qué puerto espera la web.
    p.add_argument("--puerto-web", type=int,
                   default=int(os.environ.get("PORT", 8080)),
                   help="puerto del panel web (por defecto $PORT o 8080)")
    p.add_argument("--sin-panel", action="store_true",
                   help="sin panel de consola: eventos línea a línea (Docker)")
    p.add_argument("--cert", help="certificado TLS de CENTRAL (por defecto certs/central.crt)")
    p.add_argument("--key", help="clave privada del certificado")
    p.add_argument("--auditoria", default=os.environ.get("WM_AUDITORIA"),
                   help="fichero JSON Lines de auditoría (además de la BD)")
    # Ayuda para el despliegue: imprime una clave maestra nueva y sale.
    if "--nueva-clave" in sys.argv:
        from common.cifrado import generar_clave
        print(generar_clave())
        return
    args = p.parse_args()

    # docker stop y Railway (al redesplegar) paran el programa con la señal
    # SIGTERM. La convertimos en KeyboardInterrupt para cerrar igual que con
    # Ctrl+C: así se ejecuta el "finally" y Kafka se cierra bien.
    def al_recibir_sigterm(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, al_recibir_sigterm)

    # El certificado lo primero: sin él no hay TLS, y sin TLS los Monitores
    # no se conectan. Mejor parar con un mensaje claro que arrancar a medias.
    try:
        ctx_tls = contexto_tls(args.cert, args.key)
    except (ValueError, OSError) as ex:
        sys.exit(f"[ERROR] No se puede cargar el certificado de CENTRAL: {ex}\n"
                 f"        Ver certs/README.md")

    bd = BD(args.bd)
    bd.inicializar()
    red = Red(bd.listar_estaciones())
    # Los avisos del almacén de claves se guardan hasta que exista Central.
    avisos = []
    claves = AlmacenClaves(bd, os.environ.get("WM_CLAVE_MAESTRA"), log=avisos.append)
    secreto = os.environ.get("WM_TOKEN_SECRET")
    central = Central(bd, red, claves, Auditoria(bd, args.auditoria), secreto)
    central.eco = args.sin_panel
    central.log(f"CENTRAL arrancada: {len(red.todas())} estaciones en BD "
                f"(todas DESCONECTADA hasta que conecte su Monitor)")
    for aviso in avisos:
        central.log(aviso)
    if not secreto:
        central.error("Falta WM_TOKEN_SECRET: ninguna WS podrá autenticarse")

    # Kafka antes que los sockets: así, cuando se autentique la primera WS,
    # ya se puede publicar su cambio de estado.
    central.kafka = KafkaCentral(central, args.broker)
    central.kafka.arrancar()
    ServidorSockets(central, args.puerto, ctx_tls).arrancar()
    # Clave del panel web: si existe la variable WM_PANEL_CLAVE, el navegador
    # la pide antes de enseñar el panel (en Railway, el panel es público).
    # WM_INTERNO_CLAVE protege la API interna (API_Central y WM_Registry).
    PanelWeb(central, args.puerto_web, os.environ.get("WM_PANEL_CLAVE"),
             os.environ.get("WM_INTERNO_CLAVE")).arrancar()

    try:
        if args.sin_panel:
            while True:
                time.sleep(3600)       # los hilos trabajan; aquí solo esperamos
        activar_colores()
        sys.stdout.write("\033[2J")    # pantalla limpia una vez al empezar
        cabecera = (f"sockets :{args.puerto} · Kafka {args.broker} · "
                    f"web http://127.0.0.1:{args.puerto_web}")
        parpadeo = False
        while True:
            pintar_panel(central, cabecera, parpadeo)
            parpadeo = not parpadeo
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        central.kafka.detener()
        # RESET: por si se cortó a mitad de una fila de color.
        print(("" if args.sin_panel else RESET) + "\nCENTRAL detenida.", flush=True)


if __name__ == "__main__":
    main()
