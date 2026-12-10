"""
WM_WS_E · Engine de una Watering Station (WS). Release 2.

Uso (siempre desde la raíz del repositorio):
    python -m WM_WS.WS_E.WM_WS_E <ip_broker:puerto> <ip_monitor:puerto> [--estado CARPETA]
    python -m WM_WS.WS_E.WM_WS_E 127.0.0.1:9092 127.0.0.1:9100

Orden de arranque: primero el Monitor (WM_WS_M) y después el Engine.

Qué hace:
  Sockets con el Monitor (R3):
    1. Se conecta:  ENQ -> ACK,  HELLO -> ID#WS-04. El Engine recibe su ID del Monitor.
    2. Contesta a cada HEALTH con OK#HEALTH o KO#HEALTH.
    3. Recibe del Monitor la clave de cifrado de la WS (CLAVE#<clave>), que el
       Monitor obtiene al autenticarse en CENTRAL, o SINCLAVE si CENTRAL la revoca.
  Kafka (todo cifrado con la clave de la WS, AES-256-GCM, common/cifrado.py):
    4. Escucha las órdenes de CENTRAL en wm.ws.commands (solo las de su ID):
       START, STOP, BLOCK, ACTIVATE, PARADA_CLIMA, FIN_CLIMA y LATIDO.
    5. Con START abre la válvula: publica STARTED, una TELEMETRIA por segundo y,
       al acabar, FINISHED. Si no puede regar, publica START_REJECTED.
    6. LATIDO cada 5 s en los dos sentidos. El de CENTRAL dice que está viva y
       trae su hora. Si no se puede descifrar: "Mensajes con WM_Central no
       comprensibles" (las claves no coinciden).
    7. Sin clave no se puede regar. Si la clave se revoca regando, se corta el
       riego y su FINISHED sale cuando llegue la clave nueva (queda en disco).
    8. PARADA_CLIMA: el riego en curso termina con normalidad y después la WS
       queda fuera de servicio hasta FIN_CLIMA.
  Resiliencia (guía de corrección):
    5. Sin Monitor la estación queda AVERIADA: corta el riego en curso y no
       acepta riegos (ni de CENTRAL ni manuales) hasta que el Monitor vuelva.
    6. Mientras riega, guarda el riego en disco cada segundo (riego_WS-04.json
       en --estado). Si el Engine se cae, al volver a arrancar envía el estado
       final de ese riego a CENTRAL: lo regado no se pierde.
    Si CENTRAL deja de mandar LATIDO 15 s, avisa "Imposible conectar con WM_Central".
    Si CENTRAL deniega un riego pedido desde la propia WS, lo muestra.
  Menú de teclado:
    k = simular/reparar avería (si está regando, cierra la válvula: FINISHED con FUGA)
    c = alterar/restaurar la clave de cifrado (para probar "mensajes no comprensibles")
    p = parar el riego (FINISHED con MANUAL)
    r = pedir un riego desde la propia estación (SOLICITUD_RIEGO con origen "WS")
    q = salir

Hilos:
  - Principal: menú de teclado con input().
  - hilo_salud: socket con el Monitor.
  - hilo_ordenes: consumidor Kafka de wm.ws.commands.
  - hilo_riego: uno por riego, solo mientras dura.
  - hilo_latido: LATIDO a CENTRAL cada 5 s.
El estado compartido (estado_ok, bloqueada, clave, riego actual) lo tocan varios hilos:
todo acceso va dentro de self.lock.
Un Producer de Kafka se puede compartir entre hilos; un Consumer no (por eso solo
lo usa hilo_ordenes, que es quien lo crea).
"""
import argparse
import json
import os
import random
import socket
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import OFFSET_END

from common import kafka_utils as ku
from common import mensajes as m
from common.cifrado import ErrorCifrado, abrir_sobre, cerrar_sobre, generar_clave
from common.protocol import ACK, ENQ, enviar_trama, leer_byte, peticion, recibir_trama
from common.utilidades import VigiaCentral, ip_puerto, log   # mismas utilidades que el Monitor

TIMEOUT_MONITOR = 5          # s sin recibir HEALTH (llega cada 1 s) = Monitor perdido
ESPERA_RECONEXION = 3        # s entre intentos de conexión con el Monitor
CAUDAL_MIN, CAUDAL_MAX = 9.0, 12.0   # L/min que "mide" el caudalímetro simulado
INTERVALO_LATIDO = 5         # s entre LATIDO a CENTRAL (contrato)


def saltar_al_final(consumer, particiones) -> None:
    """Kafka llama a esta función cuando asigna particiones al consumidor.
    Se pide leer desde el final (OFFSET_END): solo las órdenes que lleguen a partir
    de ahora, ignorando las antiguas aunque el grupo tuviera una posición guardada."""
    for p in particiones:
        p.offset = OFFSET_END
    consumer.assign(particiones)


class RelojCentral:
    """Da la hora de CENTRAL aunque el reloj de este PC esté mal.

    Es la misma clase que tiene WM_FO (está repetida a propósito: el FO y el
    Engine van en imágenes de Docker distintas y solo comparten common/, que
    también usa CENTRAL; así este arreglo no toca nada de CENTRAL).

    CENTRAL descarta las peticiones cuyo "ts" tiene más de 30 s según SU
    reloj. Si el de este PC va atrasado, las peticiones del menú 'r' llegarían
    "viejas". CENTRAL manda su hora cada 5 s en el LATIDO (cifrado); con ella
    se calcula el desfase (hora de CENTRAL - hora de este PC) y las peticiones
    se sellan con la hora de CENTRAL.

    Cada cálculo se queda algo corto por lo que tarda el mensaje en llegar
    (nunca largo), así que se guarda el MAYOR. Sin ningún estado recibido, el
    desfase es 0 y se usa la hora del PC, como antes.
    """

    def __init__(self):
        self.lock = threading.Lock()      # lo escribe hilo_ordenes y lo lee el menú
        self.desfase = None               # timedelta; None = aún no se sabe

    def ajustar(self, ts_central) -> None:
        """ts_central: el "ts" de un mensaje que CENTRAL acaba de publicar."""
        try:
            hora = datetime.fromisoformat(ts_central)
        except (TypeError, ValueError):
            return                        # mensaje sin "ts" o mal escrito
        if hora.tzinfo is None:
            hora = hora.replace(tzinfo=timezone.utc)
        desfase = hora - datetime.now(timezone.utc)
        with self.lock:
            if self.desfase is None or desfase > self.desfase:
                self.desfase = desfase

    def ahora(self) -> str:
        """Hora de CENTRAL en ISO 8601 (mismo formato que mensajes.ahora())."""
        with self.lock:
            desfase = self.desfase or timedelta(0)
        return (datetime.now(timezone.utc) + desfase).isoformat(timespec="seconds")


class Riego:
    """Datos del riego en curso. Solo puede haber uno a la vez."""

    def __init__(self, req_id: str, duracion_s: int, fo_id=None, origen=None):
        self.req_id = req_id
        self.duracion_s = duracion_s
        # Vienen en el START y se repiten en TELEMETRIA y FINISHED: así una
        # CENTRAL recién reiniciada sabe de quién es el riego (ver mensajes.py).
        self.fo_id = fo_id
        self.origen = origen
        # Se activa para cortar el riego antes de tiempo. Es un Event y no un bool
        # porque el hilo de riego puede ESPERARLO: parar.wait(1) duerme 1 s, pero
        # se despierta en el acto si alguien lo activa. Así la válvula se cierra
        # al momento y no al acabar el segundo.
        self.parar = threading.Event()
        self.motivo = None                  # por qué se cortó: MANUAL, FUGA, BLOQUEO...
        self.terminado = threading.Event()  # se activa cuando ya se ha publicado FINISHED


class Engine:
    def __init__(self, dir_monitor: tuple, broker: str, dir_estado: str = ".",
                 producer=None):
        self.dir_monitor = dir_monitor
        self.broker = broker                # "ip:puerto", formato que pide Kafka
        self.ws_id = None                   # lo asigna el Monitor en el HELLO
        # producer se puede pasar desde fuera para los tests (uno falso).
        self.producer = producer or ku.crear_producer(broker)
        self.dir_estado = dir_estado        # carpeta del fichero del riego en curso
        self.vigia = VigiaCentral()         # ¿CENTRAL sigue mandando LATIDO?
        self.reloj = RelojCentral()         # hora de CENTRAL, para sellar las peticiones

        self.lock = threading.Lock()
        self.estado_ok = True               # False = avería simulada con 'k'
        self.bloqueada = False              # True tras un BLOCK de CENTRAL
        self.riego = None                   # Riego en curso, o None si la válvula está cerrada
        # False mientras no hay Monitor: la estación está AVERIADA (guía de
        # corrección, caso "cae el Monitor"). Sin Monitor nadie vigila la salud
        # del Engine ni avisa a CENTRAL, así que no es seguro regar.
        self.monitor_ok = True
        self.parada_clima = False           # True entre PARADA_CLIMA y FIN_CLIMA
        # Clave AES de la WS (la da CENTRAL al Monitor y el Monitor nos la pasa).
        # None = sin clave: no se puede hablar con CENTRAL ni regar.
        self.clave = None
        self.clave_buena = None             # guardada mientras la clave está alterada ('c')
        self.error_cifrado = False          # para avisar solo en los cambios
        self.saliendo = threading.Event()   # avisa a hilo_ordenes de que hay que terminar

    # ----------------------------- Monitor (sockets) -----------------------------

    def conectar_monitor(self) -> socket.socket:
        """Conecta con el Monitor y obtiene el ID. Reintenta hasta conseguirlo."""
        while True:
            sock = None
            try:
                # El timeout vale para todo el socket: si el Monitor deja de mandar
                # HEALTH durante 5 s, recv() lanza socket.timeout y reconectamos.
                sock = socket.create_connection(self.dir_monitor, timeout=TIMEOUT_MONITOR)
                sock.sendall(ENQ)
                if leer_byte(sock) != ACK:
                    raise ConnectionError("el Monitor no respondió ACK al ENQ")

                campos = peticion(sock, "HELLO")            # -> ["ID", "WS-04"]
                if campos[0] != "ID" or len(campos) < 2:
                    raise ConnectionError(f"respuesta inesperada al HELLO: {'#'.join(campos)}")
                if self.ws_id is not None and campos[1] != self.ws_id:
                    # Un Engine pertenece a una sola WS: no puede cambiar de ID a mitad.
                    raise ConnectionError(f"el Monitor es de {campos[1]}, no de {self.ws_id}")

                self.ws_id = campos[1]
                log(f"[OK] Conectado al Monitor. Soy {self.ws_id}")
                return sock
            except OSError as e:
                if sock:
                    sock.close()
                ip, puerto = self.dir_monitor
                log(f"[AVISO] No se puede conectar con el Monitor en {ip}:{puerto} ({e})")
            log(f"Reintento en {ESPERA_RECONEXION} s...")
            time.sleep(ESPERA_RECONEXION)

    def hilo_salud(self, sock: socket.socket) -> None:
        """Contesta a los HEALTH del Monitor. Si lo pierde, reconecta."""
        while True:
            try:
                while True:
                    texto = recibir_trama(sock)
                    if texto.startswith("CLAVE#"):
                        self.recibir_clave(texto[len("CLAVE#"):])
                        continue
                    if texto == "SINCLAVE":
                        self.quitar_clave()
                        continue
                    if texto != "HEALTH":
                        # Solo el tipo: nunca se escribe en el log algo que
                        # pudiera llevar una clave.
                        log(f"[AVISO] Mensaje desconocido del Monitor: {texto.split('#')[0]}")
                        continue
                    # Se lee el estado con el lock y se suelta ANTES de enviar:
                    # enviar puede tardar (red lenta) y no queremos bloquear a nadie.
                    with self.lock:
                        ok = self.estado_ok
                    enviar_trama(sock, "OK#HEALTH" if ok else "KO#HEALTH")
            except OSError as e:
                log(f"[AVISO] Monitor perdido ({e})")
                sock.close()
                self.monitor_perdido()
            sock = self.conectar_monitor()
            self.monitor_recuperado()

    def monitor_perdido(self) -> None:
        """Sin Monitor: AVERIADA. Se corta el riego (lo pide la guía: "si
        hubiera un riego en marcha este finalizará") y se rechaza todo riego
        nuevo hasta que vuelva."""
        with self.lock:
            self.monitor_ok = False
            regaba = self._parar_riego("DESCONEXION")
        log("[AVERIADA] Sin conexión con el Monitor: la estación no admite riegos")
        if regaba:
            log("[AVERIADA] Cerrando la válvula del riego en curso")

    def monitor_recuperado(self) -> None:
        with self.lock:
            self.monitor_ok = True
        log("[OK] Monitor recuperado: la estación vuelve a admitir riegos")

    # ----------------------------- Clave de cifrado -----------------------------

    def recibir_clave(self, clave: str) -> None:
        """El Monitor se ha autenticado en CENTRAL y nos pasa la clave de la WS."""
        with self.lock:
            nueva = clave != self.clave
            self.clave, self.clave_buena = clave, None    # una clave nueva quita la alterada
        if nueva:
            log("[CLAVE] Clave de cifrado recibida del Monitor: mensajes con CENTRAL cifrados")
        # Si un riego se quedó sin enviar (se revocó la clave regando, o el
        # Engine se cayó), ahora ya se puede mandar su FINISHED.
        self.recuperar_riego_pendiente()

    def quitar_clave(self) -> None:
        """CENTRAL ha revocado la clave (restaurar claves): la WS queda fuera de
        servicio. Sin clave no se puede publicar nada que CENTRAL entienda, así
        que el riego en curso se corta y se queda en disco: su FINISHED sale
        cuando llegue la clave nueva (igual que cuando se cae el Engine)."""
        with self.lock:
            if self.clave is None and self.clave_buena is None:
                return
            self.clave = self.clave_buena = None
            regaba = self._parar_riego("CLAVE_REVOCADA")
        log("[CLAVE] CENTRAL ha revocado la clave: FUERA DE SERVICIO hasta que el "
            "Monitor se autentique de nuevo (opción 3 del Monitor)")
        if regaba:
            log("[CLAVE] Riego cortado. Se enviará su estado final con la clave nueva")

    def alternar_clave(self) -> None:
        """Opción 'c': cambia la clave por una aleatoria (CENTRAL no entenderá
        nuestros mensajes ni nosotros los suyos) o vuelve a la buena."""
        with self.lock:
            if self.clave is None:
                aviso = "No hay clave que alterar: el Monitor no se ha autenticado"
            elif self.clave_buena is None:
                self.clave_buena, self.clave = self.clave, generar_clave()
                aviso = ("[CLAVE] Clave ALTERADA: CENTRAL no entenderá los mensajes de "
                         "esta WS. Pulsa 'c' otra vez para restaurarla")
            else:
                self.clave, self.clave_buena = self.clave_buena, None
                aviso = "[CLAVE] Clave RESTAURADA"
        log(aviso)

    def aviso_cifrado(self, hay_error: bool) -> None:
        """Avisa solo en los cambios, no con cada mensaje."""
        if hay_error and not self.error_cifrado:
            log("[ERROR] Mensajes con WM_Central no comprensibles")
        elif not hay_error and self.error_cifrado:
            log("[OK] Los mensajes con WM_Central vuelven a ser comprensibles")
        self.error_cifrado = hay_error

    # ----------------------------- Kafka: publicar -----------------------------

    def publicar(self, topic: str, mensaje: dict) -> bool:
        """Publica el mensaje cifrado con la clave de la WS. Devuelve False si
        no hay clave (no se envía nada: CENTRAL no lo entendería).

        Todo lo que publica el Engine lleva como clave de Kafka su ID.
        Misma clave = misma partición = Kafka respeta el orden: CENTRAL nunca
        recibirá un FINISHED antes que el STARTED del mismo riego."""
        with self.lock:
            clave = self.clave
        if clave is None:
            return False
        ku.enviar(self.producer, topic, self.ws_id,
                  cerrar_sobre(clave, self.ws_id, topic, mensaje))
        return True

    # ----------------------------- Riego -----------------------------

    def empezar_riego(self, req_id: str, duracion_s: int, fo_id=None, origen=None) -> str:
        """Abre la válvula si se puede. Devuelve "" si empieza, o el motivo de rechazo.

        Comprobar y reservar se hace en el MISMO bloque con lock: si no, entre
        "no está regando" y "ahora riego" podría colarse otro hilo (por ejemplo,
        alguien pulsa 'k' justo en medio) y regaríamos estando en KO.
        """
        with self.lock:
            if not self.monitor_ok:
                return "AVERIADA"
            if not self.estado_ok:
                return "ENGINE_KO"
            if self.bloqueada:
                return "BLOQUEADA"
            if self.parada_clima:
                return "ALERTA_CLIMA"
            if self.clave is None:
                return "SIN_CLAVE"
            if self.riego is not None:
                return "YA_REGANDO"
            riego = self.riego = Riego(req_id, duracion_s, fo_id, origen)
        threading.Thread(target=self.hilo_riego, args=(riego,), daemon=True).start()
        return ""

    def _parar_riego(self, motivo: str) -> bool:
        """Pide al hilo de riego que cierre la válvula. Hay que llamarla con self.lock cogido.

        Devuelve False si no se estaba regando. No publica FINISHED: lo hace el
        propio hilo de riego al salir. Así hay siempre UN único FINISHED por riego
        y sale después de la última TELEMETRIA.
        """
        riego = self.riego
        if riego is None or riego.parar.is_set():
            return False
        riego.motivo = motivo
        riego.parar.set()
        return True

    def parar_riego(self, motivo: str) -> bool:
        with self.lock:
            return self._parar_riego(motivo)

    def hilo_riego(self, riego: Riego) -> None:
        """Simula el riego: válvula abierta, caudalímetro y telemetría cada segundo."""
        self.guardar_riego(riego, 0.0, 0)  # en disco desde el primer momento
        self.publicar(m.T_TELEMETRY, m.started(riego.req_id, self.ws_id,
                                               riego.fo_id, riego.origen))
        log(f"[RIEGO] Válvula ABIERTA durante {riego.duracion_s} s (petición {riego.req_id})")

        volumen = 0.0
        segundos = 0
        # parar.wait(1) espera 1 s y devuelve True si nos han mandado parar.
        while segundos < riego.duracion_s and not riego.parar.wait(1):
            segundos += 1
            caudal = round(random.uniform(CAUDAL_MIN, CAUDAL_MAX), 1)
            volumen += caudal / 60          # L/min durante 1 s = caudal/60 litros
            # Primero a disco y después a Kafka: si el Engine muere justo
            # aquí, lo que está en disco es lo que ya se ha regado.
            self.guardar_riego(riego, volumen, segundos)
            self.publicar(m.T_TELEMETRY, m.telemetria(
                riego.req_id, self.ws_id, caudal, round(volumen, 2), segundos,
                riego.fo_id, riego.origen))
            log(f"[RIEGO] {segundos:>3}/{riego.duracion_s} s · caudal {caudal:4.1f} L/min"
                f" · volumen {volumen:6.2f} L")

        with self.lock:
            riego.parar.set()               # desde aquí, _parar_riego() ya no cambia el motivo
            motivo = riego.motivo or "TIEMPO"
        if self.publicar(m.T_TELEMETRY, m.finished(
                riego.req_id, self.ws_id, motivo, round(volumen, 2), segundos,
                riego.fo_id, riego.origen)):
            # FINISHED ya ha salido (enviar() espera la confirmación de Kafka):
            # el fichero ya no hace falta.
            self.borrar_riego_guardado()
        else:
            # Sin clave (revocada): el riego queda pendiente en disco, con su
            # motivo, y recibir_clave() lo enviará cuando llegue la clave nueva.
            self.dejar_pendiente(riego, volumen, segundos, motivo)
        # Se libera la válvula DESPUÉS de publicar FINISHED: así el STARTED de un
        # riego nuevo nunca puede salir antes que el FINISHED de este.
        with self.lock:
            self.riego = None
        riego.terminado.set()
        log(f"[RIEGO] Válvula CERRADA · motivo {motivo} · {volumen:.2f} L en {segundos} s")

    # ------------------------- Riego guardado en disco -------------------------
    # Guía de corrección, caso "cae el Engine": "La WS no puede perder lo que
    # ya se haya regado y, cuando se recupere, debe ser capaz de enviar el
    # estado final del riego realizado". Lo que está en memoria se pierde al
    # caerse el programa; lo que está en disco, no.
    #
    # Dos ficheros, en --estado (el volumen /datos en Docker):
    #   riego_WS-04.json      el riego EN CURSO, reescrito cada segundo.
    #   pendiente_WS-04.json  un riego YA TERMINADO cuyo FINISHED aún no se ha
    #                         podido enviar (se cayó el Engine o se revocó la
    #                         clave). Sale en cuanto haya clave.
    # Van separados para que un riego nuevo nunca pise uno pendiente.

    def ruta_riego(self) -> str:
        return os.path.join(self.dir_estado, f"riego_{self.ws_id}.json")

    def ruta_pendiente(self) -> str:
        return os.path.join(self.dir_estado, f"pendiente_{self.ws_id}.json")

    def _escribir(self, ruta: str, datos: dict) -> None:
        temporal = ruta + ".tmp"
        try:
            # Se escribe en un fichero aparte y luego se renombra: os.replace
            # cambia uno por otro de golpe. Si el Engine muriera a mitad de
            # escribir, el fichero bueno anterior seguiría intacto.
            with open(temporal, "w", encoding="utf-8") as f:
                json.dump(datos, f)
            os.replace(temporal, ruta)
        except OSError as e:
            log(f"[AVISO] No se puede guardar el riego en {ruta} ({e})")

    @staticmethod
    def _borrar(ruta: str) -> None:
        try:
            os.remove(ruta)
        except FileNotFoundError:
            pass
        except OSError as e:
            log(f"[AVISO] No se puede borrar {ruta} ({e})")

    def _datos_riego(self, riego: Riego, volumen: float, segundos: int) -> dict:
        return {"req_id": riego.req_id, "ws_id": self.ws_id, "fo_id": riego.fo_id,
                "origen": riego.origen, "duracion_s": riego.duracion_s,
                "volumen_l": round(volumen, 2), "segundos": segundos}

    def guardar_riego(self, riego: Riego, volumen: float, segundos: int) -> None:
        self._escribir(self.ruta_riego(), self._datos_riego(riego, volumen, segundos))

    def borrar_riego_guardado(self) -> None:
        self._borrar(self.ruta_riego())

    def dejar_pendiente(self, riego: Riego, volumen: float, segundos: int,
                        motivo: str) -> None:
        """El riego ha terminado pero su FINISHED no se puede enviar (sin clave)."""
        datos = self._datos_riego(riego, volumen, segundos)
        datos["motivo"] = motivo
        self._escribir(self.ruta_pendiente(), datos)
        self.borrar_riego_guardado()

    def preparar_riego_caido(self) -> None:
        """Al arrancar (todavía sin clave): si quedó un riego en curso, es que
        el Engine se cayó regando. Pasa a pendiente con motivo FUGA (un Engine
        caído es una avería, tabla Monitor_OK y Engine_KO de la guía)."""
        ruta = self.ruta_riego()
        try:
            with open(ruta, encoding="utf-8") as f:
                datos = json.load(f)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as e:
            log(f"[AVISO] Fichero de riego {ruta} ilegible, se descarta ({e})")
            self.borrar_riego_guardado()
            return
        datos["motivo"] = "FUGA"
        self._escribir(self.ruta_pendiente(), datos)
        self.borrar_riego_guardado()
        log(f"[RECUPERADO] Riego {str(datos.get('req_id'))[:8]} interrumpido por la caída "
            "del Engine: su estado final se enviará en cuanto haya clave de cifrado")

    def recuperar_riego_pendiente(self) -> "dict | None":
        """Con clave: envía el FINISHED del riego pendiente, si lo hay.
        Devuelve sus datos (o None si no había nada o no se pudo enviar)."""
        ruta = self.ruta_pendiente()
        try:
            with open(ruta, encoding="utf-8") as f:
                datos = json.load(f)
            fin = m.finished(datos["req_id"], self.ws_id, datos["motivo"],
                             datos["volumen_l"], datos["segundos"],
                             datos.get("fo_id"), datos.get("origen"))
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, TypeError) as e:
            log(f"[AVISO] Fichero {ruta} ilegible, se descarta ({e!r})")
            self._borrar(ruta)
            return None
        if not self.publicar(m.T_TELEMETRY, fin):
            return None                 # sin clave: se intentará con la siguiente
        self._borrar(ruta)
        causa = ("la caída del Engine" if datos["motivo"] == "FUGA"
                 else "la revocación de la clave")
        log(f"[RECUPERADO] Riego {datos['req_id'][:8]} interrumpido por {causa}: "
            f"{datos['volumen_l']:.2f} L en {datos['segundos']} s. Estado final enviado a CENTRAL")
        return datos

    # ----------------------------- Kafka: órdenes -----------------------------

    def hilo_ordenes(self) -> None:
        """Consume wm.ws.commands. group.id propio (wm-engine-WS-04): cada Engine
        recibe TODOS los mensajes del topic y se queda solo con los de su clave."""
        # Solo wm.ws.commands. En la Release 1 se leía también wm.ws.status
        # para saber si CENTRAL vivía; ese topic va sin cifrar (es de los FO),
        # así que ahora se usa el LATIDO cifrado que CENTRAL manda a cada WS.
        topics = [m.T_COMMANDS]
        consumer = ku.crear_consumer(self.broker, f"wm-engine-{self.ws_id}", topics)
        # "latest" solo se aplica si el grupo NO tiene una posición guardada, pero
        # Kafka guarda la posición sola (auto commit). Al reiniciar el Engine,
        # seguiría donde lo dejó y ejecutaría los START que llegaron mientras
        # estaba apagado (comprobado en las pruebas). Por eso se vuelve a suscribir
        # con on_assign: cuando Kafka le da sus particiones, salta al final.
        consumer.subscribe(topics, on_assign=saltar_al_final)
        try:
            self._bucle_ordenes(consumer)
        finally:
            # close() avisa a Kafka de que dejamos el grupo. Sin él, Kafka nos
            # sigue contando como miembro unos 45 s, y si el Engine se reinicia en
            # ese tiempo no recibe particiones (ni órdenes) hasta que caducamos.
            consumer.close()

    def _bucle_ordenes(self, consumer) -> None:
        avisado = False
        while not self.saliendo.is_set():
            msg = consumer.poll(1.0)        # espera hasta 1 s a que llegue algo
            if not avisado and consumer.assignment():
                # Con "latest", lo enviado antes de este momento no nos llega.
                log("[OK] Escuchando órdenes de CENTRAL en wm.ws.commands")
                avisado = True
            if msg is None:
                continue
            if msg.error():
                log(f"[AVISO] Kafka: {msg.error()}")
                continue
            if not ku.es_para_mi(msg, self.ws_id):
                continue
            orden = self.descifrar(msg)
            if orden is None:
                continue
            try:
                self.atender_orden(orden)
            except (ValueError, KeyError, TypeError) as e:
                # Sin un campo o con un tipo raro: se ignora ese mensaje en vez
                # de dejar que muera el hilo.
                log(f"[AVISO] Orden mal formada, se ignora ({e!r})")

    def descifrar(self, msg) -> "dict | None":
        """Abre el sobre cifrado de un mensaje de CENTRAL. None si no se puede."""
        with self.lock:
            clave = self.clave
        if clave is None:
            return None                 # sin clave no se entiende nada: se ignora
        # Llega algo de CENTRAL para nosotros: está viva, aunque no lo
        # entendamos. Así, con claves distintas, el aviso es "no comprensibles"
        # y no "imposible conectar".
        self.vigia.latido()
        try:
            orden = abrir_sobre(clave, self.ws_id, m.T_COMMANDS, ku.leer(msg))
        except (ErrorCifrado, ValueError):
            # Clave distinta, mensaje en claro o JSON roto: no comprensible.
            self.aviso_cifrado(True)
            return None
        self.aviso_cifrado(False)
        return orden

    def atender_orden(self, orden: dict) -> None:
        tipo = orden["tipo"]
        if tipo == "LATIDO":
            self.reloj.ajustar(orden.get("ts"))     # trae la hora de CENTRAL

        elif tipo == "START":
            req_id, duracion = orden["req_id"], orden["duracion_s"]
            if not isinstance(duracion, int) or duracion <= 0:
                motivo = "DURACION_INVALIDA"
            else:
                motivo = self.empezar_riego(req_id, duracion, orden.get("fo_id"),
                                            orden.get("origen"))
            if motivo:
                self.publicar(m.T_TELEMETRY, m.start_rejected(req_id, self.ws_id, motivo))
                log(f"[RECHAZADO] START {req_id}: {motivo}")

        elif tipo == "STOP":
            motivo = orden.get("motivo", "MANUAL")
            if self.parar_riego(motivo):
                log(f"[ORDEN] STOP de CENTRAL ({motivo}): cerrando la válvula")
            else:
                # Normal tras una fuga: el Engine ya cerró solo y CENTRAL manda STOP igualmente.
                log(f"[ORDEN] STOP de CENTRAL ({motivo}): no se estaba regando, se ignora")

        elif tipo == "BLOCK":
            with self.lock:
                self.bloqueada = True
                regaba = self._parar_riego("BLOQUEO")
            log("[ORDEN] BLOCK: estación FUERA DE SERVICIO" + (", riego cortado" if regaba else ""))

        elif tipo == "ACTIVATE":
            with self.lock:
                self.bloqueada = False
            log("[ORDEN] ACTIVATE: estación activada de nuevo")

        elif tipo == "PARADA_CLIMA":
            # A diferencia de BLOCK, el riego en curso NO se corta: el
            # enunciado dice que "finalizará con normalidad". Solo se impide
            # empezar otro.
            with self.lock:
                self.parada_clima = True
                regando = self.riego is not None
            log("[CLIMA] Alerta climática: FUERA DE SERVICIO" +
                (" al terminar el riego en curso" if regando else ""))

        elif tipo == "FIN_CLIMA":
            with self.lock:
                self.parada_clima = False
            log("[CLIMA] Fin de la alerta climática: la estación vuelve a servicio")

        elif tipo == "DENEGADA":
            # Respuesta de CENTRAL a un riego pedido desde esta WS (opción 'r').
            log(f"[DENEGADA] CENTRAL rechaza el riego pedido desde la estación "
                f"(req {orden['req_id'][:8]}): {orden.get('motivo')}")

        else:
            log(f"[AVISO] Orden desconocida: {tipo}")

    # ----------------------------- Teclado -----------------------------

    def alternar_estado(self) -> None:
        with self.lock:
            self.estado_ok = not self.estado_ok
            ok = self.estado_ok
            # Seguridad: con una avería, la válvula se cierra en el acto (flujo C).
            # Dentro del mismo lock: nadie puede empezar un riego entre las dos cosas.
            regaba = not ok and self._parar_riego("FUGA")
        if ok:
            log("[OK] Avería reparada: el Monitor recibirá OK#HEALTH")
        else:
            log("[KO] Avería simulada: el Monitor recibirá KO#HEALTH y avisará de FUGA")
            if regaba:
                log("[KO] Cerrando la válvula por seguridad (FINISHED con motivo FUGA)")

    def pedir_riego_manual(self) -> None:
        """Opción 'r': la estación pide su propio riego. Pasa por CENTRAL igual que
        el de un operario (origen "WS", fo_id null); si lo acepta, llegará un START."""
        with self.lock:
            if not self.monitor_ok:
                problema = "la estación está AVERIADA (sin Monitor)"
            elif not self.estado_ok:
                problema = "la estación está en KO"
            elif self.bloqueada:
                problema = "la estación está fuera de servicio"
            elif self.parada_clima:
                problema = "la estación está fuera de servicio por alerta climática"
            elif self.clave is None:
                problema = "no hay clave de cifrado (el Monitor no está autenticado en CENTRAL)"
            elif self.riego is not None:
                problema = "ya está regando"
            else:
                problema = ""
        if not problema and self.error_cifrado:
            problema = "Mensajes con WM_Central no comprensibles"
        if not problema and not self.vigia.disponible():
            problema = "Imposible conectar con WM_Central"
        if problema:
            # Se avisa aquí porque, si CENTRAL lo denegara, no hay operario al que
            # notificar y no nos enteraríamos de nada.
            log(f"No se puede pedir riego: {problema}")
            return

        texto = input("Duración del riego en segundos: ").strip()
        if not texto.isdigit() or int(texto) <= 0:
            log("Duración no válida: escribe un número entero mayor que 0")
            return
        req_id = str(uuid.uuid4())
        peticion = m.solicitud_riego(req_id, "WS", None, self.ws_id, int(texto))
        # Se sella con la hora de CENTRAL (ver RelojCentral): si el reloj de
        # este PC está mal, CENTRAL descartaría la petición por "vieja".
        peticion["ts"] = self.reloj.ahora()
        self.publicar(m.T_REQUESTS, peticion)
        log(f"[PETICIÓN] Riego de {texto} s enviado a CENTRAL (req {req_id}). Si lo acepta, llegará un START")

    def mostrar_menu(self) -> None:
        with self.lock:
            if not self.monitor_ok:
                salud = "AVERIADA (sin Monitor)"
            else:
                salud = "OK" if self.estado_ok else "KO (avería)"
            if self.bloqueada:
                servicio = "FUERA DE SERVICIO"
            elif self.parada_clima:
                servicio = "FUERA DE SERVICIO (clima)"
            else:
                servicio = "activa"
            valvula = "REGANDO" if self.riego else "válvula cerrada"
            if self.clave is None:
                clave = "SIN CLAVE"
            else:
                clave = "clave ALTERADA" if self.clave_buena else "clave OK"
        if self.error_cifrado:
            central = " · MENSAJES NO COMPRENSIBLES"
        else:
            central = "" if self.vigia.disponible() else " · SIN CENTRAL"
        log(f"--- WM_WS_E · {self.ws_id} · Salud: {salud} · {servicio} · {valvula} · "
            f"{clave}{central} ---")
        log("    k = avería on/off   c = alterar/restaurar clave   p = parar riego   "
            "r = pedir riego   q = salir   (y Enter)")

    def bucle_teclado(self) -> None:
        """input() y no msvcrt: msvcrt solo existe en Windows; input() vale en
        Windows, Linux y Docker."""
        while True:
            self.mostrar_menu()
            opcion = input().strip().lower()
            if opcion == "k":
                self.alternar_estado()
            elif opcion == "c":
                self.alternar_clave()
            elif opcion == "p":
                if not self.parar_riego("MANUAL"):
                    log("No hay ningún riego en marcha")
            elif opcion == "r":
                self.pedir_riego_manual()
            elif opcion == "q":
                return
            elif opcion:
                log(f"Opción desconocida: {opcion}")

    # ----------------------------- LATIDO -----------------------------

    def hilo_latido(self) -> None:
        """LATIDO cifrado a CENTRAL cada 5 s, también sin riegos: así CENTRAL
        sabe que el Engine vive y nota enseguida si las claves no coinciden."""
        while not self.saliendo.wait(INTERVALO_LATIDO):
            self.publicar(m.T_TELEMETRY, m.latido(self.ws_id))   # sin clave no sale

    # ----------------------------- Cierre -----------------------------

    def cerrar(self, hilo_ordenes) -> None:
        """Si se sale regando, primero se cierra la válvula y se espera a que salga
        FINISHED (si no, CENTRAL creería que la WS sigue regando). Después se
        cierra el consumidor de Kafka."""
        with self.lock:
            riego = self.riego
            self._parar_riego("MANUAL")
        if riego:
            log("Cerrando la válvula antes de salir...")
            riego.terminado.wait(10)
        self.saliendo.set()
        if hilo_ordenes is not None:
            hilo_ordenes.join(5)            # poll() vuelve en ≤1 s y luego close()


def main() -> None:
    parser = argparse.ArgumentParser(description="WM_WS_E: Engine de una Watering Station")
    parser.add_argument("broker", type=ip_puerto, help="IP y puerto del broker Kafka (ip:puerto)")
    parser.add_argument("monitor", type=ip_puerto, help="IP y puerto del Monitor de la WS (ip:puerto)")
    # En Docker: WM_ESTADO_DIR=/datos y un volumen montado ahí, para que el
    # fichero sobreviva aunque se borre el contenedor.
    parser.add_argument("--estado", default=os.environ.get("WM_ESTADO_DIR", "."),
                        help="carpeta donde guardar el riego en curso (por defecto la actual)")
    args = parser.parse_args()

    broker = f"{args.broker[0]}:{args.broker[1]}"
    engine = Engine(args.monitor, broker, args.estado)
    log(f"=== WM_WS_E · broker Kafka {broker} ===")
    hilo_ordenes = None
    try:
        # Primero el ID: sin él no sabemos qué órdenes de Kafka son nuestras.
        sock = engine.conectar_monitor()
        # Con el ID ya sabido: ¿quedó un riego a medias de una caída anterior?
        # Pasa a pendiente; su FINISHED sale al recibir la clave del Monitor.
        engine.preparar_riego_caido()
        engine.vigia.arrancar(engine.saliendo)
        # daemon=True: estos hilos mueren cuando termina el principal.
        threading.Thread(target=engine.hilo_salud, args=(sock,), daemon=True).start()
        threading.Thread(target=engine.hilo_latido, daemon=True).start()
        hilo_ordenes = threading.Thread(target=engine.hilo_ordenes, daemon=True)
        hilo_ordenes.start()
        try:
            engine.bucle_teclado()
        except EOFError:
            # Sin teclado (stdin cerrado, p. ej. Docker sin -it): el menú no sirve,
            # pero el Engine debe seguir contestando al Monitor y a CENTRAL.
            log("[AVISO] Sin teclado: el Engine sigue funcionando sin menú")
            while True:
                time.sleep(1)
    except KeyboardInterrupt:
        pass
    engine.cerrar(hilo_ordenes)
    # Al salir se cierra el socket y el Monitor lo detecta como 'Engine sin
    # respuesta' -> LEAK. Es lo correcto: sin Engine no se puede regar.
    log("Cerrando el Engine...")


if __name__ == "__main__":
    main()
