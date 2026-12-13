"""
Parte Kafka de CENTRAL: peticiones de riego, órdenes a las WS, telemetría,
avisos a los operarios y estado de la red (contrato, apartado 2).

Hilos:
  - consumidor de wm.requests y wm.ws.telemetry (group "wm-central")
  - publicador de ESTADO_RED cada 5 s
  - temporizadores de 5 s de las reservas (threading.Timer)

Un único Producer compartido (es seguro usarlo desde varios hilos) y un
único Consumer para los dos topics, que solo usa su hilo (un Consumer NO se
puede compartir entre hilos).

Flujo de una petición (flujo B del contrato):
  SOLICITUD_RIEGO -> PASO -> ACEPTADA + START -> STARTED -> PASO "Riego
  iniciado" -> TELEMETRIA cada segundo (se reenvía al FO) -> FINISHED ->
  guardar en BD + RESUMEN al FO.

Release 2 (D2): cifrado entre CENTRAL y cada WS con la clave de esa WS
(AES-256-GCM, common/cifrado.py). En Kafka cada mensaje va en un "sobre":
    {"v": 1, "ws_id": "WS-04", "datos": "<base64(nonce + cifrado)>"}
  - Cifrados: wm.ws.commands (CENTRAL -> Engine), wm.ws.telemetry
    (Engine -> CENTRAL) y las peticiones de wm.requests con origen WS.
  - En claro: todo lo de los FO (peticiones, avisos y wm.ws.status). El
    enunciado dice que los FO no necesitan cifrado, y wm.ws.status lo leen
    todos los FO: no se puede cifrar con la clave de una WS concreta.
  - La clave de Kafka (key) sigue siendo el ws_id en claro: hace falta para
    saber con qué clave abrir el sobre. El ws_id y el topic van como datos
    autenticados (AAD): un mensaje de WS-04 no se puede hacer pasar por uno
    de WS-05 ni copiar de un topic a otro.
  - Si un sobre no se puede abrir (claves distintas o mensaje alterado),
    CENTRAL muestra "Imposible conectar con WS X. Mensajes no comprensibles."
    El primer mensaje que se abre bien quita el error.
  - LATIDO cifrado cada 5 s en los dos sentidos: así se detecta una clave
    mala aunque la WS no esté regando (si no, el Engine solo publica al
    regar y CENTRAL no se enteraría), y el Engine sabe que CENTRAL vive.
"""

from __future__ import annotations      # "X | None" en Python 3.9

import re
import threading
import time
import uuid
from datetime import datetime, timezone

from WM_Central import auditoria as au
from WM_Central import estados as e
from common import kafka_utils as ku
from common import mensajes as m
from common.cifrado import ErrorCifrado, abrir_sobre, cerrar_sobre, es_sobre

GROUP_CENTRAL = "wm-central"
SEG_MAX_PETICION = 30      # peticiones más antiguas se descartan
SEG_RESERVA = 5            # tiempo máximo esperando STARTED
SEG_ESTADO_RED = 5         # ESTADO_RED periódico
SEG_SESION = 10            # session.timeout.ms del consumidor (ver _bucle_consumidor)
SEG_LATIDO = 5             # LATIDO cifrado a cada WS (contrato)


def antiguedad_s(ts: str) -> float:
    """Segundos que han pasado desde ts (ISO 8601).

    Si ts no trae zona horaria (por ejemplo, un mensaje escrito a mano en
    la consola), se supone UTC, que es lo que pone common.mensajes.ahora().
    """
    fecha = datetime.fromisoformat(ts)
    if fecha.tzinfo is None:
        fecha = fecha.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - fecha).total_seconds()


class KafkaCentral:
    def __init__(self, central, broker: str, producer=None,
                 seg_reserva: float = SEG_RESERVA):
        self.central = central
        self.broker = broker
        # producer se puede pasar desde fuera para los tests (uno falso).
        self.producer = producer or ku.crear_producer(broker)
        self.seg_reserva = seg_reserva
        self.timers = {}                     # req_id -> threading.Timer
        self.lock_timers = threading.Lock()
        # req_id ya procesados. Kafka entrega "al menos una vez": si nos
        # llegara la misma petición dos veces, la segunda se ignora.
        self.procesadas = set()
        self.lock_procesadas = threading.Lock()
        # WS de las que ya se avisó de que llegan mensajes sin tener su clave
        # (para no repetir el aviso con cada LATIDO).
        self.avisadas_sin_clave = set()

    # ------------------------------------------------------------ arranque
    def arrancar(self) -> None:
        # Antes de suscribirse: que existan los 5 topics (ver crear_topics).
        try:
            creados = ku.crear_topics(self.broker, m.TOPICS)
            if creados:
                self.central.log(f"Kafka: topics creados {creados}")
        except Exception as ex:
            # Sin topics CENTRAL funciona a medias, pero no se cae: se avisa
            # y se pueden crear a mano (scripts/crear_topics.sh).
            self.central.log(f"AVISO Kafka: no se han podido comprobar los topics ({ex})")
        self.parar = threading.Event()       # se activa en detener()
        self.hilo_consumidor = threading.Thread(target=self._bucle_consumidor,
                                                daemon=True)
        self.hilo_consumidor.start()
        threading.Thread(target=self._bucle_estado_red, daemon=True).start()
        threading.Thread(target=self._bucle_latido, daemon=True).start()
        self.central.log(f"Kafka: conectado a {self.broker}")

    def detener(self) -> None:
        """Cierre ordenado (Ctrl+C, o docker stop / Railway al redesplegar).

        consumer.close() avisa al bróker de que CENTRAL sale del grupo
        "wm-central". Sin él, Kafka la sigue dando por viva unos 45 s
        (session.timeout.ms) y, si CENTRAL se reinicia antes, el consumidor
        nuevo se queda esperando el reparto de particiones y las peticiones
        de ese rato no se atienden.
        """
        self.parar.set()
        self.hilo_consumidor.join(timeout=10)
        self.producer.flush(5)               # que salgan los avisos pendientes

    def _bucle_consumidor(self):
        # UN solo consumidor para los dos topics que lee CENTRAL. Antes había
        # dos consumidores (uno por topic) en el mismo grupo: cada uno que
        # entraba o salía obligaba a Kafka a repartir de nuevo las particiones
        # de los dos, y mientras tanto nadie leía. Rubén lo vio una vez: CENTRAL
        # tardó ~100 s en atender peticiones. Con uno solo, el reparto es uno.
        # group.id fijo: si CENTRAL se reinicia, sigue desde el último offset
        # confirmado (commit automático). Las peticiones viejas se descartan
        # por su ts (más de 30 s).
        #
        # session.timeout.ms: cuánto tarda Kafka en dar por muerto a un miembro
        # del grupo que deja de dar señales (45 s por defecto). Si CENTRAL se
        # cae sin cerrar (se cuelga, se corta la red...) y vuelve a arrancar,
        # el consumidor nuevo no recibe particiones hasta que Kafka echa al
        # viejo. Con 10 s, CENTRAL vuelve a atender peticiones mucho antes.
        consumer = ku.crear_consumer(self.broker, GROUP_CENTRAL,
                                     [m.T_REQUESTS, m.T_TELEMETRY],
                                     extra={"session.timeout.ms": SEG_SESION * 1000})
        try:
            while not self.parar.is_set():
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    self.central.log(f"Kafka ({msg.topic()}): {msg.error()}")
                    continue
                try:
                    key = msg.key().decode("utf-8") if msg.key() else None
                    self.recibir(msg.topic(), key, ku.leer(msg))
                except Exception as ex:
                    # Un mensaje mal formado (por ejemplo, escrito a mano en la
                    # consola) no debe tirar el hilo: se apunta y se sigue.
                    self.central.log(f"Mensaje ignorado en {msg.topic()}: {ex!r}")
        finally:
            consumer.close()

    def _bucle_estado_red(self):
        # Cada 5 s, para que un FO recién arrancado (con "latest") vea la
        # red enseguida aunque no cambie nada.
        while not self.parar.wait(SEG_ESTADO_RED):
            try:
                self.publicar_estado()
            except Exception as ex:
                self.central.log(f"ERROR Kafka: {ex!r}")

    def _bucle_latido(self):
        """LATIDO cifrado a cada WS que tiene clave, cada 5 s. Lleva la hora
        de CENTRAL (campo ts): el Engine la usa para sellar sus peticiones."""
        while not self.parar.wait(SEG_LATIDO):
            for est in self.central.red.todas():
                try:
                    self._enviar_ws(est.ws_id, m.latido(est.ws_id), avisar=False)
                except Exception as ex:
                    self.central.log(f"ERROR Kafka (LATIDO): {ex!r}")

    # -------------------------------------------------------- recepción
    def recibir(self, topic: str, key: str | None, valor) -> None:
        """Un mensaje de wm.requests o wm.ws.telemetry, tal como llega.

        Abre el sobre si va cifrado y pasa el mensaje ya en claro a
        procesar_solicitud() o procesar_telemetria().
        """
        if topic == m.T_REQUESTS and not es_sobre(valor):
            # Petición en claro: solo pueden ser de un FO. Una petición de WS
            # sin cifrar se rechaza (si no, cualquiera podría pedir riegos
            # haciéndose pasar por una estación).
            if isinstance(valor, dict) and valor.get("origen") == "WS":
                self.central.log(f"Petición de {valor.get('ws_id')} SIN CIFRAR: se ignora")
                return
            return self.procesar_solicitud(valor)

        # A partir de aquí: mensaje de una WS, que tiene que venir cifrado.
        est = self.central.red.get(key)
        if est is None:
            return                               # WS que no conocemos
        mensaje = self._abrir(est, topic, valor)
        if mensaje is None:
            return
        if mensaje.get("ws_id") not in (None, key):
            return                               # dentro dice otra WS: no vale
        if topic == m.T_REQUESTS:
            mensaje["origen"] = "WS"             # lo que va cifrado es de la WS
            mensaje["fo_id"] = None
            return self.procesar_solicitud(mensaje)
        if mensaje.get("tipo") == "LATIDO":
            with est.lock:
                est.ultimo_latido = time.monotonic()
            return
        self.procesar_telemetria(mensaje)

    def _abrir(self, est, topic, sobre) -> dict | None:
        """Abre un sobre de la WS. None (y error a la vista) si no se puede."""
        clave = self.central.claves.get(est.ws_id)
        if clave is None:
            # Sin clave (claves restauradas o la WS aún no se ha autenticado):
            # no es que no nos entendamos, es que esa WS no debe hablar ahora.
            if est.ws_id not in self.avisadas_sin_clave:
                self.avisadas_sin_clave.add(est.ws_id)
                self.central.log(f"{est.ws_id}: llegan mensajes cifrados pero no tiene "
                                 f"clave en CENTRAL: se ignoran")
            return None
        self.avisadas_sin_clave.discard(est.ws_id)
        try:
            mensaje = abrir_sobre(clave, est.ws_id, topic, sobre)
        except ErrorCifrado:
            self.central.marcar_error_cifrado(est, True, "Kafka")
            return None
        self.central.marcar_error_cifrado(est, False, "Kafka")
        return mensaje

    # -------------------------------------------------------- envíos
    def _enviar(self, topic, key, mensaje):
        # esperar=False: no bloquear los hilos de los sockets si Kafka tarda.
        ku.enviar(self.producer, topic, key, mensaje, esperar=False)

    def _enviar_ws(self, ws_id, mensaje, avisar: bool = True) -> bool:
        """Orden a un Engine por wm.ws.commands, cifrada con la clave de su WS.
        Sin clave no se puede enviar (el Engine no la entendería)."""
        clave = self.central.claves.get(ws_id)
        if clave is None:
            if avisar:
                self.central.log(f"{ws_id}: no se envía {mensaje['tipo']}: la WS no "
                                 f"tiene clave (no autenticada o claves restauradas)")
            return False
        self._enviar(m.T_COMMANDS, ws_id, cerrar_sobre(clave, ws_id, m.T_COMMANDS, mensaje))
        return True

    def _notificar(self, fo_id, mensaje):
        """Aviso al operario. Si la petición vino de la WS (fo_id None), nada."""
        if fo_id:
            self._enviar(m.T_NOTIFICATIONS, fo_id, mensaje)

    def _avisar_ws_denegada(self, origen, req_id, ws_id, motivo):
        """Si el riego lo pidió la propia WS (menú 'r' del Engine) y se
        deniega, se lo decimos a su Engine por wm.ws.commands (clave ws_id).

        Antes no se avisaba a nadie: no hay operario, y la WS se quedaba sin
        saber qué había pasado con su petición. Si se acepta no hace falta
        aviso: el Engine recibe el START.
        """
        if origen == "WS":
            self._enviar_ws(ws_id, m.denegada(req_id, None, ws_id, motivo))

    def publicar_estado(self):
        lista = self.central.red.lista_estado()
        self._enviar(m.T_STATUS, m.KEY_RED, m.estado_red(lista))

    # ------------------------------------------------- wm.requests
    def procesar_solicitud(self, d: dict):
        if d.get("tipo") != "SOLICITUD_RIEGO":
            return
        req_id = d["req_id"]
        # Primero la antigüedad y después el duplicado: una petición vieja que
        # se descarta NO se apunta como tramitada. Si se apuntara y su riego
        # siguiera en marcha (CENTRAL reiniciada), no se podría adoptar.
        edad = antiguedad_s(d["ts"])
        if edad > SEG_MAX_PETICION:
            self.central.log(f"Petición {req_id[:8]} descartada: tiene {edad:.0f} s")
            return
        with self.lock_procesadas:
            if req_id in self.procesadas:
                return                       # duplicado
        self.solicitar(req_id, d["ws_id"], d["duracion_s"],
                       d.get("fo_id"), d.get("origen", "FO"), d.get("ip"))

    def solicitar(self, req_id, ws_id, duracion_s, fo_id=None, origen="CENTRAL", ip=None):
        """Lógica de una petición de riego. La usan los mensajes de
        wm.requests y, más adelante, el menú de CENTRAL ("iniciar riego")."""
        # Se apunta aquí (y no solo al leer de Kafka) para que cuente también
        # el riego pedido desde el panel web: así sabemos que CENTRAL lo
        # tramitó y nunca se confunde con un riego "desconocido" que adoptar.
        with self.lock_procesadas:
            self.procesadas.add(req_id)
        quien = fo_id or origen
        self.central.log(f"Petición de {quien}: {ws_id} durante {duracion_s} s")
        est = self.central.red.get(ws_id)
        if ip is None and origen == "WS" and est is not None:
            ip = est.ip                  # la de su Monitor (AUTH)
        self.central.auditar(fo_id or (ws_id if origen == "WS" else origen),
                             au.PETICION_RIEGO, ip, req_id=req_id, ws_id=ws_id,
                             duracion_s=duracion_s, origen=origen)
        self._notificar(fo_id, m.paso(req_id, fo_id, ws_id,
                                      f"Comprobando estado de {ws_id}…"))

        def denegar(motivo):
            self.central.log(f"Petición de {quien} para {ws_id} DENEGADA: {motivo}")
            self.central.auditar(fo_id or origen, au.RIEGO_DENEGADO, ip, req_id=req_id,
                                 ws_id=ws_id, motivo=motivo)
            self._notificar(fo_id, m.denegada(req_id, fo_id, ws_id, motivo))
            self._avisar_ws_denegada(origen, req_id, ws_id, motivo)

        if est is None:
            return denegar(f"La estación {ws_id} no existe")
        if origen == "FO" and not self.central.bd.existe_operario(fo_id):
            # Un operario nuevo (por ejemplo, un FO-03 que pide el profesor en
            # la corrección) se da de alta en su primera petición, si su ID
            # tiene el formato del contrato. Uno con un ID raro se deniega.
            if not isinstance(fo_id, str) or not re.fullmatch(r"FO-\d+", fo_id):
                return denegar(f"Operario {fo_id} no válido (formato FO-<número>)")
            if self.central.bd.registrar_operario(fo_id):
                self.central.log(f"Operario NUEVO dado de alta: {fo_id}")
        if not isinstance(duracion_s, int) or duracion_s <= 0:
            return denegar("Duración no válida")

        # Comprobar y reservar con el lock cogido: el motivo que leemos es
        # exactamente el que ha hecho que reservar() deniegue.
        with est.lock:
            _, motivo = est.puede_regar()
            acciones = est.reservar(req_id, fo_id, origen, duracion_s)
        if e.ENVIAR_START in acciones:
            self.central.log(f"{ws_id}: RESERVADA para {quien}, START enviado")
        datos = {"req_id": req_id, "ws_id": ws_id, "fo_id": fo_id,
                 "origen": origen, "duracion_s": duracion_s}
        self.central.tras_evento(est, acciones, datos, motivo)

    # ----------------------------------------------- wm.ws.telemetry
    def procesar_telemetria(self, d: dict):
        tipo = d.get("tipo")
        est = self.central.red.get(d.get("ws_id"))
        if est is None:
            return
        req_id = d.get("req_id")

        if tipo == "STARTED":
            if self._adoptar_si_desconocido(est, d):
                return
            acciones = self.central.aplicar(
                est, est.valvula_abierta, req_id,
                motivo="Riego no autorizado por CENTRAL")
            if e.CANCELAR_TIMER in acciones:
                fo_id = est.fo_actual
                self.central.log(f"{est.ws_id}: válvula abierta, REGANDO")
                self._notificar(fo_id, m.paso(req_id, fo_id, est.ws_id,
                                              f"Riego iniciado en {est.ws_id}"))

        elif tipo == "TELEMETRIA":
            if not est.telemetria(req_id, d["caudal_lpm"], d["volumen_l"], d["segundos"]):
                # No es del riego actual. ¿Es un riego en marcha que no
                # conocemos porque CENTRAL se ha reiniciado? Entonces se adopta.
                if not self._adoptar_si_desconocido(est, d):
                    return
            fo_id = est.fo_actual
            self._notificar(fo_id, m.telemetria_fo(
                req_id, fo_id, est.ws_id, d["caudal_lpm"], d["volumen_l"]))

        elif tipo == "FINISHED":
            acciones = self.central.aplicar(
                est, est.fin_riego, req_id, motivo=d["motivo"],
                volumen_total_l=d["volumen_total_l"], duracion_s=d["duracion_s"])
            if e.CERRAR_RIEGO not in acciones:
                self._finished_no_esperado(est, d)

        elif tipo == "START_REJECTED":
            self.central.aplicar(
                est, est.start_rechazado, req_id,
                motivo=f"La estación ha rechazado el riego ({d.get('motivo')})")

    # ------------------------------- riegos que CENTRAL no tiene en memoria
    def _adoptar_si_desconocido(self, est, d) -> bool:
        """Adopta un riego en marcha que CENTRAL no conoce (ver
        Estacion.adoptar_riego). Devuelve True si lo ha adoptado.

        Solo se adopta si:
          - CENTRAL no ha tramitado esa petición en esta ejecución
            (si la tramitó y ya no es la actual, es que la cortó o caducó: el
            STARTED tardío debe recibir STOP, como siempre), y
          - el riego no está ya cerrado en la BD (una telemetría atrasada no
            debe resucitar un riego terminado).
        """
        req_id = d.get("req_id")
        with self.lock_procesadas:
            ya_tramitada = req_id in self.procesadas
        if ya_tramitada or not req_id or self.central.bd.existe_riego(req_id):
            return False
        adoptado = est.adoptar_riego(
            req_id, d.get("fo_id"), d.get("origen"),
            d.get("caudal_lpm", 0.0), d.get("volumen_l", 0.0), d.get("segundos", 0))
        if adoptado:
            self.central.log(f"{est.ws_id}: riego en curso RECUPERADO tras reiniciar "
                             f"CENTRAL (req {req_id[:8]}, {d.get('fo_id') or d.get('origen')})")
            self.central.tras_evento(est, [])     # guarda banderas y publica estado
        return adoptado

    def _finished_no_esperado(self, est, d):
        """FINISHED de un riego que no es el actual. Dos casos:

        1. Ya está en la BD: CENTRAL lo cerró antes por su cuenta (fuga,
           desconexión, bloqueo) con la última telemetría. El Engine trae ahora
           los totales exactos (por ejemplo, al recuperarse de una caída): se
           corrigen en la BD. El operario ya tuvo su RESUMEN.
        2. No está en la BD y CENTRAL no lo tramitó en esta ejecución: el
           riego empezó antes de que CENTRAL se reiniciara y terminó sin que lo
           adoptáramos. Se guarda y se manda el RESUMEN al operario.
        """
        req_id = d["req_id"]
        anterior = self.central.bd.obtener_riego(req_id)
        if anterior is not None:
            nuevo_vol = round(d["volumen_total_l"], 2)
            if nuevo_vol != anterior["volumen_total_l"]:
                self.central.bd.corregir_totales(req_id, nuevo_vol, d["duracion_s"])
                with est.lock:
                    est.agua_total += nuevo_vol - (anterior["volumen_total_l"] or 0)
                self.central.log(f"{est.ws_id}: estado final del riego {req_id[:8]} "
                                 f"recibido del Engine: {nuevo_vol} L en {d['duracion_s']} s")
            return
        with self.lock_procesadas:
            ya_tramitada = req_id in self.procesadas
        if ya_tramitada:
            return            # START cortado o caducado: ya se trató en su momento
        datos = {"req_id": req_id, "ws_id": est.ws_id, "fo_id": d.get("fo_id"),
                 "origen": d.get("origen") or "DESCONOCIDO", "inicio": None,
                 "volumen": d["volumen_total_l"], "segundos": d["duracion_s"]}
        self.central.log(f"{est.ws_id}: riego {req_id[:8]} terminado mientras CENTRAL "
                         f"no estaba: se guarda y se avisa al operario")
        self._cerrar_riego(datos, d["motivo"], d["volumen_total_l"], d["duracion_s"])

    # ----------------------------------- acciones de la máquina de estados
    def ejecutar(self, est, acciones, datos, motivo,
                 volumen_total_l=None, duracion_s=None):
        """Convierte las acciones que devuelve estados.py en mensajes Kafka.

        datos: copia del riego afectado (req_id, fo_id...), tomada antes
        del evento. motivo: texto para DENEGADA, STOP o RESUMEN.
        """
        ws_id = est.ws_id
        req_id = datos["req_id"] if datos else None
        fo_id = datos.get("fo_id") if datos else None

        for accion in acciones:
            if accion == e.ENVIAR_ACEPTADA:
                self._notificar(fo_id, m.aceptada(req_id, fo_id, ws_id))
            elif accion == e.ENVIAR_START:
                self._enviar_ws(ws_id, m.start(req_id, ws_id, fo_id, datos["duracion_s"],
                                               datos.get("origen")))
            elif accion == e.ARRANCAR_TIMER:
                self._arrancar_timer(est, req_id)
            elif accion == e.CANCELAR_TIMER:
                self._cancelar_timer(req_id)
            elif accion == e.ENVIAR_DENEGADA:
                self.central.log(f"{ws_id}: petición DENEGADA ({motivo})")
                self.central.auditar(fo_id or ws_id, au.RIEGO_DENEGADO, None,
                                     req_id=req_id, ws_id=ws_id, motivo=motivo)
                self._notificar(fo_id, m.denegada(req_id, fo_id, ws_id, motivo))
                self._avisar_ws_denegada(datos.get("origen") if datos else None,
                                         req_id, ws_id, motivo)
            elif accion == e.ENVIAR_STOP:
                self._enviar_ws(ws_id, m.stop(ws_id, motivo))
            elif accion == e.ENVIAR_BLOCK:
                self._enviar_ws(ws_id, m.block(ws_id))
            elif accion == e.ENVIAR_ACTIVATE:
                self._enviar_ws(ws_id, m.activate(ws_id))
            elif accion == e.ENVIAR_PARADA_CLIMA:
                self._enviar_ws(ws_id, m.parada_clima(ws_id))
            elif accion == e.ENVIAR_FIN_CLIMA:
                self._enviar_ws(ws_id, m.fin_clima(ws_id))
            elif accion == e.CERRAR_RIEGO:
                self._cerrar_riego(datos, motivo, volumen_total_l, duracion_s)

    def _cerrar_riego(self, datos, motivo, volumen_total_l, duracion_s):
        """Guarda el riego en BD y manda el RESUMEN al operario.

        Si lo cierra un FINISHED, los totales vienen del Engine. Si lo
        cierra CENTRAL (fuga, bloqueo, desconexión), usamos la última
        telemetría recibida.
        """
        if volumen_total_l is None:
            volumen_total_l = datos["volumen"]
        if duracion_s is None:
            duracion_s = datos["segundos"]
        volumen_total_l = round(volumen_total_l, 2)
        nuevo = self.central.bd.guardar_riego(
            datos["req_id"], datos["ws_id"], datos["fo_id"], datos["origen"],
            datos["inicio"], m.ahora(), duracion_s, volumen_total_l, motivo)
        est = self.central.red.get(datos["ws_id"])
        if nuevo and est is not None:
            with est.lock:
                est.agua_total += volumen_total_l     # agua suministrada (panel)
        self.central.log(f"{datos['ws_id']}: riego terminado ({motivo}), "
                         f"{volumen_total_l} L en {duracion_s} s")
        if nuevo:
            self.central.auditar(datos["ws_id"], au.RIEGO_FIN, est.ip if est else None,
                                 req_id=datos["req_id"], fo_id=datos["fo_id"],
                                 motivo=motivo, volumen_l=volumen_total_l,
                                 duracion_s=duracion_s)
        self._notificar(datos["fo_id"], m.resumen(
            datos["req_id"], datos["fo_id"], datos["ws_id"], motivo,
            volumen_total_l, duracion_s))

    # --------------------------------------------------- temporizadores
    def _arrancar_timer(self, est, req_id):
        t = threading.Timer(self.seg_reserva, self._fin_timer, args=(est, req_id))
        t.daemon = True
        with self.lock_timers:
            self.timers[req_id] = t
        t.start()

    def _cancelar_timer(self, req_id):
        with self.lock_timers:
            t = self.timers.pop(req_id, None)
        if t is not None:
            t.cancel()

    def _fin_timer(self, est, req_id):
        """Han pasado 5 s y no ha llegado STARTED.

        Si mientras tanto llegó el STARTED, timeout_reserva() no hace nada
        (comprueba el req_id y que siga reservada).
        """
        with self.lock_timers:
            self.timers.pop(req_id, None)
        self.central.aplicar(est, est.timeout_reserva, req_id,
                             motivo=f"{est.ws_id} no ha confirmado el inicio en "
                                    f"{self.seg_reserva:g} s")

    # ------------------------------------- órdenes del operador de CENTRAL
    # Punto 11 del enunciado: iniciar un riego, bloquear o activar, para una
    # WS o para todas. Las llama el panel web (WM_Central/panel_web.py).
    # "Todas" = un mensaje por estación (contrato).
    def iniciar_riego(self, ws_id, duracion_s) -> None:
        """Riego pedido desde CENTRAL: mismo camino que el de un operario,
        pero con origen "CENTRAL" y sin fo_id (no hay operario a quien avisar).
        """
        self.solicitar(str(uuid.uuid4()), ws_id, duracion_s, origen="CENTRAL")

    def iniciar_todas(self, duracion_s) -> None:
        # Las que no estén DISPONIBLE se deniegan y queda en el log por qué.
        for est in self.central.red.todas():
            self.iniciar_riego(est.ws_id, duracion_s)

    def bloquear_ws(self, ws_id, ip=None) -> bool:
        est = self.central.red.get(ws_id)
        if est is None:
            return False
        self.central.log(f"{ws_id}: bloqueada por CENTRAL (FUERA DE SERVICIO)")
        self.central.auditar("CENTRAL", au.BLOQUEO, ip, ws_id=ws_id)
        self.central.aplicar(est, est.bloquear, motivo="BLOQUEO")
        return True

    def activar_ws(self, ws_id, ip=None) -> bool:
        est = self.central.red.get(ws_id)
        if est is None:
            return False
        self.central.log(f"{ws_id}: activada por CENTRAL")
        self.central.auditar("CENTRAL", au.ACTIVACION, ip, ws_id=ws_id)
        self.central.aplicar(est, est.activar)
        return True

    def bloquear_todas(self, ip=None):
        for est in self.central.red.todas():     # un mensaje por estación
            self.bloquear_ws(est.ws_id, ip)

    def activar_todas(self, ip=None):
        for est in self.central.red.todas():
            self.activar_ws(est.ws_id, ip)
