"""
Máquina de estados de las WS (contrato, apartado 1). Lógica pura: no usa
red, ni Kafka, ni BD. Por eso se puede probar entera con tests.

Idea clave: NO guardamos "el estado" en una variable. Guardamos 4 banderas
independientes (las mismas que en la BD) y el estado que se pinta se
CALCULA con una prioridad fija:

    REVOCADA > DESCONECTADA > FUGA > BLOQUEADA > REGANDO > RESERVADA >
    ALERTA CLIMÁTICA > DISPONIBLE

(REVOCADA, BLOQUEADA y ALERTA CLIMÁTICA se pintan las tres como
FUERA_SERVICIO, naranja; detalle() dice cuál de ellas es.)

Así las combinaciones salen solas: una WS bloqueada que tiene una fuga y se
repara vuelve a naranja (sigue bloqueada), no a verde.

Release 2 añade dos banderas persistentes más:
  - revocada: CENTRAL ha restaurado (borrado) sus claves. Queda fuera de
    servicio hasta que el Monitor se autentique a mano (MANUAL). Va por
    ENCIMA de DESCONECTADA: tras revocar, el Monitor cierra su socket, pero
    la WS tiene que seguir viéndose fuera de servicio, no gris.
  - alerta_clima: WM_W avisa de helada o lluvia. Va por DEBAJO de REGANDO:
    el enunciado pide que el riego en curso termine con normalidad y que
    DESPUÉS la WS quede fuera de servicio. Es una bandera distinta de
    "bloqueada" a propósito: activar() (orden manual de CENTRAL) no debe
    quitar una alerta climática, y cancelar la alerta no debe desbloquear
    una WS que CENTRAL bloqueó a mano.

Cada función de evento (fuga(), bloquear()...) cambia las banderas y
DEVUELVE una lista de acciones que CENTRAL tiene que hacer (enviar un STOP,
cerrar el riego...). Esta clase no envía nada: solo decide.

Concurrencia: a una misma estación le llegan eventos desde varios hilos
(su socket, Kafka, el watchdog). Cada Estacion tiene su propio lock. Es un
RLock (reentrante): el mismo hilo puede cogerlo varias veces. Lo necesitamos
porque CENTRAL hace "comprobar y reservar" con el lock cogido y, dentro,
reservar() vuelve a cogerlo. Con un Lock normal, el hilo se bloquearía a sí mismo.
"""

# Permite escribir anotaciones como "str | None" en Python 3.9: con esta línea
# Python no evalúa las anotaciones al cargar el módulo (las guarda como texto).
# Sin ella, en 3.9 da "TypeError: unsupported operand type(s) for |".
# Tiene que ir antes que cualquier otro import.
from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

# Estados visibles (lo que se pinta en el panel y se publica en ESTADO_RED).
DESCONECTADA = "DESCONECTADA"
DISPONIBLE = "DISPONIBLE"
RESERVADA = "RESERVADA"
REGANDO = "REGANDO"
FUGA = "FUGA"
FUERA_SERVICIO = "FUERA_SERVICIO"

ORDEN_ESTADOS = [DISPONIBLE, REGANDO, RESERVADA, FUGA, FUERA_SERVICIO, DESCONECTADA]

# Acciones que pueden devolver los eventos. CENTRAL las ejecuta (D5).
ENVIAR_ACEPTADA = "ENVIAR_ACEPTADA"   # ACEPTADA al FO
ENVIAR_START = "ENVIAR_START"         # START al Engine
ARRANCAR_TIMER = "ARRANCAR_TIMER"     # 5 s para que llegue STARTED
CANCELAR_TIMER = "CANCELAR_TIMER"     # ha llegado STARTED (o ya no hace falta)
ENVIAR_DENEGADA = "ENVIAR_DENEGADA"   # DENEGADA al FO
ENVIAR_STOP = "ENVIAR_STOP"           # STOP al Engine
ENVIAR_BLOCK = "ENVIAR_BLOCK"         # BLOCK al Engine
ENVIAR_ACTIVATE = "ENVIAR_ACTIVATE"   # ACTIVATE al Engine
CERRAR_RIEGO = "CERRAR_RIEGO"         # guardar el riego en BD y RESUMEN al FO
ENVIAR_PARADA_CLIMA = "ENVIAR_PARADA_CLIMA"   # PARADA_CLIMA al Engine (R2)
ENVIAR_FIN_CLIMA = "ENVIAR_FIN_CLIMA"         # FIN_CLIMA al Engine (R2)

# Texto del error de cifrado (guía de corrección, apartado de seguridad).
def texto_no_comprensible(ws_id: str) -> str:
    return f"Imposible conectar con WS {ws_id}. Mensajes no comprensibles."


def _ahora_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Estacion:
    def __init__(self, ws_id, ubicacion, conectada=False, fuga=False,
                 bloqueada=False, regando=False, agua_total=0.0,
                 revocada=False, alerta_clima=False, registrada=True):
        self.ws_id = ws_id
        self.ubicacion = ubicacion
        # --- banderas persistentes (también en la BD) ---
        self.conectada = bool(conectada)
        self.fuga = bool(fuga)
        self.bloqueada = bool(bloqueada)
        self.regando = bool(regando)
        self.revocada = bool(revocada)          # R2: claves restauradas
        self.alerta_clima = bool(alerta_clima)  # R2: helada o lluvia (WM_W)
        self.registrada = bool(registrada)      # R2: False tras la baja en Registry
        # --- solo en memoria ---
        self.reservada = False
        self.req_actual = None       # req_id del riego reservado o en curso
        self.fo_actual = None        # operario que lo pidió (None si origen WS)
        self.origen = None           # "FO", "WS" o "CENTRAL"
        self.duracion_s = 0          # duración pedida
        self.inicio = None           # ISO 8601 de cuando se abrió la válvula
        self.caudal = 0.0            # L/min (última telemetría)
        self.volumen = 0.0           # L acumulados (última telemetría)
        self.segundos = 0            # segundos regando (última telemetría)
        self.ultimo_alive = 0.0      # time.monotonic() del último ALIVE
        # Litros de todos los riegos terminados (se carga de la BD al arrancar
        # y CENTRAL lo suma al cerrar cada riego). Es la "cantidad de agua
        # suministrada" que pide la guía en el panel.
        self.agua_total = float(agua_total or 0)
        # --- Release 2, solo en memoria ---
        self.ip = None               # IP del PC de la WS (la manda el Monitor en el AUTH)
        self.token_exp = None        # caducidad (epoch) del token del último AUTH
        self.error_cifrado = False   # True: "mensajes no comprensibles"
        self.ultimo_latido = None    # time.monotonic() del último LATIDO del Engine
        self.clima = None            # último dato de WM_W: {ciudad, temp, lluvia...}
        self.lock = threading.RLock()

    # ------------------------------------------------------------ consultas
    def estado_visible(self) -> str:
        with self.lock:
            if self.revocada:
                return FUERA_SERVICIO
            if not self.conectada:
                return DESCONECTADA
            if self.fuga:
                return FUGA
            if self.bloqueada:
                return FUERA_SERVICIO
            if self.regando:
                return REGANDO
            if self.reservada:
                return RESERVADA
            if self.alerta_clima:
                return FUERA_SERVICIO
            return DISPONIBLE

    def detalle(self) -> str:
        """Por qué está así (texto para el panel, el Front y la API).

        Sobre todo distingue los tres motivos de FUERA_SERVICIO, que se
        pintan igual (naranja) pero se arreglan de forma distinta.
        """
        with self.lock:
            partes = []
            if not self.registrada:
                partes.append("Dada de baja en WM_Registry")
            if self.revocada:
                partes.append("Claves restauradas: falta autenticación MANUAL desde el Monitor")
            if self.error_cifrado:
                partes.append(texto_no_comprensible(self.ws_id))
            if self.bloqueada:
                partes.append("Bloqueada por CENTRAL")
            if self.alerta_clima:
                ciudad = (self.clima or {}).get("ciudad")
                sitio = f" en {ciudad}" if ciudad else ""
                if self.regando:
                    partes.append(f"Alerta climática{sitio}: fuera de servicio al acabar el riego")
                else:
                    partes.append(f"Alerta climática{sitio}")
            return " · ".join(partes)

    def puede_regar(self) -> tuple[bool, str]:
        """Solo una WS DISPONIBLE acepta un riego. Si no, dice por qué."""
        with self.lock:
            if not self.registrada:
                return False, f"{self.ws_id} dada de baja"
            if self.revocada:
                return False, f"{self.ws_id} FUERA DE SERVICIO (claves restauradas)"
            if not self.conectada:
                return False, f"{self.ws_id} DESCONECTADA"
            if self.fuga:
                return False, f"{self.ws_id} en FUGA"
            if self.bloqueada:
                return False, f"{self.ws_id} FUERA DE SERVICIO"
            if self.regando:
                return False, f"{self.ws_id} ya está regando"
            if self.reservada:
                return False, f"{self.ws_id} reservada por otra petición"
            if self.alerta_clima:
                return False, f"{self.ws_id} FUERA DE SERVICIO por alerta climática"
            if self.error_cifrado:
                # Si CENTRAL y el Engine no se entienden, el START no llegaría.
                return False, texto_no_comprensible(self.ws_id)
            return True, ""

    def flags(self) -> dict:
        """Las banderas, tal como se guardan en la BD."""
        with self.lock:
            return {"conectada": self.conectada, "fuga": self.fuga,
                    "bloqueada": self.bloqueada, "regando": self.regando,
                    "revocada": self.revocada, "alerta_clima": self.alerta_clima}

    def datos_riego(self) -> dict | None:
        """Copia de los datos del riego actual (o None si no hay).

        CENTRAL la toma ANTES de un evento que cierra el riego (fuga,
        bloqueo...), porque el evento borra estos datos y luego hacen falta
        para guardar el riego y mandar el RESUMEN.
        """
        with self.lock:
            if self.req_actual is None:
                return None
            return {"req_id": self.req_actual, "ws_id": self.ws_id,
                    "fo_id": self.fo_actual, "origen": self.origen,
                    "duracion_s": self.duracion_s, "inicio": self.inicio,
                    "caudal": self.caudal, "volumen": self.volumen,
                    "segundos": self.segundos}

    def _limpiar_riego(self):
        """Olvida el riego actual (reserva o riego en curso)."""
        self.reservada = False
        self.regando = False
        self.req_actual = None
        self.fo_actual = None
        self.origen = None
        self.duracion_s = 0
        self.inicio = None
        self.caudal = 0.0
        self.volumen = 0.0
        self.segundos = 0

    def _cortar(self) -> list:
        """Acciones para cortar lo que hubiera en marcha, y lo olvida.

        - Si regaba: parar el Engine y cerrar el riego (BD + RESUMEN).
        - Si estaba reservada (START enviado, sin STARTED): parar el Engine
          por si llega a arrancar, cancelar el temporizador y DENEGADA al FO.
        """
        if self.regando:
            acciones = [ENVIAR_STOP, CERRAR_RIEGO]
        elif self.reservada:
            acciones = [CANCELAR_TIMER, ENVIAR_STOP, ENVIAR_DENEGADA]
        else:
            acciones = []
        self._limpiar_riego()
        return acciones

    # --------------------------------------------- eventos (desde el socket)
    def autenticada(self, manual: bool = False) -> list:
        """El Monitor se ha autenticado (AUTH): DESCONECTADA -> DISPONIBLE.

        Si estaba bloqueada en BD, la bandera sigue puesta y se verá
        FUERA_SERVICIO. La fuga se pone a 0: es una sesión nueva del Monitor
        y, si el Engine sigue mal, el Monitor volverá a mandar LEAK.

        Si hay un riego ADOPTADO (ver adoptar_riego) se conserva: el Engine
        sigue regando y su FINISHED lo cerrará. Cualquier otro riego ya lo
        habría cortado desconectar(), así que no queda nada que limpiar.
        """
        with self.lock:
            self.conectada = True
            self.fuga = False
            self.error_cifrado = False      # clave recién entregada: aún no hay error
            if manual:
                # La autenticación MANUAL es lo único que saca a una WS del
                # estado "claves restauradas" (quien llama ya lo ha comprobado).
                self.revocada = False
            if not self.regando:
                self._limpiar_riego()
            self.ultimo_alive = time.monotonic()
            return []

    def alive(self) -> list:
        with self.lock:
            self.ultimo_alive = time.monotonic()
            return []

    def fuga_detectada(self) -> list:
        """LEAK del Monitor. Si regaba, se corta el riego.

        (En el plan se llama fuga(), pero ese nombre ya lo usa la bandera
        self.fuga: un método y un atributo no pueden llamarse igual.)
        """
        with self.lock:
            self.fuga = True
            return self._cortar()

    def reparada(self) -> list:
        """RECOVERED del Monitor: FUGA -> DISPONIBLE (o naranja si bloqueada)."""
        with self.lock:
            self.fuga = False
            return []

    def desconectar(self) -> list:
        """Socket cerrado o 5 s sin ALIVE. Si regaba, se cierra el riego."""
        with self.lock:
            if not self.conectada:
                return []                 # ya estaba desconectada
            self.conectada = False
            return self._cortar()

    # --------------------------------------- eventos (peticiones y Kafka)
    def reservar(self, req_id, fo_id, origen="FO", duracion_s=0) -> list:
        """Petición válida: DISPONIBLE -> RESERVADA.

        Comprueba puede_regar() dentro del lock: así, si dos operarios piden
        la misma WS a la vez, solo uno la reserva. Al otro le devuelve
        ENVIAR_DENEGADA (el motivo lo da puede_regar()).
        """
        with self.lock:
            ok, _ = self.puede_regar()
            if not ok:
                return [ENVIAR_DENEGADA]
            self.reservada = True
            self.req_actual = req_id
            self.fo_actual = fo_id
            self.origen = origen
            self.duracion_s = duracion_s
            return [ENVIAR_ACEPTADA, ENVIAR_START, ARRANCAR_TIMER]

    def valvula_abierta(self, req_id) -> list:
        """STARTED del Engine: RESERVADA -> REGANDO."""
        with self.lock:
            if self.reservada and req_id == self.req_actual:
                self.reservada = False
                self.regando = True
                self.inicio = _ahora_iso()
                return [CANCELAR_TIMER]
            if self.regando and req_id == self.req_actual:
                return []                 # STARTED repetido: ya lo sabíamos
            # STARTED de un riego que CENTRAL ya no espera (la reserva caducó,
            # o se cortó por fuga/bloqueo): el Engine no debería estar regando.
            return [ENVIAR_STOP]

    def telemetria(self, req_id, caudal, volumen, segundos) -> bool:
        """Guarda la telemetría. Devuelve False si no es del riego actual."""
        with self.lock:
            if not self.regando or req_id != self.req_actual:
                return False
            self.caudal = caudal
            self.volumen = volumen
            self.segundos = segundos
            return True

    def fin_riego(self, req_id) -> list:
        """FINISHED del Engine: REGANDO -> DISPONIBLE.

        Si ese riego ya no es el actual (CENTRAL ya lo cerró por fuga,
        bloqueo o desconexión), no se hace nada: así el RESUMEN no se manda
        dos veces.
        """
        with self.lock:
            if not self.regando or req_id != self.req_actual:
                return []
            self._limpiar_riego()
            return [CERRAR_RIEGO]

    def adoptar_riego(self, req_id, fo_id, origen, caudal=0.0, volumen=0.0,
                      segundos=0) -> bool:
        """Riego en marcha que CENTRAL no conocía -> REGANDO.

        Pasa cuando CENTRAL se cae y se reinicia mientras una WS riega: el
        Engine sigue (la guía lo exige) y manda TELEMETRIA de un req_id que la
        CENTRAL nueva no tiene en memoria. En vez de ignorarla, CENTRAL
        "adopta" el riego: lo pinta como REGANDO y, al llegar el FINISHED, lo
        guarda y manda el RESUMEN al operario. Así no se pierde el riego.

        Solo si la estación no tiene ya otro riego o reserva. Devuelve True si
        lo ha adoptado. Quien llama comprueba antes que el riego no esté ya
        cerrado en BD (si no, una telemetría atrasada lo resucitaría).
        """
        with self.lock:
            if self.regando or self.reservada:
                return False
            self.regando = True
            self.req_actual = req_id
            self.fo_actual = fo_id
            self.origen = origen or "DESCONOCIDO"
            self.inicio = None             # no sabemos cuándo empezó
            self.caudal = caudal
            self.volumen = volumen
            self.segundos = segundos
            return True

    def timeout_reserva(self, req_id) -> list:
        """Pasan 5 s sin STARTED: RESERVADA -> DISPONIBLE y DENEGADA al FO."""
        with self.lock:
            if not self.reservada or req_id != self.req_actual:
                return []                 # ya llegó STARTED (o se canceló)
            self._limpiar_riego()
            return [ENVIAR_DENEGADA]

    def start_rechazado(self, req_id) -> list:
        """START_REJECTED del Engine: RESERVADA -> DISPONIBLE y DENEGADA."""
        with self.lock:
            if not self.reservada or req_id != self.req_actual:
                return []
            self._limpiar_riego()
            return [CANCELAR_TIMER, ENVIAR_DENEGADA]

    # ------------------------------------------------ Release 2: claves y clima
    def revocar(self) -> list:
        """Restaurar claves (D3): la WS queda FUERA DE SERVICIO y lo que
        hubiera en marcha se corta (STOP + RESUMEN, o DENEGADA si solo estaba
        reservada). Quien llama manda esas órdenes ANTES de borrar la clave:
        después ya no se podrían cifrar."""
        with self.lock:
            self.revocada = True
            self.error_cifrado = False      # ya no hay clave con la que fallar
            return self._cortar()

    def iniciar_alerta_clima(self) -> list:
        """WM_W avisa de helada o lluvia (D5). El riego en curso NO se corta:
        termina solo y entonces la WS queda fuera de servicio (por la
        prioridad de estado_visible). Al Engine se le avisa con PARADA_CLIMA."""
        with self.lock:
            if self.alerta_clima:
                return []                   # ya estaba en alerta: no se repite
            self.alerta_clima = True
            return [ENVIAR_PARADA_CLIMA]

    def cancelar_alerta_clima(self) -> list:
        """El clima vuelve a ser bueno: la WS se restaura (FIN_CLIMA).
        Si además estaba bloqueada a mano, sigue bloqueada."""
        with self.lock:
            if not self.alerta_clima:
                return []
            self.alerta_clima = False
            return [ENVIAR_FIN_CLIMA]

    def baja(self) -> list:
        """WM_Registry ha dado de baja la WS: se corta lo que hubiera."""
        with self.lock:
            self.registrada = False
            return self._cortar()

    def alta(self, ubicacion: str) -> list:
        """WM_Registry ha dado de alta (o de nuevo) la WS."""
        with self.lock:
            self.registrada = True
            self.ubicacion = ubicacion
            return []

    # ------------------------------------------- órdenes del operador de CENTRAL
    def bloquear(self) -> list:
        """-> FUERA_SERVICIO. Se avisa al Engine y se corta el riego si lo hay."""
        with self.lock:
            self.bloqueada = True
            return [ENVIAR_BLOCK] + self._cortar()

    def activar(self) -> list:
        """FUERA_SERVICIO -> DISPONIBLE."""
        with self.lock:
            if not self.bloqueada:
                return []
            self.bloqueada = False
            return [ENVIAR_ACTIVATE]


class Red:
    """Todas las estaciones: diccionario ws_id -> Estacion.

    Se carga con la lista de dicts que devuelve BD.listar_estaciones(), así
    este módulo no necesita importar la BD. El diccionario tiene su propio
    lock porque los hilos de los sockets pueden añadir estaciones nuevas
    mientras otro hilo lo recorre.
    """

    def __init__(self, filas_bd: list[dict] = ()):
        self.lock = threading.Lock()
        self.estaciones: dict[str, Estacion] = {}
        for f in filas_bd:
            self.estaciones[f["ws_id"]] = Estacion(
                f["ws_id"], f["ubicacion"], f["conectada"], f["fuga"],
                f["bloqueada"], f["regando"], f.get("agua_total", 0.0),
                f.get("revocada", 0), f.get("alerta_clima", 0), f.get("registrada", 1))

    def get(self, ws_id) -> Estacion | None:
        with self.lock:
            return self.estaciones.get(ws_id)

    def agregar(self, ws_id, ubicacion) -> Estacion:
        """Devuelve la estación, creándola si no existía."""
        with self.lock:
            if ws_id not in self.estaciones:
                self.estaciones[ws_id] = Estacion(ws_id, ubicacion)
            return self.estaciones[ws_id]

    def todas(self) -> list[Estacion]:
        """Copia de la lista, ordenada por ID, para recorrerla sin el lock."""
        with self.lock:
            return [self.estaciones[k] for k in sorted(self.estaciones)]

    def resumen(self) -> dict:
        """Cuántas estaciones hay en cada estado."""
        cuenta = {e: 0 for e in ORDEN_ESTADOS}
        for est in self.todas():
            cuenta[est.estado_visible()] += 1
        return cuenta

    def lista_estado(self) -> list[dict]:
        """Lista para el mensaje ESTADO_RED: [{ws_id, ubicacion, estado}]."""
        return [{"ws_id": e.ws_id, "ubicacion": e.ubicacion,
                 "estado": e.estado_visible()} for e in self.todas()]
