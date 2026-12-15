"""
Claves de cifrado de las WS (Release 2, D1 y D3).

Cada WS tiene su propia clave AES-256 (common/cifrado.py). La genera CENTRAL
la primera vez que la WS se autentica y se la devuelve al Monitor en el
OK#AUTH. Con ella van cifrados:
  - las tramas del socket Monitor <-> CENTRAL (C#<...>),
  - los mensajes de Kafka entre CENTRAL y el Engine.

Dónde se guardan:
  - En memoria (diccionario ws_id -> clave), que es lo que se usa siempre.
  - En la BD (columna estaciones.clave_cifrada), para que sobrevivan a un
    reinicio de CENTRAL. Si no se guardaran, al reiniciar CENTRAL no podría
    descifrar la telemetría de una WS que sigue regando hasta que su Monitor
    se volviera a autenticar.

En la BD NO van en claro: se cifran con la "clave maestra" de CENTRAL, que
llega por la variable de entorno WM_CLAVE_MAESTRA (nunca en el repositorio).
Así, quien se lleve el fichero .db no puede leer las claves de las WS.

Restaurar claves (D3) = borrar la clave de una WS de memoria y de la BD.
La siguiente autenticación MANUAL de esa WS genera una clave nueva.
"""

from __future__ import annotations      # "str | None" en Python 3.9

import threading

from common.cifrado import ErrorCifrado, _cifrador, cifrar, descifrar, generar_clave

# Contexto (dato autenticado) con el que se cifra cada clave en la BD: una
# clave guardada para WS-04 no se puede copiar a la fila de WS-05.
CTX_BD = "bd"


def clave_maestra_valida(clave: str | None) -> bool:
    """True si la clave maestra es base64 de 32 bytes (lo que pide AES-256)."""
    try:
        _cifrador(clave)        # lanza ErrorCifrado si no vale
        return True
    except ErrorCifrado:
        return False


class AlmacenClaves:
    def __init__(self, bd, clave_maestra: str | None, log=print):
        self.bd = bd
        self.log = log
        if clave_maestra_valida(clave_maestra):
            self.maestra = clave_maestra
            self.persistente = True
        else:
            # Sin clave maestra se puede trabajar (en local, para probar),
            # pero las claves de las WS NO se guardan en la BD: tras reiniciar
            # CENTRAL, cada WS recibe una clave nueva al volver a autenticarse.
            self.maestra = None
            self.persistente = False
            if clave_maestra:
                log("AVISO: WM_CLAVE_MAESTRA no es base64 de 32 bytes: se ignora")
            log("AVISO: sin WM_CLAVE_MAESTRA las claves de las WS no sobreviven "
                "a un reinicio de CENTRAL")
        self.claves: dict[str, str] = {}
        self.lock = threading.Lock()
        self._cargar()

    def _cargar(self) -> None:
        """Lee de la BD las claves guardadas y las descifra con la maestra."""
        if not self.persistente:
            return
        for ws_id, guardada in self.bd.claves_guardadas():
            try:
                self.claves[ws_id] = descifrar(self.maestra, guardada, ws_id, CTX_BD)
            except ErrorCifrado:
                # Se cambió la clave maestra: esa clave ya no se puede leer.
                # La WS recibirá una nueva en su próxima autenticación.
                self.log(f"AVISO: la clave guardada de {ws_id} no se puede descifrar "
                         f"(¿ha cambiado WM_CLAVE_MAESTRA?): se descarta")
                self.bd.guardar_clave(ws_id, None)

    # --------------------------------------------------------------- uso
    def get(self, ws_id: str) -> str | None:
        with self.lock:
            return self.claves.get(ws_id)

    def obtener_o_crear(self, ws_id: str) -> str:
        """La clave de la WS. Si no tiene (primera vez o tras restaurar), crea
        una. Un AUTH normal devuelve siempre la misma: si cambiara en cada
        reconexión, el Engine dejaría de entenderse con CENTRAL hasta recibir
        la nueva del Monitor."""
        with self.lock:
            clave = self.claves.get(ws_id)
            if clave is None:
                clave = generar_clave()
                self.claves[ws_id] = clave
                if self.persistente:
                    self.bd.guardar_clave(ws_id, cifrar(self.maestra, clave, ws_id, CTX_BD))
            return clave

    def borrar(self, ws_id: str) -> bool:
        """Restaurar claves: la clave desaparece. Devuelve True si había una."""
        with self.lock:
            habia = self.claves.pop(ws_id, None) is not None
        self.bd.guardar_clave(ws_id, None)
        return habia
