"""
Registro de auditoría de CENTRAL (Release 2, D4).

El enunciado pide un log ESTRUCTURADO de todos los eventos con:
  - fecha y hora,
  - quién y desde dónde (IP de la WS, IP del operario FO...),
  - qué acción (autenticaciones correctas y fallidas, fugas, cambios de
    estado de la WS, bloqueos, errores...),
  - parámetros o descripción.

"Estructurado" quiere decir que cada evento tiene siempre los mismos campos
con nombre, no una frase libre: así se puede filtrar ("todas las AUTH_KO de
hoy", "todo lo que ha hecho FO-12") sin tener que interpretar texto.

Cada evento se guarda en dos sitios:
  1. La tabla "auditoria" de la BD de CENTRAL. API_Central la sirve en
     GET /auditoria (el Front y Postman la pueden consultar).
  2. Una línea JSON (formato "JSON Lines") en un fichero, opcional. Un
     fichero de solo añadir es lo habitual para auditoría: se puede copiar o
     revisar con cualquier herramienta aunque la BD no esté disponible.

Acciones que se registran (constantes de abajo):
  AUTH_OK / AUTH_KO        autenticación de una WS en CENTRAL (y su motivo)
  CIFRADO_ERROR / _OK      mensajes no comprensibles y su recuperación
  CLAVES_RESTAURADAS       restaurar claves desde el panel
  CAMBIO_ESTADO            cualquier cambio del estado visible de una WS
  FUGA / FUGA_REPARADA     avisos del Monitor
  BLOQUEO / ACTIVACION     órdenes del panel de CENTRAL
  PETICION_RIEGO           petición recibida (de un FO, la WS o CENTRAL)
  RIEGO_DENEGADO / RIEGO_FIN
  ALERTA_CLIMA / FIN_ALERTA_CLIMA / OPENWEATHER_ERROR (WM_W)
  ALTA_WS / BAJA_WS        avisos de WM_Registry
  DESCONEXION              socket del Monitor cerrado o sin ALIVE
  ACCESO_DENEGADO          petición a la API interna o al panel con clave mala
"""

from __future__ import annotations      # "str | None" en Python 3.9

import json
import threading
from datetime import datetime, timezone

AUTH_OK = "AUTH_OK"
AUTH_KO = "AUTH_KO"
CIFRADO_ERROR = "CIFRADO_ERROR"
CIFRADO_OK = "CIFRADO_OK"
CLAVES_RESTAURADAS = "CLAVES_RESTAURADAS"
CAMBIO_ESTADO = "CAMBIO_ESTADO"
FUGA = "FUGA"
FUGA_REPARADA = "FUGA_REPARADA"
BLOQUEO = "BLOQUEO"
ACTIVACION = "ACTIVACION"
PETICION_RIEGO = "PETICION_RIEGO"
RIEGO_DENEGADO = "RIEGO_DENEGADO"
RIEGO_FIN = "RIEGO_FIN"
ALERTA_CLIMA = "ALERTA_CLIMA"
FIN_ALERTA_CLIMA = "FIN_ALERTA_CLIMA"
OPENWEATHER_ERROR = "OPENWEATHER_ERROR"
ALTA_WS = "ALTA_WS"
BAJA_WS = "BAJA_WS"
DESCONEXION = "DESCONEXION"
ACCESO_DENEGADO = "ACCESO_DENEGADO"


class Auditoria:
    def __init__(self, bd, ruta_fichero: str | None = None):
        self.bd = bd
        self.ruta = ruta_fichero
        # El fichero lo escriben varios hilos: con el lock no se mezclan dos
        # líneas a medias.
        self.lock = threading.Lock()

    def registrar(self, quien: str, accion: str, ip: str | None = None,
                  **parametros) -> dict:
        """Apunta un evento. Ejemplo:
            auditoria.registrar("WS-04", AUTH_KO, ip="10.0.0.7",
                                motivo="TOKEN_CADUCADO", modo="AUTO")

        Nunca lanza excepciones: un fallo al auditar (disco lleno, BD
        bloqueada) no debe tirar el hilo que estaba atendiendo a una WS.
        Devuelve el evento (lo usan los tests).
        """
        evento = {
            # UTC con zona: CENTRAL (Railway) y los PCs del aula pueden tener
            # la hora en zonas distintas; así no hay duda de qué hora es.
            "fecha": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "quien": quien or "DESCONOCIDO",
            "ip": ip,
            "accion": accion,
            "parametros": parametros,
        }
        # default=str: cualquier valor que JSON no sepa escribir (una fecha,
        # por ejemplo) se guarda como texto en vez de dar error.
        params_json = json.dumps(parametros, ensure_ascii=False, default=str)
        try:
            self.bd.auditar(evento["fecha"], evento["quien"], ip, accion, params_json)
        except Exception:
            pass
        if self.ruta:
            try:
                linea = json.dumps(evento, ensure_ascii=False, default=str)
                with self.lock, open(self.ruta, "a", encoding="utf-8") as f:
                    f.write(linea + "\n")
            except OSError:
                pass
        return evento
