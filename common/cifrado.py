"""
Cifrado simétrico entre CENTRAL y las WS (Release 2).

Algoritmo: AES-256-GCM. Da dos cosas a la vez:
  - Confidencialidad: sin la clave no se puede leer el mensaje.
  - Integridad: al descifrar se comprueba una etiqueta de 16 bytes. Si la clave
    no es la misma en los dos extremos, o si alguien ha cambiado un solo bit,
    el descifrado falla. No devuelve basura: lanza un error. Así se detecta el
    caso de la guía "un cambio en una clave simétrica en solo uno de los extremos".

Formato de un texto cifrado:  base64( nonce (12 bytes) + datos cifrados + etiqueta )
  - nonce: número aleatorio distinto en cada mensaje. No es secreto, pero con
    la misma clave no se puede repetir; por eso se genera con os.urandom().
  - base64: así es texto normal. Cabe en un JSON de Kafka y en una trama de
    socket (el alfabeto base64 no contiene '#', que separa los campos, ni los
    bytes de control STX/ETX).

Datos autenticados (AAD): el ws_id y el contexto (el topic, o "socket") no se
cifran, pero entran en el cálculo de la etiqueta. Un mensaje de WS-04 no se
puede hacer pasar por uno de WS-05, ni uno de un topic por uno de otro.

Cada WS tiene su propia clave. La genera CENTRAL al autenticarla, así que no
hay ninguna clave escrita en el código.
"""

from __future__ import annotations      # "str | None" en Python 3.9

import base64
import json
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

VERSION = 1             # versión del sobre de Kafka
BYTES_CLAVE = 32        # 256 bits
BYTES_NONCE = 12        # tamaño recomendado para GCM

CTX_SOCKET = "socket"   # contexto de las tramas Monitor <-> CENTRAL


class ErrorCifrado(Exception):
    """El mensaje no se puede descifrar ("mensajes no comprensibles").

    NO hereda de ValueError a propósito: los bucles de Kafka ignoran los
    ValueError (JSON mal escrito), y este error hay que enseñarlo siempre.
    """


# ---------------------------------------------------------------------------
# Claves
# ---------------------------------------------------------------------------
def generar_clave() -> str:
    """Clave nueva y aleatoria de 256 bits, en base64 (44 caracteres)."""
    return base64.b64encode(os.urandom(BYTES_CLAVE)).decode("ascii")


def _cifrador(clave: str | None) -> AESGCM:
    if not clave:
        raise ErrorCifrado("no hay clave de cifrado")
    try:
        cruda = base64.b64decode(clave, validate=True)
    except (ValueError, TypeError):
        raise ErrorCifrado("la clave no está en base64") from None
    if len(cruda) != BYTES_CLAVE:
        raise ErrorCifrado(f"la clave tiene que ser de {BYTES_CLAVE} bytes")
    return AESGCM(cruda)


def _aad(ws_id: str, contexto: str) -> bytes:
    return f"{ws_id}#{contexto}".encode("utf-8")


# ---------------------------------------------------------------------------
# Textos (tramas de socket)
# ---------------------------------------------------------------------------
def cifrar(clave: str, texto: str, ws_id: str, contexto: str = CTX_SOCKET) -> str:
    """Cifra un texto. Cada llamada da un resultado distinto (nonce aleatorio)."""
    nonce = os.urandom(BYTES_NONCE)
    datos = _cifrador(clave).encrypt(nonce, texto.encode("utf-8"), _aad(ws_id, contexto))
    return base64.b64encode(nonce + datos).decode("ascii")


def descifrar(clave: str, cifrado: str, ws_id: str, contexto: str = CTX_SOCKET) -> str:
    """Descifra lo que produjo cifrar(). Lanza ErrorCifrado si no se puede."""
    cifrador = _cifrador(clave)
    try:
        crudo = base64.b64decode(cifrado, validate=True)
    except (ValueError, TypeError):
        raise ErrorCifrado("el mensaje no está en base64") from None
    nonce, datos = crudo[:BYTES_NONCE], crudo[BYTES_NONCE:]
    try:
        return cifrador.decrypt(nonce, datos, _aad(ws_id, contexto)).decode("utf-8")
    except (InvalidTag, ValueError):
        # InvalidTag: otra clave, mensaje alterado u otro ws_id o contexto.
        # ValueError: mensaje demasiado corto, o no es UTF-8.
        raise ErrorCifrado("mensaje no comprensible (clave distinta o mensaje "
                           "alterado)") from None


# ---------------------------------------------------------------------------
# Sobres (mensajes de Kafka)
# ---------------------------------------------------------------------------
def cerrar_sobre(clave: str, ws_id: str, topic: str, mensaje: dict) -> dict:
    """Mete un mensaje de common/mensajes.py en un sobre cifrado.

    El ws_id va también en claro (ya lo está en la key de Kafka): quien recibe
    lo necesita para saber con qué clave abrirlo.
    """
    texto = json.dumps(mensaje, ensure_ascii=False)
    return {"v": VERSION, "ws_id": ws_id, "datos": cifrar(clave, texto, ws_id, topic)}


def es_sobre(mensaje) -> bool:
    """True si es un sobre. En wm.requests conviven las peticiones de las WS
    (cifradas) y las de los FO (en claro): así se distinguen."""
    return isinstance(mensaje, dict) and "v" in mensaje and "datos" in mensaje


def abrir_sobre(clave: str, ws_id: str, topic: str, sobre) -> dict:
    """Abre un sobre y devuelve el mensaje original.

    ws_id: el de la key de Kafka (o el propio, si abre el Engine). Se pasa
    desde fuera, sin fiarse del que viene escrito dentro del sobre.
    Un mensaje en claro se rechaza: si se aceptara, un atacante se saltaría el
    cifrado simplemente no cifrando.
    """
    if not es_sobre(sobre):
        raise ErrorCifrado("mensaje sin cifrar")
    if sobre["v"] != VERSION:
        raise ErrorCifrado(f"versión de sobre desconocida: {sobre['v']}")
    if sobre.get("ws_id") != ws_id:
        raise ErrorCifrado("el ws_id del sobre no coincide con el del mensaje")
    texto = descifrar(clave, sobre["datos"], ws_id, topic)
    try:
        mensaje = json.loads(texto)
    except ValueError:
        raise ErrorCifrado("el contenido del sobre no es JSON") from None
    if not isinstance(mensaje, dict):
        raise ErrorCifrado("el contenido del sobre no es un mensaje")
    return mensaje
