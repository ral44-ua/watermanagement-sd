"""
Token caducable de las WS (Release 2).

WM_Registry lo crea al dar de alta una WS y CENTRAL lo comprueba en el AUTH.

Formato:  base64url(datos) + "." + base64url(firma)
  - datos: JSON {"ws_id", "iat", "exp"}. iat = cuándo se emitió, exp = cuándo
    caduca (segundos desde 1970, UTC).
  - firma: HMAC-SHA256 de la parte de los datos, con un secreto que solo
    conocen Registry y CENTRAL.

Los datos NO van cifrados, solo firmados: cualquiera puede leerlos, pero si
cambia algo (otro ws_id, más caducidad) la firma deja de cuadrar. El token
entero sí es secreto (quien lo tenga puede autenticarse), por eso viaja
siempre por canales TLS.

Ventaja: CENTRAL lo verifica sola, sin llamar a Registry. Si Registry se cae,
las WS ya registradas se pueden seguir autenticando.

El secreto llega por parámetro (en el despliegue, variable WM_TOKEN_SECRET).
La caducidad la comprueba CENTRAL con su reloj y la pone Registry con el suyo
(los dos en Railway): no influye la hora de los PCs del aula.
"""

from __future__ import annotations      # "float | None" en Python 3.9

import base64
import hashlib
import hmac
import json
import time

MIN_SECRETO = 32        # caracteres


class TokenInvalido(Exception):
    """Token mal formado, con firma incorrecta o de otra WS."""


class TokenCaducado(Exception):
    """Token auténtico, pero ya ha pasado su fecha de caducidad."""


def _codificar(datos: bytes) -> str:
    """base64 con el alfabeto para URL, sin los '=' de relleno."""
    return base64.urlsafe_b64encode(datos).rstrip(b"=").decode("ascii")


def _descodificar(texto: str) -> bytes:
    return base64.urlsafe_b64decode(texto + "=" * (-len(texto) % 4))


def _firmar(parte_datos: str, secreto: str) -> str:
    # Mejor no arrancar que funcionar con un secreto vacío o adivinable: con
    # él, cualquiera podría fabricar tokens válidos.
    if not secreto or len(secreto) < MIN_SECRETO:
        raise ValueError(f"WM_TOKEN_SECRET tiene que tener al menos {MIN_SECRETO} caracteres")
    firma = hmac.new(secreto.encode("utf-8"), parte_datos.encode("utf-8"), hashlib.sha256)
    return _codificar(firma.digest())


def crear_token(ws_id: str, secreto: str, duracion_s: float,
                ahora: float | None = None) -> str:
    """Token de ws_id válido durante duracion_s segundos.

    iat y exp llevan milisegundos: CENTRAL rechaza los tokens emitidos antes
    de la baja de una WS, y una baja y un alta pueden ir en el mismo segundo.
    ahora: solo para los tests.
    """
    ahora = time.time() if ahora is None else ahora
    datos = {"ws_id": ws_id, "iat": round(ahora, 3), "exp": round(ahora + duracion_s, 3)}
    parte = _codificar(json.dumps(datos).encode("utf-8"))
    return f"{parte}.{_firmar(parte, secreto)}"


def verificar_token(token: str, secreto: str, ws_id: str,
                    ahora: float | None = None) -> dict:
    """Comprueba el token y devuelve sus datos {"ws_id", "iat", "exp"}.

    Lanza TokenInvalido o TokenCaducado. La firma se comprueba ANTES de mirar
    el contenido: hasta entonces no nos fiamos de nada de lo que dice.
    """
    ahora = time.time() if ahora is None else ahora
    parte, _, firma = token.partition(".")
    esperada = _firmar(parte, secreto)
    # compare_digest tarda lo mismo acierte o no: con == un atacante podría
    # ir adivinando la firma midiendo el tiempo de respuesta. Con bytes, porque
    # con str solo admite ASCII y un token raro haría saltar un TypeError.
    if not hmac.compare_digest(esperada.encode("utf-8"), firma.encode("utf-8")):
        raise TokenInvalido("firma incorrecta")
    try:
        datos = json.loads(_descodificar(parte))
        de_quien, exp = datos["ws_id"], float(datos["exp"])
        float(datos["iat"])
    except (ValueError, KeyError, TypeError):
        raise TokenInvalido("contenido mal formado") from None
    if de_quien != ws_id:
        raise TokenInvalido(f"el token es de {de_quien}, no de {ws_id}")
    if ahora >= exp:
        raise TokenCaducado(f"el token de {ws_id} ha caducado")
    return datos
