"""Tests del token caducable de las WS."""
import base64
import json

import pytest

from common import credenciales as cr

SECRETO = "secreto-solo-para-los-tests-0123456789"


def test_token_valido():
    token = cr.crear_token("WS-04", SECRETO, 60, ahora=1000)
    assert cr.verificar_token(token, SECRETO, "WS-04", ahora=1059.9) == {
        "ws_id": "WS-04", "iat": 1000, "exp": 1060}


def test_token_con_la_hora_real():
    assert cr.verificar_token(cr.crear_token("WS-04", SECRETO, 60), SECRETO, "WS-04")


def test_cabe_en_una_trama_de_socket():
    token = cr.crear_token("WS-04", SECRETO, 60)
    assert "#" not in token and token.isascii() and token.isprintable()


def test_caducado_justo_al_llegar_la_hora():
    token = cr.crear_token("WS-04", SECRETO, 60, ahora=1000)
    for ahora in (1060, 5000):
        with pytest.raises(cr.TokenCaducado):
            cr.verificar_token(token, SECRETO, "WS-04", ahora=ahora)


def test_de_otra_ws():
    token = cr.crear_token("WS-04", SECRETO, 60)
    with pytest.raises(cr.TokenInvalido):
        cr.verificar_token(token, SECRETO, "WS-05")


def test_firmado_con_otro_secreto():
    token = cr.crear_token("WS-04", "otro-secreto-distinto-0123456789-abc", 60)
    with pytest.raises(cr.TokenInvalido):
        cr.verificar_token(token, SECRETO, "WS-04")


@pytest.mark.parametrize("cambio", [{"ws_id": "WS-05"}, {"exp": 9999999999}])
def test_datos_cambiados_con_la_firma_vieja(cambio):
    parte, firma = cr.crear_token("WS-04", SECRETO, 60).split(".")
    datos = json.loads(base64.urlsafe_b64decode(parte + "=" * (-len(parte) % 4)))
    datos.update(cambio)
    nueva = base64.urlsafe_b64encode(json.dumps(datos).encode()).decode().rstrip("=")
    with pytest.raises(cr.TokenInvalido):
        cr.verificar_token(f"{nueva}.{firma}", SECRETO, datos["ws_id"])


@pytest.mark.parametrize("malo", ["", ".", "abc", "abc.def", "ñ.ñ", "a.b.c"])
def test_token_basura(malo):
    with pytest.raises(cr.TokenInvalido):
        cr.verificar_token(malo, SECRETO, "WS-04")


@pytest.mark.parametrize("datos", [b"no es json", b"[]", b"{}", b"\xff",
                                   b'{"ws_id":"WS-04","iat":1,"exp":"x"}'])
def test_bien_firmado_pero_mal_formado(datos):
    parte = cr._codificar(datos)
    with pytest.raises(cr.TokenInvalido):
        cr.verificar_token(f"{parte}.{cr._firmar(parte, SECRETO)}", SECRETO, "WS-04")


@pytest.mark.parametrize("secreto", ["", None, "corto"])
def test_secreto_debil_no_se_acepta(secreto):
    with pytest.raises(ValueError):
        cr.crear_token("WS-04", secreto, 60)
    with pytest.raises(ValueError):
        cr.verificar_token("a.b", secreto, "WS-04")
