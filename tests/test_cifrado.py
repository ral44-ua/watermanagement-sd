"""Tests del cifrado simétrico entre CENTRAL y las WS."""
import base64
import json

import pytest

from common import cifrado as c
from common import mensajes as m

TOPIC = m.T_COMMANDS


@pytest.fixture
def clave():
    return c.generar_clave()


# ------------------------------------------------------------------- claves
def test_claves_distintas_de_256_bits():
    claves = {c.generar_clave() for _ in range(50)}
    assert len(claves) == 50
    assert all(len(base64.b64decode(k)) == 32 for k in claves)


@pytest.mark.parametrize("mala", [None, "", "no es base64!", "ñ", "YWJj", 5])
def test_clave_no_valida(mala):
    with pytest.raises(c.ErrorCifrado):
        c.cifrar(mala, "hola", "WS-04")


def test_error_no_es_valueerror():
    # Los bucles de Kafka ignoran ValueError; este error hay que enseñarlo.
    assert not issubclass(c.ErrorCifrado, ValueError)


# ------------------------------------------------------------------- textos
@pytest.mark.parametrize("texto", ["ALIVE#WS-04", "LEAK#WS-04#Avería ñ€", ""])
def test_ida_y_vuelta(clave, texto):
    assert c.descifrar(clave, c.cifrar(clave, texto, "WS-04"), "WS-04") == texto


def test_cabe_en_una_trama_de_socket(clave):
    cifrado = c.cifrar(clave, "LEAK#WS-04#Engine KO", "WS-04")
    assert "#" not in cifrado and cifrado.isascii() and cifrado.isprintable()


def test_mismo_texto_distinto_cifrado(clave):
    assert c.cifrar(clave, "hola", "WS-04") != c.cifrar(clave, "hola", "WS-04")


def test_no_se_ve_el_texto(clave):
    assert b"ALIVE" not in base64.b64decode(c.cifrar(clave, "ALIVE#WS-04", "WS-04"))


def test_otra_clave_no_descifra(clave):
    cifrado = c.cifrar(clave, "hola", "WS-04")
    with pytest.raises(c.ErrorCifrado):
        c.descifrar(c.generar_clave(), cifrado, "WS-04")
    # Al volver la clave buena, se vuelve a entender (la guía lo exige).
    assert c.descifrar(clave, cifrado, "WS-04") == "hola"


def test_detecta_cualquier_byte_alterado(clave):
    crudo = base64.b64decode(c.cifrar(clave, "ALIVE", "WS-04"))
    for i in range(len(crudo)):
        malo = bytearray(crudo)
        malo[i] ^= 1
        with pytest.raises(c.ErrorCifrado):
            c.descifrar(clave, base64.b64encode(bytes(malo)).decode(), "WS-04")


def test_no_vale_para_otra_ws_ni_otro_contexto(clave):
    cifrado = c.cifrar(clave, "hola", "WS-04", TOPIC)
    for ws_id, contexto in (("WS-05", TOPIC), ("WS-04", m.T_TELEMETRY)):
        with pytest.raises(c.ErrorCifrado):
            c.descifrar(clave, cifrado, ws_id, contexto)


@pytest.mark.parametrize("malo", ["", "AAAA", "no base64!", "ñ", None, 7, "A" * 40])
def test_mensaje_basura(clave, malo):
    with pytest.raises(c.ErrorCifrado):
        c.descifrar(clave, malo, "WS-04")


# ------------------------------------------------------------------- sobres
def test_sobre_ida_y_vuelta_por_json(clave):
    orden = m.start("req-1", "WS-04", "FO-12", 30, "FO")
    sobre = c.cerrar_sobre(clave, "WS-04", TOPIC, orden)
    por_kafka = json.loads(json.dumps(sobre, ensure_ascii=False))
    assert c.abrir_sobre(clave, "WS-04", TOPIC, por_kafka) == orden
    assert "START" not in json.dumps(sobre) and "FO-12" not in json.dumps(sobre)


def test_distingue_sobre_de_mensaje_en_claro(clave):
    assert c.es_sobre(c.cerrar_sobre(clave, "WS-04", TOPIC, {"tipo": "X"}))
    assert not c.es_sobre(m.solicitud_riego("r", "FO", "FO-12", "WS-04", 30))
    assert not c.es_sobre(None) and not c.es_sobre([1, 2])


def test_sobre_en_claro_rechazado(clave):
    with pytest.raises(c.ErrorCifrado):
        c.abrir_sobre(clave, "WS-04", TOPIC, m.block("WS-04"))


def test_sobre_de_otra_ws_o_version(clave):
    sobre = c.cerrar_sobre(clave, "WS-04", TOPIC, {"tipo": "X"})
    with pytest.raises(c.ErrorCifrado):
        c.abrir_sobre(clave, "WS-05", TOPIC, sobre)
    with pytest.raises(c.ErrorCifrado):      # ws_id en claro cambiado a mano
        c.abrir_sobre(clave, "WS-05", TOPIC, dict(sobre, ws_id="WS-05"))
    with pytest.raises(c.ErrorCifrado):
        c.abrir_sobre(clave, "WS-04", TOPIC, dict(sobre, v=2))


@pytest.mark.parametrize("contenido", ["esto no es json", "[1, 2]", "null"])
def test_sobre_con_contenido_que_no_es_un_mensaje(clave, contenido):
    sobre = {"v": 1, "ws_id": "WS-04", "datos": c.cifrar(clave, contenido, "WS-04", TOPIC)}
    with pytest.raises(c.ErrorCifrado):
        c.abrir_sobre(clave, "WS-04", TOPIC, sobre)
