"""
Tests del servidor de sockets de CENTRAL (Release 2: TLS, token y cifrado).

Se abre CENTRAL de verdad, con TLS, en un puerto libre de localhost. El
"Monitor" de los tests habla el protocolo del contrato con common/protocol.py:
  AUTH#WS-04#<token>#<AUTO|MANUAL>#<ip>  ->  OK#AUTH#<clave>
  C#<cifrado>                            ->  C#<cifrado de la respuesta>

Los tokens se fabrican con common/credenciales.py y el mismo secreto que
tiene CENTRAL, igual que haría WM_Registry.

Ejecutar desde la raíz:  python -m pytest tests/test_socket_server.py
"""

import socket
import ssl
import time

import pytest

from WM_Central.WM_Central import Central
from WM_Central.db import BD
from WM_Central.estados import Red
from WM_Central.socket_server import ServidorSockets, contexto_tls
from common.cifrado import cifrar, descifrar
from common.credenciales import crear_token
from common.protocol import ACK, ENQ, peticion
from tests.fake_central import crear_certificado

SECRETO = "s" * 40          # WM_TOKEN_SECRET de los tests (mínimo 32 caracteres)


@pytest.fixture(scope="module")
def certificado(tmp_path_factory):
    """Un certificado autofirmado para todos los tests del fichero."""
    return crear_certificado(str(tmp_path_factory.mktemp("certs")))


def crear_central(tmp_path, certificado, seg_sin_alive):
    bd = BD(str(tmp_path / "c.db"))
    bd.inicializar()
    c = Central(bd, Red(bd.listar_estaciones()), secreto_token=SECRETO)
    ctx = contexto_tls(*certificado)
    # Puerto 0 = el sistema elige uno libre.
    c.puerto = ServidorSockets(c, 0, ctx, seg_sin_alive=seg_sin_alive).arrancar()
    c.cert = certificado[0]
    return c


@pytest.fixture
def central(tmp_path, certificado):
    # 5 s sin ALIVE, como en el contrato. Estos tests no mandan ALIVE, así que
    # con menos tiempo el watchdog podría desconectar la WS en mitad del test.
    return crear_central(tmp_path, certificado, seg_sin_alive=5)


@pytest.fixture
def central_rapida(tmp_path, certificado):
    # Solo para probar el watchdog: 1 s sin ALIVE, para no esperar 5 s.
    return crear_central(tmp_path, certificado, seg_sin_alive=1)


def monitor(central):
    """Conecta como un Monitor: TLS (solo con NUESTRO certificado) y ENQ -> ACK."""
    # 127.0.0.1 y no "localhost": en Windows, "localhost" prueba primero IPv6
    # (::1), donde CENTRAL no escucha, y tarda ~2 s en pasar a IPv4.
    crudo = socket.create_connection(("127.0.0.1", central.puerto), timeout=5)
    ctx = ssl.create_default_context(cafile=central.cert)
    ctx.check_hostname = False
    s = ctx.wrap_socket(crudo)
    s.sendall(ENQ)
    assert s.recv(1) == ACK
    return s


def alta(central, ws="WS-04", sitio="River Park"):
    """Lo que hace WM_Registry: guarda el alta en CENTRAL y da un token."""
    central.alta_registry(ws, sitio)
    return crear_token(ws, SECRETO, 3600)


def auth(s, ws, token, modo="AUTO", ip="10.0.0.7"):
    return peticion(s, f"AUTH#{ws}#{token}#{modo}#{ip}")


def entrar(central, ws="WS-04", sitio="River Park"):
    """Monitor dado de alta y autenticado. Devuelve (socket, clave)."""
    token = alta(central, ws, sitio) if not central.bd.existe_ws(ws) \
        else crear_token(ws, SECRETO, 3600)
    s = monitor(central)
    r = auth(s, ws, token)
    assert r[:2] == ["OK", "AUTH"], r
    return s, r[2]


def cifrada(s, clave, texto, ws="WS-04"):
    """Envía una trama cifrada y devuelve la respuesta ya descifrada (en campos)."""
    r = peticion(s, "C#" + cifrar(clave, texto, ws))
    if r[0] == "C":
        return descifrar(clave, r[1], ws).split("#")
    return r                                   # errores en claro: KO#CIFRADO...


def esperar_estado(central, ws_id, estado, segundos=4):
    limite = time.time() + segundos
    while time.time() < limite:
        est = central.red.get(ws_id)
        if est and est.estado_visible() == estado:
            return True
        time.sleep(0.05)
    return False


# ------------------------------------------------------------- AUTH correcto
def test_autenticacion_entrega_clave_y_todo_va_cifrado(central):
    s, clave = entrar(central)
    est = central.red.get("WS-04")
    assert est.estado_visible() == "DISPONIBLE"
    assert est.ip == "10.0.0.7"                      # la que manda el Monitor
    assert clave == central.claves.get("WS-04")      # única por WS
    assert cifrada(s, clave, "ALIVE#WS-04") == ["OK", "ALIVE"]
    s.close()


def test_trama_en_claro_se_rechaza(central):
    s, _ = entrar(central)
    assert peticion(s, "ALIVE#WS-04")[:3] == ["KO", "ALIVE", "SIN_CIFRAR"]
    s.close()


def test_cada_ws_tiene_su_clave_y_se_conserva(central):
    s1, c1 = entrar(central, "WS-04")
    s2, c2 = entrar(central, "WS-05", "Plaza")
    assert c1 != c2
    s1.close()
    assert esperar_estado(central, "WS-04", "DESCONECTADA", 2)
    s1, c1b = entrar(central, "WS-04")
    assert c1b == c1            # un AUTH normal devuelve la misma clave
    s1.close()
    s2.close()


# ------------------------------------------------------- AUTH denegado
def test_sin_registro_se_deniega(central):
    """Guía: una WS que no se ha dado de alta en Registry no tiene token."""
    s = monitor(central)
    assert auth(s, "WS-04", "-") == ["KO", "AUTH", "NO_REGISTRADA"]
    s.close()


def test_token_falso_se_deniega(central):
    s = monitor(central)
    falso = crear_token("WS-04", "x" * 40, 3600)     # firmado con otro secreto
    assert auth(s, "WS-04", falso) == ["KO", "AUTH", "TOKEN_INVALIDO"]
    s.close()


def test_token_de_otra_ws_se_deniega(central):
    alta(central, "WS-04")
    s = monitor(central)
    assert auth(s, "WS-04", crear_token("WS-05", SECRETO, 3600)) == \
        ["KO", "AUTH", "TOKEN_INVALIDO"]
    s.close()


def test_token_caducado_se_deniega(central):
    alta(central, "WS-04")
    s = monitor(central)
    viejo = crear_token("WS-04", SECRETO, 10, ahora=time.time() - 100)
    assert auth(s, "WS-04", viejo) == ["KO", "AUTH", "TOKEN_CADUCADO"]
    s.close()


def test_formato_incorrecto(central):
    s = monitor(central)
    assert peticion(s, "AUTH#WS-04#River Park") == ["KO", "AUTH", "FORMATO"]
    s.close()


def test_id_ya_conectado(central):
    s1, _ = entrar(central)
    s2 = monitor(central)
    assert auth(s2, "WS-04", crear_token("WS-04", SECRETO, 3600)) == \
        ["KO", "AUTH", "YA_CONECTADA"]
    s1.close()
    s2.close()


def test_token_valido_sin_aviso_de_registry_da_de_alta(central):
    """Si Registry dio el alta con CENTRAL caída, el token firmado basta."""
    s = monitor(central)
    assert auth(s, "WS-09", crear_token("WS-09", SECRETO, 3600))[:2] == ["OK", "AUTH"]
    assert central.bd.existe_ws("WS-09")
    s.close()


def test_baja_echa_al_monitor_y_el_token_antiguo_ya_no_vale(central):
    s, _ = entrar(central)
    token_viejo = crear_token("WS-04", SECRETO, 3600)
    time.sleep(0.01)
    assert central.baja_registry("WS-04")
    assert esperar_estado(central, "WS-04", "DESCONECTADA", 2)
    s.close()
    s = monitor(central)
    assert auth(s, "WS-04", token_viejo) == ["KO", "AUTH", "NO_REGISTRADA"]
    s.close()
    # Tras un alta nueva, el token nuevo (posterior a la baja) sí vale.
    time.sleep(0.01)
    s = monitor(central)
    assert auth(s, "WS-04", alta(central))[:2] == ["OK", "AUTH"]
    s.close()


# ------------------------------------------------------------ cifrado
def test_clave_distinta_da_ko_cifrado_y_error_visible(central):
    s, clave = entrar(central)
    from common.cifrado import generar_clave
    otra = generar_clave()
    assert cifrada(s, otra, "ALIVE#WS-04") == ["KO", "CIFRADO"]
    est = central.red.get("WS-04")
    assert est.error_cifrado
    assert "Mensajes no comprensibles" in central.foto()["estaciones"][0]["error"]
    # El primer mensaje bueno quita el error.
    assert cifrada(s, clave, "ALIVE#WS-04") == ["OK", "ALIVE"]
    assert not est.error_cifrado
    s.close()


def test_fuga_y_reparacion(central):
    s, clave = entrar(central)
    assert cifrada(s, clave, "LEAK#WS-04#Engine KO") == ["OK", "LEAK"]
    assert central.red.get("WS-04").estado_visible() == "FUGA"
    assert central.bd.listar_estaciones()[0]["fuga"] == 1
    assert cifrada(s, clave, "RECOVERED#WS-04") == ["OK", "RECOVERED"]
    assert central.red.get("WS-04").estado_visible() == "DISPONIBLE"
    s.close()


def test_sin_auth_se_rechaza(central):
    s = monitor(central)
    assert peticion(s, "C#abc")[0] == "KO"
    s.close()


# ------------------------------------------------------- restaurar claves (D3)
def test_restaurar_claves_fuera_de_servicio_y_solo_manual(central):
    s, clave = entrar(central)
    central.restaurar_claves("WS-04")
    assert central.claves.get("WS-04") is None
    # Siguiente ALIVE: KO#CLAVE_REVOCADA y CENTRAL cierra la conexión.
    assert cifrada(s, clave, "ALIVE#WS-04") == ["KO", "CLAVE_REVOCADA"]
    s.close()
    est = central.red.get("WS-04")
    time.sleep(0.2)
    assert est.estado_visible() == "FUERA_SERVICIO"   # naranja, no gris
    token = crear_token("WS-04", SECRETO, 3600)
    s = monitor(central)
    assert auth(s, "WS-04", token, "AUTO") == ["KO", "AUTH", "CLAVE_REVOCADA"]
    s.close()
    s = monitor(central)
    r = auth(s, "WS-04", token, "MANUAL")
    assert r[:2] == ["OK", "AUTH"] and r[2] != clave   # clave NUEVA
    assert est.estado_visible() == "DISPONIBLE"
    s.close()


def test_auditoria_de_la_autenticacion(central):
    s = monitor(central)
    auth(s, "WS-04", "-", ip="192.168.1.20")
    s.close()
    s, _ = entrar(central)
    s.close()
    eventos = central.bd.listar_auditoria()
    acciones = [e["accion"] for e in eventos]
    assert "AUTH_KO" in acciones and "AUTH_OK" in acciones
    ko = next(e for e in eventos if e["accion"] == "AUTH_KO")
    assert ko["quien"] == "WS-04" and ko["ip"] == "192.168.1.20"
    assert "NO_REGISTRADA" in ko["parametros"]


# ------------------------------------------------------------ conexión
def test_cerrar_monitor_desconecta(central):
    s, _ = entrar(central)
    s.close()
    assert esperar_estado(central, "WS-04", "DESCONECTADA", 2)


def test_sin_alive_desconecta(central_rapida):
    s, _ = entrar(central_rapida)
    # No mandamos ALIVE: el watchdog (1 s en este test) la desconecta.
    assert esperar_estado(central_rapida, "WS-04", "DESCONECTADA", 4)
    s.close()


def test_sin_tls_no_se_entra(central):
    """Un cliente que no habla TLS no llega ni a mandar el ENQ."""
    s = socket.create_connection(("127.0.0.1", central.puerto), timeout=5)
    s.sendall(ENQ)
    try:
        assert s.recv(1) != ACK
    except OSError:
        pass
    s.close()


def test_registrada_sale_en_el_panel_tras_reiniciar(tmp_path, certificado):
    """Requisito: tras un reinicio, CENTRAL enseña las WS ya registradas como
    Desconectadas, con su ubicación, y conserva su clave (con clave maestra)."""
    c = crear_central(tmp_path, certificado, seg_sin_alive=5)
    entrar(c)[0].close()
    c2 = crear_central(tmp_path, certificado, seg_sin_alive=5)   # misma BD: "reinicio"
    est = c2.red.get("WS-04")
    assert est.ubicacion == "River Park"
    assert est.estado_visible() == "DESCONECTADA"
