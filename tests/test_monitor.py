"""
Tests del Monitor (Release 2) contra un WM_Registry de verdad (Flask, en un
puerto libre) y una CENTRAL falsa con TLS (tests/fake_central.py).

No se arrancan los hilos del Monitor: se llama a sus funciones una a una,
así cada test controla exactamente qué pasa y no depende de tiempos.
"""
import json
import os
import socket
import threading
import time

import pytest
from werkzeug.serving import make_server

from common.credenciales import crear_token, verificar_token
from common.protocol import ACK, ENQ, enviar_trama, leer_byte, recibir_trama
from tests.fake_central import CentralFalsa, crear_certificado
from WM_Registry.WM_Registry import crear_app
from WM_WS.WS_M.WM_WS_M import (DENEGADA, OK, SIN_CONEXION, ClienteRegistry,
                                 ErrorRegistry, Monitor)

CLAVE_API = "clave-de-api-de-prueba"
SECRETO = "secreto-solo-para-los-tests-0123456789"


@pytest.fixture
def certs(tmp_path):
    carpeta = tmp_path / "certs"
    carpeta.mkdir()
    return crear_certificado(str(carpeta))


@pytest.fixture
def central(certs):
    c = CentralFalsa(*certs, secreto=SECRETO)
    c.puerto = c.arrancar()
    yield c
    c.cerrar()


@pytest.fixture
def registry(tmp_path):
    app = crear_app(str(tmp_path / "registry.db"), CLAVE_API, SECRETO, duracion_s=60)
    srv = make_server("127.0.0.1", 0, app, threaded=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield ClienteRegistry(f"http://127.0.0.1:{srv.server_port}", CLAVE_API)
    srv.shutdown()


@pytest.fixture
def monitor(tmp_path, certs, central, registry):
    datos = tmp_path / "datos"
    datos.mkdir(exist_ok=True)
    m = Monitor("WS-04", "River Park", ("127.0.0.1", central.puerto), registry,
                certs[0], str(datos), ip="10.0.0.7")
    yield m
    m.cerrar()


def esperar(condicion, segundos=5):
    fin = time.monotonic() + segundos
    while time.monotonic() < fin:
        if condicion():
            return True
        time.sleep(0.05)
    return False


# ------------------------------------------------------------ alta y AUTH
def test_alta_guarda_el_token_y_se_autentica(monitor, central, capsys):
    assert monitor.registrarse()
    verificar_token(monitor.token, SECRETO, "WS-04")
    with open(monitor.ruta_credenciales, encoding="utf-8") as f:
        assert json.load(f)["token"] == monitor.token

    assert monitor.autenticar() == OK
    auth = central.auths[-1]
    assert auth == {"ws_id": "WS-04", "token": monitor.token, "modo": "AUTO",
                    "ip": "10.0.0.7"}
    assert monitor.clave == central.claves["WS-04"]
    assert "Autenticado en CENTRAL" in capsys.readouterr().out


def test_los_alive_van_cifrados_con_la_clave_de_la_ws(monitor, central):
    monitor.registrarse()
    monitor.autenticar()
    assert monitor.enviar_central("ALIVE#WS-04")
    assert central.recibidas == [("WS-04", "ALIVE#WS-04")]


def test_alta_repetida(monitor, capsys):
    monitor.registrarse()
    assert not monitor.registrarse()
    assert "opción 2" in capsys.readouterr().out


def test_sin_token_central_deniega_y_no_reintenta(monitor, central, capsys):
    assert monitor.autenticar() == DENEGADA
    assert central.auths[-1]["token"] == "-"
    assert monitor.esperando_menu and monitor.sock_central is None
    assert "TOKEN_INVALIDO" in capsys.readouterr().out


def test_el_token_sobrevive_a_un_reinicio(monitor, tmp_path, certs, central, registry):
    monitor.registrarse()
    otro = Monitor("WS-04", "River Park", ("127.0.0.1", central.puerto), registry,
                   certs[0], os.path.dirname(monitor.ruta_credenciales))
    assert otro.token == monitor.token
    assert otro.autenticar() == OK
    otro.cerrar()


def test_token_caducado_se_renueva_solo(monitor, central, capsys):
    monitor.registrarse()
    monitor.token = crear_token("WS-04", SECRETO, 60, ahora=time.time() - 120)
    assert monitor.autenticar() == OK
    assert len(central.auths) == 2 and central.auths[0]["token"] != central.auths[1]["token"]
    assert "Token renovado" in capsys.readouterr().out


def test_ya_conectada_se_reintenta(monitor, central):
    monitor.registrarse()
    central.respuestas_auth.append("KO#AUTH#YA_CONECTADA")
    assert monitor.autenticar() == SIN_CONEXION and not monitor.esperando_menu


# ---------------------------------------------------------------- TLS
def test_certificado_de_otra_central_no_se_envia_el_token(monitor, tmp_path, capsys):
    monitor.registrarse()
    otra_carpeta = tmp_path / "otra"
    otra_carpeta.mkdir()
    impostora = CentralFalsa(*crear_certificado(str(otra_carpeta)))
    monitor.dir_central = ("127.0.0.1", impostora.arrancar())
    try:
        assert monitor.autenticar() == SIN_CONEXION
        assert impostora.auths == []
        assert "MITM" in capsys.readouterr().out
    finally:
        impostora.cerrar()


def test_central_caida(monitor, central, capsys):
    central.cerrar()
    assert monitor.autenticar() == SIN_CONEXION and not monitor.esperando_menu
    assert "Imposible conectar con WM_Central" in capsys.readouterr().out


# -------------------------------------------------- clave revocada y errores
def test_clave_revocada_solo_vuelve_por_el_menu(monitor, central, capsys):
    monitor.registrarse()
    monitor.autenticar()
    vieja = monitor.clave
    central.revocar("WS-04")
    assert not monitor.enviar_central("ALIVE#WS-04")
    assert monitor.clave is None and monitor.esperando_menu
    assert monitor.sock_central is None
    assert "opción 3" in capsys.readouterr().out

    assert monitor.autenticar("AUTO") == DENEGADA          # la reconexión sola no vale
    monitor.autenticar_manual()                           # opción 3 del menú
    assert central.auths[-1]["modo"] == "MANUAL"
    assert monitor.clave and monitor.clave != vieja
    assert monitor.enviar_central("ALIVE#WS-04")


def test_clave_distinta_en_central_y_recuperacion(monitor, central, capsys):
    monitor.registrarse()
    monitor.autenticar()
    buena = central.claves["WS-04"]
    central.alterar("WS-04")
    assert not monitor.enviar_central("ALIVE#WS-04")
    assert not monitor.enviar_central("ALIVE#WS-04")
    salida = capsys.readouterr().out
    assert salida.count("Mensajes con WM_Central no comprensibles") == 1   # solo una vez
    central.claves["WS-04"] = buena
    assert monitor.enviar_central("ALIVE#WS-04")
    assert "vuelven a ser comprensibles" in capsys.readouterr().out


def test_fuga_se_recuerda_al_reconectar(monitor, central):
    monitor.registrarse()
    monitor.fuga, monitor.motivo_fuga = True, "Engine KO"
    monitor.autenticar()
    assert ("WS-04", "LEAK#WS-04#Engine KO") in central.recibidas


# ---------------------------------------------------------------- Registry
def test_renovar_y_baja(monitor, central):
    monitor.registrarse()
    monitor.autenticar()
    assert monitor.renovar_token()
    assert monitor.darse_de_baja()
    assert monitor.token is None and not os.path.exists(monitor.ruta_credenciales)
    assert monitor.sock_central is None and monitor.esperando_menu
    assert not monitor.renovar_token()                    # ya no está registrada


def test_registry_caido(tmp_path, certs, central, capsys):
    caido = ClienteRegistry("http://127.0.0.1:9", CLAVE_API)     # puerto sin nadie
    with pytest.raises(ErrorRegistry, match="WM_Registry no responde"):
        caido.alta("WS-04", "x")
    m = Monitor("WS-04", "x", ("127.0.0.1", central.puerto), caido, certs[0], str(tmp_path))
    assert not m.registrarse()
    assert "WM_Registry no responde" in capsys.readouterr().out


def test_clave_de_api_incorrecta(registry):
    with pytest.raises(ErrorRegistry, match="401"):
        ClienteRegistry(registry.url, "mala").alta("WS-04", "x")


# ------------------------------------------------------------------ Engine
def test_el_engine_recibe_la_clave_y_sus_cambios(monitor, central):
    monitor.registrarse()
    monitor.autenticar()
    lado_monitor, engine = socket.socketpair()
    engine.settimeout(5)
    threading.Thread(target=monitor.atender_engine, args=(lado_monitor, ("local", 0)),
                     daemon=True).start()
    engine.sendall(ENQ)
    assert leer_byte(engine) == ACK
    enviar_trama(engine, "HELLO")
    assert recibir_trama(engine) == "ID#WS-04"
    assert recibir_trama(engine) == f"CLAVE#{monitor.clave}"
    assert recibir_trama(engine) == "HEALTH"
    enviar_trama(engine, "OK#HEALTH")

    monitor.clave = None                                  # como tras una revocación
    assert recibir_trama(engine) == "SINCLAVE"
    assert recibir_trama(engine) == "HEALTH"
    enviar_trama(engine, "OK#HEALTH")
    assert monitor.engine_conectado
    engine.close()
    assert esperar(lambda: not monitor.engine_conectado)
    # Al perder el Engine se avisa a CENTRAL con LEAK (la clave ya no está:
    # el aviso se pierde, pero 'fuga' queda marcada para reenviarlo).
    assert monitor.fuga
