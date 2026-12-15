"""
WM_Registry avisa a CENTRAL de las altas y bajas (PUT/DELETE /interno/ws).

Con la CENTRAL real (su BD y su API interna, sin sockets ni Kafka): así se
prueba que lo que manda Registry es lo que CENTRAL entiende.

Los tests crean Registry con hilo_avisos=False y llaman a
app.avisos.enviar() a mano: no dependen de esperar al hilo.

Ejecutar desde la raíz:  python -m pytest tests/test_registry_avisos.py
"""
import time

import pytest

from tests.test_kafka_central import ProducerFalso
from WM_Central.WM_Central import Central
from WM_Central.db import BD
from WM_Central.estados import Red
from WM_Central.kafka_central import KafkaCentral
from WM_Central.panel_web import PanelWeb
from WM_Registry.WM_Registry import crear_app

CLAVE = "clave-de-api-de-prueba"
SECRETO = "secreto-solo-para-los-tests-0123456789"
INTERNA = "interna-de-prueba"
CABECERA = {"Authorization": f"Bearer {CLAVE}"}
NADIE = "http://127.0.0.1:1"            # ahí no escucha nadie: CENTRAL caída


@pytest.fixture
def central(tmp_path):
    bd = BD(str(tmp_path / "central.db"))
    bd.inicializar()
    c = Central(bd, Red())
    c.kafka = KafkaCentral(c, "falso:9092", producer=ProducerFalso(c))
    puerto = PanelWeb(c, 0, clave_interna=INTERNA).arrancar()
    c.url = f"http://127.0.0.1:{puerto}"
    return c


def registry(tmp_path, url, interna=INTERNA, hilo=False):
    app = crear_app(str(tmp_path / "registry.db"), CLAVE, SECRETO, 60,
                    url_central=url, clave_interna=interna, hilo_avisos=hilo)
    return app, app.test_client()


def alta(cliente, ws_id="WS-04", ubicacion="River Park"):
    return cliente.put(f"/ws/{ws_id}", json={"ubicacion": ubicacion}, headers=CABECERA)


def baja(cliente, ws_id="WS-04"):
    return cliente.delete(f"/ws/{ws_id}", headers=CABECERA)


def test_el_alta_llega_a_central_con_su_ubicacion(tmp_path, central):
    app, cli = registry(tmp_path, central.url)
    assert alta(cli).status_code == 201
    assert app.avisos.enviar() == 0                     # no queda nada pendiente
    assert central.bd.datos_registro("WS-04")["registrada"] is True
    assert central.red.get("WS-04").ubicacion == "River Park"


def test_la_baja_llega_a_central(tmp_path, central):
    app, cli = registry(tmp_path, central.url)
    alta(cli)
    app.avisos.enviar()
    baja(cli)
    assert app.avisos.enviar() == 0
    reg = central.bd.datos_registro("WS-04")
    assert reg["registrada"] is False and reg["baja_ts"] is not None


def test_baja_de_una_ws_que_central_no_conocia(tmp_path, central):
    # CENTRAL contesta 404: no hay nada que quitar, el aviso se da por hecho.
    app, cli = registry(tmp_path, central.url)
    alta(cli)
    baja(cli)                                           # solo queda la baja
    assert app.avisos.enviar() == 0


def test_central_caida_el_aviso_espera_y_llega_al_volver(tmp_path, central, capsys):
    app, cli = registry(tmp_path, NADIE)
    assert alta(cli).status_code == 201                 # Registry no depende de CENTRAL
    assert app.avisos.enviar() == 1
    assert cli.get("/").json["avisos_pendientes"] == 1
    assert "Imposible avisar a CENTRAL" in capsys.readouterr().out
    assert app.avisos.enviar() == 1
    assert "Imposible avisar" not in capsys.readouterr().out   # solo se avisa una vez
    app.avisos.url = central.url                        # CENTRAL vuelve
    assert app.avisos.enviar() == 0
    assert "vuelve a responder" in capsys.readouterr().out
    assert central.red.get("WS-04").ubicacion == "River Park"


def test_solo_cuenta_el_ultimo_aviso_de_cada_ws(tmp_path, central):
    # Con CENTRAL caída: alta, baja y alta otra vez. Le llega solo el alta.
    app, cli = registry(tmp_path, NADIE)
    alta(cli)
    baja(cli)
    alta(cli, ubicacion="Central Park")
    alta(cli, "WS-05", "Botanic Garden")
    assert app.avisos.enviar() == 2                     # uno por WS
    app.avisos.url = central.url
    assert app.avisos.enviar() == 0
    assert central.bd.datos_registro("WS-04") == {"registrada": True, "baja_ts": None}
    assert central.red.get("WS-04").ubicacion == "Central Park"
    assert central.red.get("WS-05") is not None


def test_los_avisos_sobreviven_a_un_reinicio_de_registry(tmp_path, central):
    app, cli = registry(tmp_path, NADIE)
    alta(cli)
    app2, _ = registry(tmp_path, central.url)           # misma BD, CENTRAL ya está
    assert app2.avisos.enviar() == 0
    assert central.bd.datos_registro("WS-04")["registrada"] is True


def test_clave_interna_mala_no_se_pierde_el_aviso(tmp_path, central, capsys):
    app, cli = registry(tmp_path, central.url, interna="otra-clave")
    alta(cli)
    assert app.avisos.enviar() == 1
    assert "WM_INTERNO_CLAVE" in capsys.readouterr().out
    assert central.bd.datos_registro("WS-04") is None


def test_el_hilo_avisa_al_momento(tmp_path, central):
    app, cli = registry(tmp_path, central.url, hilo=True)
    alta(cli)
    for _ in range(40):                                 # hasta 4 s; suele ser al instante
        if central.bd.datos_registro("WS-04"):
            break
        time.sleep(0.1)
    assert central.bd.datos_registro("WS-04")["registrada"] is True


def test_sin_url_de_central_no_se_avisa(tmp_path):
    app = crear_app(str(tmp_path / "r.db"), CLAVE, SECRETO)
    assert app.avisos is None
    assert app.test_client().get("/").json["avisos_pendientes"] is None
