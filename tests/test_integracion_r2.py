"""
Integración de la Release 2 con las piezas DE VERDAD de los dos:
  - WM_Registry real (Flask, en un puerto libre),
  - el Monitor real (WM_WS_M) de Rubén,
  - la CENTRAL real (socket TLS + lógica Kafka con un Producer falso).

Comprueba el camino completo de la seguridad: alta en Registry -> token ->
AUTH en CENTRAL -> clave -> tramas cifradas -> restaurar claves ->
autenticación manual -> clave nueva. Y que lo que CENTRAL cifra para Kafka
lo abre el Engine (y al revés), con las mismas funciones que usa el Engine.

Ejecutar desde la raíz:  python -m pytest tests/test_integracion_r2.py
"""
import threading
import time

import pytest
from werkzeug.serving import make_server

from common import mensajes as m
from common.cifrado import abrir_sobre, cerrar_sobre, generar_clave
from tests.fake_central import crear_certificado
from tests.test_kafka_central import ProducerFalso
from WM_Central.WM_Central import Central
from WM_Central.db import BD
from WM_Central.estados import Red
from WM_Central.kafka_central import KafkaCentral
from WM_Central.socket_server import ServidorSockets, contexto_tls
from WM_Registry.WM_Registry import crear_app
from WM_WS.WS_M.WM_WS_M import DENEGADA, OK, ClienteRegistry, Monitor

CLAVE_API = "clave-de-api-de-prueba"
SECRETO = "secreto-solo-para-los-tests-0123456789"


@pytest.fixture
def sistema(tmp_path):
    certs = crear_certificado(str(tmp_path))
    bd = BD(str(tmp_path / "central.db"))
    bd.inicializar()
    central = Central(bd, Red(), secreto_token=SECRETO)
    prod = ProducerFalso(central)
    central.kafka = KafkaCentral(central, "falso:9092", producer=prod, seg_reserva=1)
    puerto = ServidorSockets(central, 0, contexto_tls(*certs)).arrancar()

    app = crear_app(str(tmp_path / "registry.db"), CLAVE_API, SECRETO, duracion_s=600)
    srv = make_server("127.0.0.1", 0, app, threaded=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    registry = ClienteRegistry(f"http://127.0.0.1:{srv.server_port}", CLAVE_API)

    datos = tmp_path / "datos"
    datos.mkdir()
    monitor = Monitor("WS-04", "River Park", ("127.0.0.1", puerto), registry,
                      certs[0], str(datos), ip="10.0.0.7")
    yield central, prod, monitor
    monitor.cerrar()
    srv.shutdown()


def test_monitor_real_sin_alta_es_denegado(sistema):
    central, _, monitor = sistema
    assert monitor.autenticar("AUTO") == DENEGADA
    assert central.red.get("WS-04") is None


def test_camino_completo_de_la_seguridad(sistema):
    central, prod, monitor = sistema
    # 1) Alta en WM_Registry (HTTPS en el despliegue) y AUTH en CENTRAL (TLS).
    assert monitor.registrarse()
    assert monitor.autenticar("AUTO") == OK
    est = central.red.get("WS-04")
    assert est.estado_visible() == "DISPONIBLE"
    assert monitor.clave == central.claves.get("WS-04")
    assert est.ip == "10.0.0.7"

    # 2) Tramas cifradas del Monitor: ALIVE, LEAK y RECOVERED.
    assert monitor.enviar_central("ALIVE#WS-04")
    assert monitor.enviar_central("LEAK#WS-04#Engine KO")
    assert est.estado_visible() == "FUGA"
    assert monitor.enviar_central("RECOVERED#WS-04")
    assert est.estado_visible() == "DISPONIBLE"

    # 3) Kafka: lo que CENTRAL cifra, el Engine lo abre con su clave...
    central.kafka.iniciar_riego("WS-04", 30)
    topic, key, sobre = next((t, k, v) for t, k, v in prod.enviados if t == m.T_COMMANDS)
    assert (m.T_COMMANDS, "WS-04") in prod.cifrados
    # ...y lo que cifra el Engine (cerrar_sobre, igual que WM_WS_E.publicar) lo abre CENTRAL.
    req_id = sobre["req_id"]
    central.kafka.recibir(m.T_TELEMETRY, "WS-04",
                          cerrar_sobre(monitor.clave, "WS-04", m.T_TELEMETRY,
                                       m.started(req_id, "WS-04")))
    assert est.estado_visible() == "REGANDO"

    # 4) Restaurar claves: el riego se corta, la WS queda fuera de servicio,
    #    el Monitor se entera en su siguiente ALIVE y NO puede volver solo.
    central.restaurar_claves("WS-04")
    assert est.estado_visible() == "FUERA_SERVICIO"
    assert not monitor.enviar_central("ALIVE#WS-04")
    assert monitor.clave is None and monitor.esperando_menu
    assert monitor.autenticar("AUTO") == DENEGADA

    # 5) Opción 3 del menú del Monitor (MANUAL): clave NUEVA y vuelve a servicio.
    assert monitor.autenticar("MANUAL") == OK
    assert monitor.clave and monitor.clave == central.claves.get("WS-04")
    assert est.estado_visible() == "DISPONIBLE"


def test_engine_con_clave_alterada_da_mensajes_no_comprensibles(sistema):
    """Guía: cambiar la clave en uno solo de los extremos (opción 'c' del Engine)."""
    central, _, monitor = sistema
    assert monitor.registrarse() and monitor.autenticar("AUTO") == OK
    est = central.red.get("WS-04")
    mala = generar_clave()
    central.kafka.recibir(m.T_TELEMETRY, "WS-04",
                          cerrar_sobre(mala, "WS-04", m.T_TELEMETRY, m.latido("WS-04")))
    assert est.error_cifrado
    assert "Imposible conectar con WS WS-04. Mensajes no comprensibles." in \
        central.estado_api()["ws"][0]["error"]
    # Al restaurar la clave en el Engine, el primer LATIDO bueno quita el error.
    central.kafka.recibir(m.T_TELEMETRY, "WS-04",
                          cerrar_sobre(monitor.clave, "WS-04", m.T_TELEMETRY,
                                       m.latido("WS-04")))
    assert not est.error_cifrado and est.ultimo_latido is not None


def test_peticion_de_ws_en_claro_se_ignora(sistema):
    central, prod, monitor = sistema
    assert monitor.registrarse() and monitor.autenticar("AUTO") == OK
    central.kafka.recibir(m.T_REQUESTS, "WS-04",
                          m.solicitud_riego("r1", "WS", None, "WS-04", 10))
    assert central.red.get("WS-04").estado_visible() == "DISPONIBLE"
    # Cifrada, en cambio, sí se tramita.
    sobre = cerrar_sobre(monitor.clave, "WS-04", m.T_REQUESTS,
                         m.solicitud_riego("r2", "WS", None, "WS-04", 10))
    central.kafka.recibir(m.T_REQUESTS, "WS-04", sobre)
    assert central.red.get("WS-04").estado_visible() == "RESERVADA"


def test_latido_de_central_lo_entiende_el_engine(sistema):
    central, prod, monitor = sistema
    assert monitor.registrarse() and monitor.autenticar("AUTO") == OK
    prod.enviados.clear()
    central.kafka._enviar_ws("WS-04", m.latido("WS-04"))
    _, _, latido = prod.enviados[-1]
    assert latido["tipo"] == "LATIDO"
