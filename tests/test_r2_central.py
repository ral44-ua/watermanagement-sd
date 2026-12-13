"""
Tests de la Release 2 en CENTRAL que no necesitan sockets:
  - D3 restaurar claves y persistencia de las claves con la clave maestra,
  - D5 alerta climática (bandera propia, el riego termina con normalidad),
  - D4 auditoría,
  - API interna del servidor web (la que usan API_Central y WM_Registry).

Ejecutar desde la raíz:  python -m pytest tests/test_r2_central.py
"""
import json
import urllib.error
import urllib.request

import pytest

from common import mensajes as m
from common.cifrado import generar_clave
from tests.test_kafka_central import ProducerFalso
from WM_Central.WM_Central import Central
from WM_Central.auditoria import Auditoria
from WM_Central.claves import AlmacenClaves
from WM_Central.db import BD
from WM_Central.estados import Estacion, Red
from WM_Central.kafka_central import KafkaCentral
from WM_Central.panel_web import PanelWeb

CMD = m.T_COMMANDS
NOTIF = m.T_NOTIFICATIONS
INTERNA = "clave-interna-de-prueba"


def montar(ruta, maestra=None, auditoria=None):
    bd = BD(str(ruta))
    bd.inicializar()
    for ws, sitio in (("WS-04", "River Park"), ("WS-11", "Riverside Gardens")):
        bd.registrar_ws(ws, sitio)
    claves = AlmacenClaves(bd, maestra, log=lambda t: None)
    c = Central(bd, Red(bd.listar_estaciones()), claves,
                Auditoria(bd, auditoria) if auditoria else None)
    prod = ProducerFalso(c)
    c.kafka = KafkaCentral(c, "falso:9092", producer=prod, seg_reserva=1)
    for ws in ("WS-04", "WS-11"):
        est = c.red.get(ws)
        c.claves.obtener_o_crear(ws)
        c.aplicar(est, est.autenticada)
    prod.enviados.clear()
    return c, prod


@pytest.fixture
def entorno(tmp_path):
    return montar(tmp_path / "c.db")


def regar(c, req="r1", ws="WS-04"):
    c.kafka.procesar_solicitud(m.solicitud_riego(req, "FO", "FO-12", ws, 30))
    c.kafka.procesar_telemetria(m.started(req, ws))


def clima(c, ws="WS-04", alerta=True, temp=-3.0):
    return c.recibir_clima(ws, {"ciudad": "Oslo", "temp": temp, "lluvia": False,
                                "alerta": alerta, "descripcion": "nieve"})


# ------------------------------------------------------ máquina de estados
def test_alerta_clima_no_la_quita_activar_ni_desbloquea():
    est = Estacion("WS-04", "x", conectada=True)
    est.bloquear()
    est.iniciar_alerta_clima()
    est.activar()                                   # orden manual de CENTRAL
    assert est.alerta_clima and est.estado_visible() == "FUERA_SERVICIO"
    est.bloquear()
    est.cancelar_alerta_clima()                     # el clima vuelve a ser bueno
    assert est.bloqueada and est.estado_visible() == "FUERA_SERVICIO"


def test_revocada_se_ve_fuera_de_servicio_aunque_se_desconecte():
    est = Estacion("WS-04", "x", conectada=True)
    est.revocar()
    est.desconectar()
    assert est.estado_visible() == "FUERA_SERVICIO"
    assert "MANUAL" in est.detalle()
    est.autenticada(manual=True)
    assert est.estado_visible() == "DISPONIBLE"


# ----------------------------------------------------------- clima (D5)
def test_alerta_sin_riego_para_la_ws_y_se_restaura(entorno):
    c, prod = entorno
    assert clima(c)
    est = c.red.get("WS-04")
    assert est.estado_visible() == "FUERA_SERVICIO"
    assert prod.tipos(CMD, "WS-04") == ["PARADA_CLIMA"]
    assert (CMD, "WS-04") in prod.cifrados
    # No se puede regar con alerta.
    c.kafka.procesar_solicitud(m.solicitud_riego("r9", "FO", "FO-12", "WS-04", 30))
    assert "DENEGADA" in prod.tipos(NOTIF)
    # Un PUT repetido con alerta no reenvía PARADA_CLIMA.
    clima(c)
    assert prod.tipos(CMD, "WS-04").count("PARADA_CLIMA") == 1
    assert c.cancelar_alerta_clima("WS-04")
    assert est.estado_visible() == "DISPONIBLE"
    assert prod.tipos(CMD, "WS-04")[-1] == "FIN_CLIMA"


def test_alerta_durante_riego_lo_deja_terminar(entorno):
    c, prod = entorno
    regar(c)
    clima(c)
    est = c.red.get("WS-04")
    assert est.estado_visible() == "REGANDO"            # no se corta
    assert "STOP" not in prod.tipos(CMD, "WS-04")
    c.kafka.procesar_telemetria(m.finished("r1", "WS-04", "TIEMPO", 5.0, 30))
    assert est.estado_visible() == "FUERA_SERVICIO"     # después, fuera de servicio
    assert "RESUMEN" in prod.tipos(NOTIF)


def test_sin_datos_de_clima_la_alerta_se_queda(entorno):
    c, _ = entorno
    clima(c)
    c.estado_openweather(False, "HTTP 429")
    assert c.red.get("WS-04").alerta_clima               # no es buen tiempo
    assert any("OpenWeather" in e for e in c.foto()["errores"])
    assert c.estado_api()["openweather"] is False


def test_put_sin_alerta_tambien_cancela(entorno):
    c, _ = entorno
    clima(c)
    clima(c, alerta=False, temp=12)
    assert not c.red.get("WS-04").alerta_clima
    assert c.estado_api()["ws"][0]["clima"]["temp"] == 12


# --------------------------------------------------- restaurar claves (D3)
def test_restaurar_durante_riego_manda_stop_cifrado_antes_de_borrar(entorno):
    c, prod = entorno
    regar(c)
    c.restaurar_claves("WS-04")
    assert "STOP" in prod.tipos(CMD, "WS-04")            # se pudo cifrar
    assert c.claves.get("WS-04") is None
    assert "RESUMEN" in prod.tipos(NOTIF)
    assert c.estado_api()["ws"][0]["token"] == "REVOCADO"


def test_sin_clave_no_se_envia_nada_a_la_ws(entorno):
    c, prod = entorno
    c.restaurar_claves("WS-04")
    prod.enviados.clear()
    c.kafka.bloquear_ws("WS-04")
    assert prod.tipos(CMD, "WS-04") == []


# ------------------------------------------- claves persistentes (decisión 5)
def test_claves_sobreviven_a_un_reinicio_y_en_bd_van_cifradas(tmp_path):
    maestra = generar_clave()
    c, _ = montar(tmp_path / "c.db", maestra)
    clave = c.claves.get("WS-04")
    guardada = dict(c.bd.claves_guardadas())["WS-04"]
    assert clave not in guardada                         # en la BD, cifrada
    c2, _ = montar(tmp_path / "c.db", maestra)           # "reinicio"
    assert c2.claves.get("WS-04") == clave
    # Con otra clave maestra no se pueden leer: se descartan.
    c3, _ = montar(tmp_path / "c.db", generar_clave())
    assert c3.claves.get("WS-04") != clave


def test_bd_de_la_release_1_se_migra(tmp_path):
    import sqlite3
    ruta = tmp_path / "vieja.db"
    con = sqlite3.connect(ruta)
    con.execute("CREATE TABLE estaciones (ws_id TEXT PRIMARY KEY, ubicacion TEXT NOT NULL, "
                "conectada INTEGER NOT NULL DEFAULT 0, fuga INTEGER NOT NULL DEFAULT 0, "
                "bloqueada INTEGER NOT NULL DEFAULT 0, regando INTEGER NOT NULL DEFAULT 0, "
                "ultimo_riego TEXT)")
    con.execute("INSERT INTO estaciones (ws_id, ubicacion) VALUES ('WS-01', 'Parque')")
    con.commit()
    con.close()
    bd = BD(str(ruta))
    bd.inicializar()
    fila = bd.listar_estaciones()[0]
    assert fila["registrada"] == 1 and fila["revocada"] == 0


# ------------------------------------------------------------ auditoría (D4)
def test_auditoria_estructurada_en_bd_y_fichero(tmp_path):
    fichero = tmp_path / "auditoria.jsonl"
    c, _ = montar(tmp_path / "c.db", auditoria=str(fichero))
    c.kafka.procesar_solicitud(dict(m.solicitud_riego("r1", "FO", "FO-12", "WS-04", 30),
                                    ip="192.168.1.33"))
    c.kafka.bloquear_ws("WS-11", ip="80.1.2.3")
    eventos = c.bd.listar_auditoria()
    pet = next(e for e in eventos if e["accion"] == "PETICION_RIEGO")
    assert pet["quien"] == "FO-12" and pet["ip"] == "192.168.1.33"
    assert json.loads(pet["parametros"])["ws_id"] == "WS-04"
    assert any(e["accion"] == "BLOQUEO" and e["ip"] == "80.1.2.3" for e in eventos)
    cambio = next(e for e in eventos if e["accion"] == "CAMBIO_ESTADO"
                  and json.loads(e["parametros"])["a"] == "FUERA_SERVICIO")
    assert cambio["quien"] == "WS-11"
    lineas = [json.loads(x) for x in fichero.read_text(encoding="utf-8").splitlines()]
    assert {"fecha", "quien", "ip", "accion", "parametros"} <= set(lineas[0])


# ------------------------------------------------------- API interna (web)
@pytest.fixture
def web(entorno):
    c, prod = entorno
    puerto = PanelWeb(c, 0, clave="panel", clave_interna=INTERNA).arrancar()
    return c, prod, f"http://127.0.0.1:{puerto}"


def llamar(url, metodo="GET", datos=None, clave=INTERNA, cabeceras=None):
    cuerpo = json.dumps(datos).encode() if datos is not None else None
    peticion = urllib.request.Request(url, data=cuerpo, method=metodo)
    if clave:
        peticion.add_header("Authorization", f"Bearer {clave}")
    if cuerpo:
        peticion.add_header("Content-Type", "application/json")
    for k, v in (cabeceras or {}).items():
        peticion.add_header(k, v)
    try:
        with urllib.request.urlopen(peticion, timeout=5) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def test_interno_sin_clave_401_y_se_audita(web):
    c, _, base = web
    assert llamar(base + "/interno/estado", clave="mala")[0] == 401
    assert any(e["accion"] == "ACCESO_DENEGADO" for e in c.bd.listar_auditoria())


def test_interno_estado_formato_del_contrato_sin_secretos(web):
    c, _, base = web
    codigo, datos = llamar(base + "/interno/estado")
    assert codigo == 200
    assert {"hora", "central", "wm_w", "openweather", "ws", "operarios", "riegos",
            "eventos", "errores"} <= set(datos)
    ws = datos["ws"][0]
    assert {"ws_id", "ubicacion", "estado", "registrada", "autenticada", "token",
            "error", "caudal", "volumen", "operario", "clima"} <= set(ws)
    texto = json.dumps(datos)
    assert c.claves.get("WS-04") not in texto            # nunca la clave


def test_interno_clima_y_alerta(web):
    c, prod, base = web
    datos = {"ciudad": "Oslo", "temp": -4, "lluvia": False, "alerta": True,
             "descripcion": "nieve"}
    assert llamar(base + "/interno/clima/WS-04", "PUT", datos,
                  cabeceras={"X-WM-IP": "88.0.0.1"})[0] == 200
    assert c.red.get("WS-04").estado_visible() == "FUERA_SERVICIO"
    assert c.estado_api()["wm_w"] is True
    assert llamar(base + "/interno/clima/WS-04/alerta", "DELETE")[0] == 200
    assert c.red.get("WS-04").estado_visible() == "DISPONIBLE"
    assert llamar(base + "/interno/clima/WS-99", "PUT", datos)[0] == 404
    assert llamar(base + "/interno/clima/openweather", "PUT",
                  {"ok": False, "detalle": "API key inválida"})[0] == 200
    alerta = next(e for e in c.bd.listar_auditoria() if e["accion"] == "ALERTA_CLIMA")
    assert alerta["quien"] == "WM_W" and alerta["ip"] == "88.0.0.1"


def test_interno_alta_y_baja_de_registry(web):
    c, _, base = web
    assert llamar(base + "/interno/ws/WS-20", "PUT", {"ubicacion": "Parque Nuevo"})[0] == 200
    assert c.red.get("WS-20").ubicacion == "Parque Nuevo"
    assert llamar(base + "/interno/ws/WS-20", "DELETE")[0] == 200
    assert not c.red.get("WS-20").registrada
    assert llamar(base + "/interno/ws/PEPE", "PUT", {"ubicacion": "x"})[0] == 400


def test_interno_auditoria_y_riegos(web):
    c, _, base = web
    regar(c)
    codigo, riegos = llamar(base + "/interno/riegos")
    assert codigo == 200 and riegos["en_curso"][0]["ws_id"] == "WS-04"
    codigo, eventos = llamar(base + "/interno/auditoria?limite=5")
    assert codigo == 200 and 0 < len(eventos) <= 5


def test_panel_restaurar_claves_con_su_clave(web):
    import base64
    c, _, base = web
    peticion = urllib.request.Request(
        base + "/api/orden", method="POST",
        data=json.dumps({"orden": "restaurar", "ws_id": "WS-04"}).encode(),
        headers={"Content-Type": "application/json",
                 "Authorization": "Basic " + base64.b64encode(b"x:panel").decode()})
    with urllib.request.urlopen(peticion, timeout=5) as r:
        assert r.status == 200
    assert c.red.get("WS-04").revocada
    # Con "Todas" no se permite.
    peticion = urllib.request.Request(
        base + "/api/orden", method="POST",
        data=json.dumps({"orden": "restaurar", "ws_id": "TODAS"}).encode(),
        headers={"Authorization": "Basic " + base64.b64encode(b"x:panel").decode()})
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(peticion, timeout=5)
    assert e.value.code == 400
