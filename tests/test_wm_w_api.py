"""
Cadena completa del clima con las piezas reales:
  OpenWeather FALSO (Flask) -> WM_W -> API_Central -> CENTRAL (API interna)

El OpenWeather falso devuelve la temperatura que diga cada test, con el
mismo formato JSON que el de verdad ("main": {"temp": ...}, "weather": [...]),
y puede simular los errores: API key mala (401), ciudad inexistente (404) y
límite de consultas (429).

Se llama a WM_W.ciclo() a mano (en vez de esperar 4 s) para que los tests
sean rápidos y no dependan de tiempos.

Ejecutar desde la raíz:  python -m pytest tests/test_wm_w_api.py
"""
import os
import threading

import pytest
import requests
from flask import Flask, jsonify, request
from werkzeug.serving import make_server

from API_Central.API_Central import crear_app
from tests.test_kafka_central import ProducerFalso
from WM_Central.WM_Central import Central
from WM_Central.db import BD
from WM_Central.estados import Red
from WM_Central.kafka_central import KafkaCentral
from WM_Central.panel_web import PanelWeb
from WM_W.WM_W import OficinaClima, escribir_ciudades, leer_ciudades

INTERNA = "interna-de-prueba"
API_KEY = "api-key-de-wm-w"
OW_KEY = "ow-key-buena"


def servir(app):
    srv = make_server("127.0.0.1", 0, app, threaded=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_port}"


@pytest.fixture
def mundo(tmp_path):
    # --- OpenWeather falso: el tiempo de cada ciudad lo deciden los tests ---
    tiempo = {"Alicante": (15.0, "Clear", "cielo claro"), "Oslo": (-6.0, "Snow", "nieve")}
    contador = {"consultas": 0, "forzar": None}
    ow = Flask("openweather_falso")

    @ow.get("/weather")
    def weather():
        contador["consultas"] += 1
        if contador["forzar"]:
            return jsonify(cod=contador["forzar"]), contador["forzar"]
        if request.args.get("appid") != OW_KEY:
            return jsonify(cod=401, message="Invalid API key"), 401
        ciudad = request.args["q"].split(",")[0]
        if ciudad not in tiempo:
            return jsonify(cod="404", message="city not found"), 404
        temp, main, desc = tiempo[ciudad]
        datos = {"name": ciudad, "main": {"temp": temp},
                 "weather": [{"main": main, "description": desc}]}
        if main == "Rain":
            datos["rain"] = {"1h": 0.5}
        return jsonify(datos)

    srv_ow, url_ow = servir(ow)

    # --- CENTRAL real (sin sockets) con dos WS autenticadas ---
    bd = BD(str(tmp_path / "c.db"))
    bd.inicializar()
    central = Central(bd, Red())
    prod = ProducerFalso(central)
    central.kafka = KafkaCentral(central, "falso:9092", producer=prod)
    for ws in ("WS-04", "WS-05"):
        bd.registrar_ws(ws, "Parque")
        est = central.red.agregar(ws, "Parque")
        central.claves.obtener_o_crear(ws)
        central.aplicar(est, est.autenticada)
    puerto = PanelWeb(central, 0, clave_interna=INTERNA).arrancar()

    # --- API_Central real ---
    srv_api, url_api = servir(crear_app(f"http://127.0.0.1:{puerto}", INTERNA, API_KEY))

    ruta = str(tmp_path / "ciudades.txt")
    escribir_ciudades(ruta, {"WS-04": "Alicante,ES", "WS-05": "Alicante,ES"})
    oficina = OficinaClima(url_api, API_KEY, ruta, OW_KEY, url_ow + "/weather")
    yield {"central": central, "prod": prod, "oficina": oficina, "tiempo": tiempo,
           "contador": contador, "ruta": ruta, "url_api": url_api}
    srv_ow.shutdown()
    srv_api.shutdown()


def estado(mundo, ws):
    return mundo["central"].red.get(ws).estado_visible()


def test_buen_tiempo_y_una_consulta_por_ciudad(mundo):
    mundo["oficina"].ciclo()
    assert mundo["contador"]["consultas"] == 1          # 2 WS, 1 ciudad
    c = mundo["central"].red.get("WS-04").clima
    assert c["temp"] == 15.0 and not c["alerta"]
    assert estado(mundo, "WS-04") == "DISPONIBLE"
    assert mundo["central"].estado_api()["wm_w"] is True


def test_cambio_de_ciudad_en_caliente_a_una_helada_y_vuelta(mundo):
    of = mundo["oficina"]
    of.ciclo()
    of.cambiar_ciudad("WS-05", "Oslo,NO")               # opción 2 del menú
    of.ciclo()
    assert estado(mundo, "WS-05") == "FUERA_SERVICIO"
    assert estado(mundo, "WS-04") == "DISPONIBLE"
    assert "PARADA_CLIMA" in mundo["prod"].tipos("wm.ws.commands", "WS-05")
    # Se edita el fichero a mano (como haría el profesor) y vuelve el buen tiempo.
    escribir_ciudades(mundo["ruta"], {"WS-04": "Alicante,ES", "WS-05": "Alicante,ES"})
    of.ciclo()                                          # se ve aunque sea en el mismo ms
    assert estado(mundo, "WS-05") == "DISPONIBLE"
    assert "FIN_CLIMA" in mundo["prod"].tipos("wm.ws.commands", "WS-05")


def test_cambio_con_la_misma_hora_de_modificacion_tambien_se_ve(mundo):
    # En Windows dos escrituras seguidas pueden quedar con la misma hora de
    # modificación. Se fuerza aquí con os.utime: el cambio se tiene que ver
    # igual (antes se comparaba la hora y se perdía).
    of = mundo["oficina"]
    of.ciclo()
    antes = os.stat(mundo["ruta"])
    of.cambiar_ciudad("WS-04", "Oslo,NO")
    os.utime(mundo["ruta"], ns=(antes.st_atime_ns, antes.st_mtime_ns))
    of.ciclo()
    assert estado(mundo, "WS-04") == "FUERA_SERVICIO"


def test_linea_mal_escrita_se_avisa_una_vez(mundo, capsys):
    of = mundo["oficina"]
    with open(mundo["ruta"], "a", encoding="utf-8") as f:
        f.write("esto no es una linea valida\n")
    for _ in range(3):
        of.ciclo()
    assert capsys.readouterr().out.count("no se entiende") == 1
    assert estado(mundo, "WS-04") == "DISPONIBLE"       # las buenas siguen


def test_lluvia_tambien_es_alerta(mundo):
    mundo["tiempo"]["Alicante"] = (12.0, "Rain", "lluvia ligera")
    mundo["oficina"].ciclo()
    assert estado(mundo, "WS-04") == "FUERA_SERVICIO"
    assert mundo["central"].red.get("WS-04").clima["lluvia"]


@pytest.mark.parametrize("codigo", [401, 429, 500])
def test_errores_de_openweather_no_quitan_la_alerta(mundo, codigo):
    of = mundo["oficina"]
    of.cambiar_ciudad("WS-04", "Oslo,NO")
    of.ciclo()
    assert estado(mundo, "WS-04") == "FUERA_SERVICIO"
    mundo["contador"]["forzar"] = codigo
    of.ciclo()
    assert estado(mundo, "WS-04") == "FUERA_SERVICIO"   # sin datos no es buen tiempo
    assert mundo["central"].estado_api()["openweather"] is False


def test_ciudad_inexistente_se_avisa(mundo):
    of = mundo["oficina"]
    of.cambiar_ciudad("WS-04", "Ciudadquenoexiste")
    of.ciclo()
    assert "ciudad no encontrada" in mundo["central"].openweather["detalle"]


def test_quitar_una_ws_le_quita_la_alerta(mundo):
    of = mundo["oficina"]
    of.cambiar_ciudad("WS-04", "Oslo,NO")
    of.ciclo()
    of.cambiar_ciudad("WS-04", None)
    of.ciclo()
    assert estado(mundo, "WS-04") == "DISPONIBLE"
    assert mundo["central"].red.get("WS-04").clima is None


def test_quitar_una_ws_borra_su_clima_en_central(mundo):
    # Antes CENTRAL se quedaba con el último clima y el Front lo seguía
    # enseñando como si fuera de ahora.
    of = mundo["oficina"]
    of.ciclo()
    assert mundo["central"].red.get("WS-04").clima["ciudad"] == "Alicante"
    of.cambiar_ciudad("WS-04", None)                    # opción 3 del menú
    of.ciclo()
    ws = {w["ws_id"]: w for w in mundo["central"].estado_api()["ws"]}
    assert ws["WS-04"]["clima"] is None
    assert ws["WS-05"]["clima"]["ciudad"] == "Alicante"  # la otra sigue


def test_quitar_con_api_central_caida_se_avisa_al_volver(mundo):
    of = mundo["oficina"]
    of.ciclo()
    url_buena = of.url_api
    of.url_api = "http://127.0.0.1:1"                   # nadie escucha aquí
    of.cambiar_ciudad("WS-04", None)
    of.ciclo()
    assert mundo["central"].red.get("WS-04").clima is not None   # no le ha llegado
    of.url_api = url_buena
    of.ciclo()
    assert mundo["central"].red.get("WS-04").clima is None
    assert not of.por_quitar


def test_quitar_y_volver_a_poner_antes_de_avisar_no_la_quita(mundo):
    of = mundo["oficina"]
    of.ciclo()
    of.cambiar_ciudad("WS-04", None)
    of.recargar_si_cambia()                             # se apunta para quitar
    of.cambiar_ciudad("WS-04", "Alicante,ES")           # y se vuelve a poner
    of.ciclo()
    assert mundo["central"].red.get("WS-04").clima["ciudad"] == "Alicante"


def test_api_central_caida_y_vuelta_reenvia_el_estado(mundo, capsys):
    of = mundo["oficina"]
    url_buena = of.url_api
    of.url_api = "http://127.0.0.1:1"                   # nadie escucha aquí
    of.cambiar_ciudad("WS-04", "Oslo,NO")
    of.ciclo()
    assert "Imposible conectar con API_Central" in capsys.readouterr().out
    assert estado(mundo, "WS-04") == "DISPONIBLE"       # no le ha llegado
    of.url_api = url_buena
    of.ciclo()
    assert estado(mundo, "WS-04") == "FUERA_SERVICIO"   # al volver, se reenvía


def test_api_central_lectura_publica_y_escritura_con_clave(mundo):
    url = mundo["url_api"]
    r = requests.get(url + "/estado", timeout=5)
    assert r.status_code == 200 and r.json()["central"] is True
    assert r.headers["Access-Control-Allow-Origin"] == "*"        # para el Front
    assert requests.get(url + "/ws/WS-04", timeout=5).json()["ws_id"] == "WS-04"
    assert requests.get(url + "/ws/WS-99", timeout=5).status_code == 404
    assert requests.get(url + "/operarios", timeout=5).status_code == 200
    assert requests.get(url + "/riegos", timeout=5).status_code == 200
    assert requests.get(url + "/auditoria?limite=3", timeout=5).status_code == 200
    datos = {"ciudad": "x", "temp": -1, "lluvia": False, "alerta": True, "descripcion": ""}
    assert requests.put(url + "/clima/WS-04", json=datos, timeout=5).status_code == 401
    assert requests.put(url + "/clima/WS-04", json={"temp": "frío", "alerta": True},
                        headers={"Authorization": f"Bearer {API_KEY}"},
                        timeout=5).status_code == 400
    # Quitar el clima de una WS: solo WM_W (con clave), y la WS tiene que existir.
    con_clave = {"Authorization": f"Bearer {API_KEY}"}
    assert requests.delete(url + "/clima/WS-04", timeout=5).status_code == 401
    assert requests.delete(url + "/clima/WS-04", headers=con_clave, timeout=5).status_code == 200
    assert requests.delete(url + "/clima/WS-99", headers=con_clave, timeout=5).status_code == 404


def test_api_central_con_central_caida_da_503(tmp_path):
    app = crear_app("http://127.0.0.1:1", INTERNA, API_KEY)
    r = app.test_client().get("/estado")
    assert r.status_code == 503 and r.get_json()["central"] is False


def test_lectura_del_fichero_tolera_lineas_malas(tmp_path):
    ruta = tmp_path / "c.txt"
    ruta.write_text("# comentario\nWS-04 = Alicante,ES\nesto no vale\nWS-7=Oslo # nota\n",
                    encoding="utf-8")
    assert leer_ciudades(str(ruta)) == {"WS-04": "Alicante,ES", "WS-7": "Oslo"}
