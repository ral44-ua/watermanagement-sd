"""
Tests del Engine (WM_WS_E) sin Kafka: con un Producer falso que guarda lo
que se publica, y con un Monitor falso hecho con sockets de verdad.

Comprueban los arreglos de la guía de corrección:
  - sin Monitor la estación queda AVERIADA (corta el riego y rechaza riegos);
  - el riego en curso se guarda en disco y se recupera tras una caída;
  - TELEMETRIA y FINISHED llevan fo_id y origen;
  - el aviso de DENEGADA para los riegos pedidos desde la WS.
Y los de la Release 2 (cifrado con la clave de la WS, LATIDO, clima):
  - todo lo que publica el Engine va cifrado; lo que recibe, también;
  - sin clave no se publica nada; si se revoca regando, el riego queda
    pendiente y se envía con la clave nueva;
  - la opción 'c' altera la clave ("mensajes no comprensibles") y la restaura;
  - PARADA_CLIMA deja terminar el riego y después no admite más hasta FIN_CLIMA.

Ejecutar desde la raíz:  python -m pytest tests/test_engine.py
"""

import json
import os
import socket
import threading
import time

import pytest

from common import mensajes as m
from common.cifrado import ErrorCifrado, abrir_sobre, cerrar_sobre, es_sobre, generar_clave
from common.protocol import ACK, ENQ, enviar_trama, leer_byte, recibir_trama
from tests.test_kafka_central import ProducerFalso
from WM_WS.WS_E import WM_WS_E
from WM_WS.WS_E.WM_WS_E import Engine

TEL = m.T_TELEMETRY
CLAVE = generar_clave()


class ProducerQueDescifra(ProducerFalso):
    """Guarda lo publicado DESCIFRADO con la clave que tiene CENTRAL ('clave').
    Así los tests de la Release 1 siguen leyendo "tipo", "motivo"... Lo que no
    se puede descifrar se guarda como tipo NO_COMPRENSIBLE."""

    def __init__(self, clave):
        super().__init__()
        self.clave = clave
        self.crudos = []             # lo que de verdad viaja por Kafka

    def produce(self, topic, key=None, value=None):
        sobre = json.loads(value)
        self.crudos.append(sobre)
        try:
            datos = abrir_sobre(self.clave, key.decode(), topic, sobre)
        except ErrorCifrado:
            datos = {"tipo": "NO_COMPRENSIBLE"}
        self.enviados.append((topic, key.decode(), datos))


class MsgFalso:
    """Mensaje de Kafka recibido, como los de confluent_kafka."""

    def __init__(self, valor, key="WS-04"):
        self._valor = json.dumps(valor).encode()
        self._key = key.encode()

    def value(self):
        return self._valor

    def key(self):
        return self._key


def de_central(orden, clave=CLAVE):
    """Lo que CENTRAL publicaría en wm.ws.commands para WS-04."""
    return MsgFalso(cerrar_sobre(clave, "WS-04", m.T_COMMANDS, orden))


@pytest.fixture
def engine(tmp_path):
    e = Engine(("127.0.0.1", 1), "falso:9092", dir_estado=str(tmp_path),
               producer=ProducerQueDescifra(CLAVE))
    e.ws_id = "WS-04"                      # normalmente lo da el Monitor (HELLO)
    e.clave = CLAVE                        # normalmente la da el Monitor (CLAVE#...)
    return e


def start(engine, req="r1", dur=30, fo="FO-12", origen="FO"):
    engine.atender_orden(m.start(req, "WS-04", fo, dur, origen))


def esperar(condicion, segundos=4):
    limite = time.time() + segundos
    while time.time() < limite:
        if condicion():
            return True
        time.sleep(0.05)
    return False


# ----------------------------------------------------- sin Monitor = AVERIADA
def test_sin_monitor_rechaza_el_start(engine):
    engine.monitor_perdido()
    start(engine)
    rechazo = engine.producer.ultimo(TEL, "START_REJECTED")
    assert rechazo["motivo"] == "AVERIADA"
    assert engine.riego is None


def test_sin_monitor_corta_el_riego_en_curso(engine):
    start(engine, dur=30)
    assert esperar(lambda: engine.producer.ultimo(TEL, "TELEMETRIA") is not None)
    riego = engine.riego
    engine.monitor_perdido()
    assert riego.terminado.wait(3)
    fin = engine.producer.ultimo(TEL, "FINISHED")
    assert fin["motivo"] == "DESCONEXION" and fin["fo_id"] == "FO-12"


def test_sin_monitor_no_deja_pedir_riego_manual(engine, monkeypatch, capsys):
    engine.monitor_perdido()
    # Si llegara a pedir la duración por teclado, el test fallaría.
    monkeypatch.setattr("builtins.input", lambda *a: pytest.fail("no debe preguntar"))
    engine.pedir_riego_manual()
    assert "AVERIADA" in capsys.readouterr().out
    assert engine.producer.tipos(m.T_REQUESTS) == []


def test_al_volver_el_monitor_admite_riegos(engine):
    engine.monitor_perdido()
    engine.monitor_recuperado()
    start(engine, dur=1)
    assert engine.producer.ultimo(TEL, "START_REJECTED") is None
    assert esperar(lambda: engine.producer.ultimo(TEL, "FINISHED") is not None)


def test_monitor_real_que_se_cae_deja_la_ws_averiada(engine):
    """Monitor falso con sockets de verdad: hace la presentación, manda
    HEALTH y después se "cae" (cierra el socket). El hilo de salud del Engine
    tiene que pasar a AVERIADA y, cuando el Monitor vuelve, recuperarse."""
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen()
    engine.dir_monitor = srv.getsockname()
    conexiones = []

    def monitor_falso():
        for _ in range(2):                         # se cae y vuelve una vez
            conn, _ = srv.accept()
            conexiones.append(conn)
            assert leer_byte(conn) == ENQ
            conn.sendall(ACK)
            assert recibir_trama(conn) == "HELLO"
            enviar_trama(conn, "ID#WS-04")
            enviar_trama(conn, "HEALTH")
            recibir_trama(conn)                    # OK#HEALTH
            if len(conexiones) == 1:
                conn.close()                       # ¡Ctrl+C en el Monitor!
        # Después sigue contestando como un Monitor sano hasta que acaben los
        # tests. Si no, el Engine perdería el Monitor otra vez y se pondría a
        # reintentar, ensuciando la salida de pytest con avisos.
        try:
            while True:
                time.sleep(1)
                enviar_trama(conn, "HEALTH")
                recibir_trama(conn)
        except OSError:
            pass

    # Se apunta cada cambio en vez de mirar engine.monitor_ok cada 50 ms: la
    # reconexión puede ser tan rápida (en Windows lo es) que el estado AVERIADA
    # dura menos de lo que tarda el test en volver a mirar.
    cambios = []
    perdido, recuperado = engine.monitor_perdido, engine.monitor_recuperado

    def apuntar_perdido():
        perdido()
        cambios.append(("perdido", engine.monitor_ok))

    def apuntar_recuperado():
        recuperado()
        cambios.append(("recuperado", engine.monitor_ok))

    engine.monitor_perdido = apuntar_perdido
    engine.monitor_recuperado = apuntar_recuperado

    threading.Thread(target=monitor_falso, daemon=True).start()
    sock = engine.conectar_monitor()
    threading.Thread(target=engine.hilo_salud, args=(sock,), daemon=True).start()
    # Tras la caída: AVERIADA (monitor_ok False). Al reconectar: otra vez bien.
    assert esperar(lambda: len(cambios) >= 2, 6)
    assert cambios[:2] == [("perdido", False), ("recuperado", True)]
    srv.close()


# ------------------------------------- riego en disco y recuperación tras caída
def test_el_riego_se_guarda_en_disco_y_se_borra_al_acabar(engine, tmp_path):
    ruta = tmp_path / "riego_WS-04.json"
    start(engine, dur=2)
    assert esperar(lambda: engine.producer.ultimo(TEL, "TELEMETRIA") is not None)
    datos = json.loads(ruta.read_text(encoding="utf-8"))
    assert datos["req_id"] == "r1" and datos["fo_id"] == "FO-12"
    assert datos["segundos"] >= 1 and datos["volumen_l"] > 0
    assert esperar(lambda: engine.producer.ultimo(TEL, "FINISHED") is not None)
    assert esperar(lambda: not ruta.exists(), 2)


def test_telemetria_y_finished_llevan_operario_y_origen(engine):
    start(engine, dur=1, fo=None, origen="CENTRAL")
    assert esperar(lambda: engine.producer.ultimo(TEL, "FINISHED") is not None)
    for tipo in ("TELEMETRIA", "FINISHED"):
        d = engine.producer.ultimo(TEL, tipo)
        assert d["origen"] == "CENTRAL" and d["fo_id"] is None


def test_recuperar_riego_tras_una_caida(engine, tmp_path):
    # Lo que dejaría en disco un Engine que muere a mitad de riego.
    (tmp_path / "riego_WS-04.json").write_text(json.dumps({
        "req_id": "r9", "ws_id": "WS-04", "fo_id": "FO-07", "origen": "FO",
        "duracion_s": 30, "volumen_l": 2.17, "segundos": 13}), encoding="utf-8")
    # Al arrancar todavía no hay clave: el riego pasa a pendiente.
    engine.clave = None
    engine.preparar_riego_caido()
    assert not (tmp_path / "riego_WS-04.json").exists()
    assert (tmp_path / "pendiente_WS-04.json").exists()
    assert engine.producer.enviados == []
    # Cuando el Monitor pasa la clave, sale su FINISHED.
    engine.recibir_clave(CLAVE)
    fin = engine.producer.ultimo(TEL, "FINISHED")
    assert fin == {**fin, "req_id": "r9", "motivo": "FUGA", "volumen_total_l": 2.17,
                   "duracion_s": 13, "fo_id": "FO-07", "origen": "FO"}
    assert not (tmp_path / "pendiente_WS-04.json").exists()
    assert engine.recuperar_riego_pendiente() is None   # ya no queda nada


def test_fichero_de_riego_roto_se_descarta(engine, tmp_path):
    (tmp_path / "riego_WS-04.json").write_text("{esto no es json", encoding="utf-8")
    engine.preparar_riego_caido()
    assert engine.recuperar_riego_pendiente() is None
    assert engine.producer.enviados == []
    assert not os.path.exists(tmp_path / "riego_WS-04.json")


# ---------------------------------------------------- avisos de CENTRAL a la WS
def test_denegada_de_un_riego_pedido_desde_la_ws(engine, capsys):
    engine.atender_orden(m.denegada("r1", None, "WS-04", "WS-04 en FUGA"))
    salida = capsys.readouterr().out
    assert "[DENEGADA]" in salida and "WS-04 en FUGA" in salida


def test_sin_central_no_deja_pedir_riego_manual(engine, monkeypatch, capsys):
    engine.vigia.seg = 0                    # CENTRAL "callada" desde el principio
    monkeypatch.setattr("builtins.input", lambda *a: pytest.fail("no debe preguntar"))
    engine.pedir_riego_manual()
    assert "Imposible conectar con WM_Central" in capsys.readouterr().out
    assert engine.producer.tipos(m.T_REQUESTS) == []


# ============================== Release 2 ==============================

# ------------------------------------------------------------ cifrado
def test_todo_lo_publicado_va_cifrado(engine):
    start(engine, dur=1)
    assert esperar(lambda: engine.producer.ultimo(TEL, "FINISHED") is not None)
    assert engine.producer.crudos
    for sobre in engine.producer.crudos:
        assert es_sobre(sobre) and set(sobre) == {"v", "ws_id", "datos"}
        assert "FO-12" not in json.dumps(sobre)         # nada en claro
    assert engine.producer.tipos(TEL) == ["STARTED", "TELEMETRIA", "FINISHED"]


def test_sin_clave_no_se_publica_ni_se_riega(engine, monkeypatch, capsys):
    engine.clave = None
    assert engine.empezar_riego("r1", 5) == "SIN_CLAVE"
    assert not engine.publicar(TEL, m.latido("WS-04"))
    assert engine.producer.enviados == []
    monkeypatch.setattr("builtins.input", lambda *a: pytest.fail("no debe preguntar"))
    engine.pedir_riego_manual()
    assert "no hay clave" in capsys.readouterr().out


def test_ordenes_cifradas_de_central(engine):
    orden = engine.descifrar(de_central(m.start("r1", "WS-04", "FO-12", 5)))
    assert orden["tipo"] == "START" and orden["fo_id"] == "FO-12"


def test_mensajes_no_comprensibles_y_recuperacion(engine, capsys):
    otra = generar_clave()
    assert engine.descifrar(de_central(m.latido("WS-04"), clave=otra)) is None
    assert engine.descifrar(de_central(m.latido("WS-04"), clave=otra)) is None
    assert engine.descifrar(MsgFalso(m.start("r1", "WS-04", "FO-12", 5))) is None  # en claro
    salida = capsys.readouterr().out
    assert salida.count("Mensajes con WM_Central no comprensibles") == 1     # solo una vez
    assert engine.vigia.disponible()          # CENTRAL está, aunque no se la entienda
    assert engine.descifrar(de_central(m.latido("WS-04"))) is not None
    assert "vuelven a ser comprensibles" in capsys.readouterr().out


def test_el_latido_de_central_trae_su_hora(engine):
    engine.vigia.seg = 0.5
    time.sleep(0.6)
    assert not engine.vigia.disponible()
    latido = m.latido("WS-04")
    latido["ts"] = "2099-01-01T00:00:00+00:00"
    engine.atender_orden(engine.descifrar(de_central(latido)))
    assert engine.vigia.disponible()
    assert engine.reloj.ahora().startswith("2099-01-01")


def test_hilo_latido(engine, monkeypatch):
    monkeypatch.setattr(WM_WS_E, "INTERVALO_LATIDO", 0.05)
    threading.Thread(target=engine.hilo_latido, daemon=True).start()
    assert esperar(lambda: engine.producer.ultimo(TEL, "LATIDO") is not None, 2)
    engine.saliendo.set()


# ------------------------------------------------- alterar y restaurar ('c')
def test_alterar_y_restaurar_la_clave(engine, capsys):
    engine.alternar_clave()
    assert "ALTERADA" in capsys.readouterr().out
    engine.publicar(TEL, m.latido("WS-04"))
    assert engine.producer.enviados[-1][2]["tipo"] == "NO_COMPRENSIBLE"
    assert engine.descifrar(de_central(m.latido("WS-04"))) is None   # ni ella a nosotros
    engine.alternar_clave()
    assert engine.clave == CLAVE
    engine.publicar(TEL, m.latido("WS-04"))
    assert engine.producer.enviados[-1][2]["tipo"] == "LATIDO"


def test_una_clave_nueva_quita_la_alterada(engine):
    engine.alternar_clave()
    nueva = generar_clave()
    engine.recibir_clave(nueva)
    assert engine.clave == nueva and engine.clave_buena is None


# ------------------------------------------------- clave revocada regando
def test_clave_revocada_regando_el_riego_queda_pendiente(engine, tmp_path, capsys):
    start(engine, dur=30)
    assert esperar(lambda: engine.producer.ultimo(TEL, "TELEMETRIA") is not None)
    riego = engine.riego
    engine.quitar_clave()                                   # SINCLAVE del Monitor
    assert riego.terminado.wait(3)
    assert engine.producer.ultimo(TEL, "FINISHED") is None  # no se pudo enviar
    pendiente = json.loads((tmp_path / "pendiente_WS-04.json").read_text(encoding="utf-8"))
    assert pendiente["motivo"] == "CLAVE_REVOCADA" and pendiente["segundos"] >= 1
    assert not (tmp_path / "riego_WS-04.json").exists()
    assert "FUERA DE SERVICIO" in capsys.readouterr().out

    nueva = generar_clave()                                 # opción 3 del Monitor
    engine.producer.clave = nueva                           # CENTRAL tiene la nueva
    engine.recibir_clave(nueva)
    fin = engine.producer.ultimo(TEL, "FINISHED")
    assert fin["motivo"] == "CLAVE_REVOCADA" and fin["fo_id"] == "FO-12"
    assert fin["volumen_total_l"] == pendiente["volumen_l"]
    assert not (tmp_path / "pendiente_WS-04.json").exists()


def test_la_clave_llega_por_el_socket_del_monitor(engine):
    lado_monitor, lado_engine = socket.socketpair()
    lado_monitor.settimeout(5)
    lado_engine.settimeout(5)
    engine.clave = None
    threading.Thread(target=engine.hilo_salud, args=(lado_engine,), daemon=True).start()
    enviar_trama(lado_monitor, f"CLAVE#{CLAVE}")
    enviar_trama(lado_monitor, "HEALTH")
    assert recibir_trama(lado_monitor) == "OK#HEALTH"
    assert engine.clave == CLAVE
    enviar_trama(lado_monitor, "SINCLAVE")
    enviar_trama(lado_monitor, "HEALTH")
    assert recibir_trama(lado_monitor) == "OK#HEALTH"
    assert engine.clave is None


# ------------------------------------------------------------- clima
def test_parada_clima_deja_terminar_el_riego(engine):
    start(engine, req="r1", dur=2)
    engine.atender_orden(m.parada_clima("WS-04"))
    assert esperar(lambda: engine.producer.ultimo(TEL, "FINISHED") is not None)
    assert engine.producer.ultimo(TEL, "FINISHED")["motivo"] == "TIEMPO"    # no se corta
    start(engine, req="r2", dur=1)
    assert engine.producer.ultimo(TEL, "START_REJECTED")["motivo"] == "ALERTA_CLIMA"
    engine.atender_orden(m.fin_clima("WS-04"))
    start(engine, req="r3", dur=1)
    assert esperar(lambda: engine.producer.ultimo(TEL, "STARTED")["req_id"] == "r3")


def test_parada_clima_no_quita_un_bloqueo(engine):
    engine.atender_orden(m.block("WS-04"))
    engine.atender_orden(m.parada_clima("WS-04"))
    engine.atender_orden(m.fin_clima("WS-04"))
    start(engine)
    assert engine.producer.ultimo(TEL, "START_REJECTED")["motivo"] == "BLOQUEADA"
