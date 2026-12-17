"""
Tests de los arreglos del FO y del vigilante de CENTRAL (sin Kafka).

  - colocar_offsets: los avisos del operario siguen donde los dejó su grupo
    (así ve el RESUMEN que llegó mientras estaba cerrado); el estado de la
    red se lee desde el final.
  - Los avisos atrasados se marcan como [PENDIENTE].
  - Con CENTRAL caída no se envían peticiones y se avisa.

Ejecutar desde la raíz:  python -m pytest tests/test_fo_resiliencia.py
"""

from datetime import datetime, timedelta, timezone

from confluent_kafka import OFFSET_END, OFFSET_INVALID, TopicPartition

import WM_FO.WM_FO as wm_fo
from common import mensajes as m
from common.utilidades import VigiaCentral
from tests.test_kafka_central import ProducerFalso


class ConsumerFalso:
    def __init__(self):
        self.asignadas = None

    def assign(self, particiones):
        self.asignadas = particiones


class Reloj:
    """Reloj que avanza solo cuando el test quiere."""
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def fo_de_prueba():
    return wm_fo.FO("FO-12", "falso:9092", producer=ProducerFalso(), ip="10.0.0.1")


# --------------------------------------------------------------- offsets
def test_avisos_desde_lo_guardado_y_estado_desde_el_final():
    consumer = ConsumerFalso()
    parts = [TopicPartition(m.T_NOTIFICATIONS, 0), TopicPartition(m.T_NOTIFICATIONS, 1),
             TopicPartition(m.T_STATUS, 0)]
    wm_fo.colocar_offsets(consumer, parts)
    por_topic = {(p.topic, p.partition): p.offset for p in consumer.asignadas}
    # Sin tocar = Kafka usa el offset que tenga guardado el grupo wm-fo-FO-12.
    assert por_topic[(m.T_NOTIFICATIONS, 0)] == OFFSET_INVALID
    assert por_topic[(m.T_NOTIFICATIONS, 1)] == OFFSET_INVALID
    assert por_topic[(m.T_STATUS, 0)] == OFFSET_END


# ------------------------------------------------- avisos atrasados (PENDIENTE)
def test_resumen_atrasado_se_marca_pendiente(capsys):
    fo = fo_de_prueba()
    viejo = m.resumen("r1", "FO-12", "WS-04", "TIEMPO", 5.0, 30)
    viejo["ts"] = (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat()
    fo.mostrar_notificacion(viejo)
    assert "[PENDIENTE] [WS-04] RESUMEN" in capsys.readouterr().out


def test_resumen_actual_no_se_marca(capsys):
    fo = fo_de_prueba()
    fo.mostrar_notificacion(m.resumen("r1", "FO-12", "WS-04", "TIEMPO", 5.0, 30))
    salida = capsys.readouterr().out
    assert "RESUMEN" in salida and "PENDIENTE" not in salida


# ---------------------------------------------------------- CENTRAL caída
def test_vigia_detecta_caida_y_vuelta(capsys):
    reloj = Reloj()
    v = VigiaCentral(seg_sin_central=15, reloj=reloj)
    assert v.disponible()                     # recién arrancado: aún no se sabe
    reloj.t += 16                             # 16 s sin ESTADO_RED
    assert not v.disponible()
    v.comprobar()
    v.comprobar()                             # el aviso sale una sola vez
    salida = capsys.readouterr().out
    assert salida.count("Imposible conectar con WM_Central") == 1
    v.latido()                                # vuelve a llegar ESTADO_RED
    assert v.disponible()
    v.comprobar()
    assert "vuelve a estar disponible" in capsys.readouterr().out
    reloj.t += 10
    assert v.disponible()                     # 10 s < 15 s
    reloj.t += 6
    assert not v.disponible()


def test_fo_no_envia_peticiones_con_central_caida(capsys):
    fo = fo_de_prueba()
    reloj = Reloj()
    fo.vigia = VigiaCentral(reloj=reloj)
    reloj.t += 20
    assert fo.pedir_riego("WS-04", 10, "r1") is False
    assert fo.producer.enviados == []
    assert "Imposible conectar con WM_Central" in capsys.readouterr().out
    fo.vigia.latido()
    assert fo.pedir_riego("WS-04", 10, "r2") is True
    assert fo.producer.tipos(m.T_REQUESTS, "WS-04") == ["SOLICITUD_RIEGO"]


def test_modo_fichero_no_se_queda_esperando_con_central_caida(tmp_path, monkeypatch):
    fo = fo_de_prueba()
    fo.vigia.seg = 0                          # CENTRAL callada
    monkeypatch.setattr(wm_fo, "PAUSA_ENTRE_PETICIONES", 0)
    ruta = tmp_path / "p.txt"
    ruta.write_text("WS-04#30\nWS-11#30\n", encoding="utf-8")
    inicio = datetime.now()
    fo.modo_fichero(str(ruta))
    # Sin el arreglo esperaría 30 + 60 s por petición.
    assert (datetime.now() - inicio).total_seconds() < 3
    assert fo.producer.enviados == []


def test_modo_fichero_espera_el_final_y_4_s_entre_peticiones(tmp_path, monkeypatch):
    """Enunciado: envía la primera, y tras su conclusión (éxito o fracaso)
    espera 4 s y pide la siguiente. Una CENTRAL falsa deniega la primera y
    acepta la segunda (con su RESUMEN)."""
    import threading
    fo = fo_de_prueba()
    fo.vigia.latido()                         # CENTRAL viva
    eventos = []
    monkeypatch.setattr(wm_fo.time, "sleep", lambda s: eventos.append(("pausa", s)))
    enviar = fo.producer.produce

    def produce(topic, key=None, value=None):
        enviar(topic, key, value)
        pet = fo.producer.enviados[-1][2]
        eventos.append(("envía", pet["ws_id"]))

        def contestar():                      # CENTRAL contesta desde otro hilo
            if pet["ws_id"] == "WS-04":
                n = [m.denegada(pet["req_id"], "FO-12", "WS-04", "Estación ocupada")]
            else:
                n = [m.aceptada(pet["req_id"], "FO-12", "WS-11"),
                     m.resumen(pet["req_id"], "FO-12", "WS-11", "FIN", 1.5, 5)]
            for x in n:
                eventos.append(("contesta", x["tipo"]))
                fo.mostrar_notificacion(x)
        threading.Thread(target=contestar).start()

    monkeypatch.setattr(fo.producer, "produce", produce)
    ruta = tmp_path / "p.txt"
    ruta.write_text("WS-04#5\nWS-11#5\n", encoding="utf-8")
    fo.modo_fichero(str(ruta))
    assert eventos == [("envía", "WS-04"), ("contesta", "DENEGADA"),
                       ("pausa", 4),
                       ("envía", "WS-11"), ("contesta", "ACEPTADA"), ("contesta", "RESUMEN")]


# ------------------------------------------------ reloj del PC desajustado
def _hace(**kw):
    return (datetime.now(timezone.utc) - timedelta(**kw))


def test_peticion_se_sella_con_la_hora_de_central(monkeypatch):
    """Lo que pasó en el laboratorio: el PC del operario iba una hora
    atrasado y CENTRAL descartaba sus peticiones (ts de hace 3600 s).
    Con el estado de la red, el FO aprende la hora de CENTRAL y la usa."""
    fo = fo_de_prueba()
    fo.vigia.latido()
    # Este PC va una hora atrasado: visto desde aquí, CENTRAL va una hora por delante.
    estado = m.estado_red([])
    estado["ts"] = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(timespec="seconds")
    fo.guardar_estado(estado)

    assert fo.pedir_riego("WS-04", 10, "r1")
    _, _, peticion = fo.producer.enviados[-1]
    ts = datetime.fromisoformat(peticion["ts"])
    # El ts enviado es la hora de CENTRAL (1 h más que el reloj local), ±2 s.
    diferencia = (ts - datetime.now(timezone.utc)).total_seconds()
    assert abs(diferencia - 3600) <= 2


def test_sin_estado_de_la_red_se_usa_la_hora_del_pc():
    fo = fo_de_prueba()
    fo.vigia.latido()
    assert fo.pedir_riego("WS-04", 10, "r1")
    ts = datetime.fromisoformat(fo.producer.enviados[-1][2]["ts"])
    assert abs((ts - datetime.now(timezone.utc)).total_seconds()) <= 2


def test_reloj_se_queda_con_el_estado_que_menos_tardo():
    """Un estado que llega con retraso daría un desfase más pequeño: se ignora."""
    reloj = wm_fo.RelojCentral()
    reloj.ajustar(_hace(seconds=1).isoformat())      # tardó 1 s en llegar
    reloj.ajustar(_hace(seconds=20).isoformat())     # este llegó con 20 s de retraso
    assert abs(reloj.desfase.total_seconds() + 1) < 0.5
    reloj.ajustar("no es una fecha")                 # no rompe nada
    reloj.ajustar(None)
    assert abs(reloj.desfase.total_seconds() + 1) < 0.5


def test_pendiente_con_el_reloj_del_pc_atrasado(capsys):
    """Con el PC una hora atrasado, un aviso recién enviado por CENTRAL trae
    un ts una hora 'en el futuro': no es pendiente. Uno de antes de arrancar, sí."""
    fo = fo_de_prueba()
    central_ahora = datetime.now(timezone.utc) + timedelta(hours=1)
    fo.reloj.ajustar(central_ahora.isoformat())
    nuevo = m.resumen("r1", "FO-12", "WS-04", "TIEMPO", 5.0, 30)
    nuevo["ts"] = central_ahora.isoformat(timespec="seconds")
    viejo = dict(nuevo, ts=(central_ahora - timedelta(minutes=2)).isoformat(timespec="seconds"))
    assert not fo.es_pendiente(nuevo)
    assert fo.es_pendiente(viejo)


def test_engine_tiene_el_mismo_reloj():
    import WM_WS.WS_E.WM_WS_E as wm_e
    reloj = wm_e.RelojCentral()
    reloj.ajustar((datetime.now(timezone.utc) + timedelta(hours=1)).isoformat())
    ts = datetime.fromisoformat(reloj.ahora())
    assert abs((ts - datetime.now(timezone.utc)).total_seconds() - 3600) <= 2


# ------------------------------------------------------- Release 2: IP del FO
def test_la_peticion_lleva_la_ip_del_fo():
    fo = wm_fo.FO("FO-12", "falso:9092", producer=ProducerFalso(), ip="192.168.1.77")
    fo.vigia.latido()
    assert fo.pedir_riego("WS-04", 10, "r1")
    _, clave, peticion = fo.producer.enviados[-1]
    assert clave == "WS-04" and peticion["ip"] == "192.168.1.77"
    assert set(peticion) >= {"req_id", "origen", "fo_id", "ws_id", "duracion_s", "ip"}


def test_sin_ip_se_calcula_hacia_el_broker():
    fo = wm_fo.FO("FO-12", "127.0.0.1:9092", producer=ProducerFalso())
    assert fo.ip == "127.0.0.1"
