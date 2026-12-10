"""Tests de la lectura de peticiones del FO (no necesitan Kafka)."""
import pytest

from WM_FO.WM_FO import leer_fichero, leer_peticion


def test_peticion_valida():
    assert leer_peticion("WS-04#30") == ("WS-04", 30)


def test_peticion_con_espacios_y_salto_de_linea():
    assert leer_peticion("  WS-11 # 8 \n") == ("WS-11", 8)


@pytest.mark.parametrize("linea", ["WS-04 30", "WS-04\t30", "WS-04;30", "WS-04, 30"])
def test_peticion_con_otros_separadores(linea):
    # El enunciado no fija el formato: se admiten los separadores habituales.
    assert leer_peticion(linea) == ("WS-04", 30)


def test_fichero_del_bloc_de_notas_con_bom(tmp_path):
    # El Bloc de notas de Windows guarda con BOM: la primera línea debe valer.
    ruta = tmp_path / "bom.txt"
    ruta.write_text("WS-04#10\nWS-11#8\n", encoding="utf-8-sig")
    assert leer_fichero(str(ruta)) == [("WS-04", 10), ("WS-11", 8)]


@pytest.mark.parametrize("linea", [
    "WS04#30",       # sin guion: no coincidiría con la clave de Kafka
    "WS-04",          # falta la duración
    "WS-04#0",        # duración 0
    "WS-04#-5",       # negativa
    "WS-04#diez",     # no es un número
    "WS-04#30#x",     # campos de más
])
def test_peticiones_invalidas(linea):
    with pytest.raises(ValueError):
        leer_peticion(linea)


def test_fichero_salta_comentarios_vacias_y_erroneas(tmp_path):
    ruta = tmp_path / "peticiones.txt"
    ruta.write_text("# comentario\n\nWS-04#10\nmal\nWS-11#8\n", encoding="utf-8")
    assert leer_fichero(str(ruta)) == [("WS-04", 10), ("WS-11", 8)]


def test_opcion_3_del_menu_lanza_un_fichero(tmp_path, monkeypatch):
    """Con el FO ya en marcha, la opción 3 pide la ruta y lanza el fichero."""
    import WM_FO.WM_FO as wm_fo
    from tests.test_kafka_central import ProducerFalso

    fo = wm_fo.FO("FO-12", "falso:9092", producer=ProducerFalso(), ip="10.0.0.1")
    lanzados = []
    monkeypatch.setattr(fo, "modo_fichero", lanzados.append)
    teclas = iter(["3", "  mis.txt  ", "3", "", "q"])
    monkeypatch.setattr("builtins.input", lambda *a: next(teclas))
    fo.bucle_teclado()
    # La primera vez lanza el fichero (sin espacios); la segunda, sin ruta, no.
    assert lanzados == ["mis.txt"]
