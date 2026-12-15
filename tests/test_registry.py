"""Tests de WM_Registry con el cliente de pruebas de Flask (sin abrir puertos)."""
import pytest

from common.credenciales import TokenInvalido, verificar_token
from WM_Registry.WM_Registry import crear_app

CLAVE = "clave-de-api-de-prueba"
SECRETO = "secreto-solo-para-los-tests-0123456789"
CABECERA = {"Authorization": f"Bearer {CLAVE}"}


@pytest.fixture
def cliente(tmp_path):
    app = crear_app(str(tmp_path / "registry.db"), CLAVE, SECRETO, duracion_s=60)
    return app.test_client()


def alta(cliente, ws_id="WS-04", ubicacion="River Park"):
    return cliente.put(f"/ws/{ws_id}", json={"ubicacion": ubicacion}, headers=CABECERA)


# ------------------------------------------------------------ configuración
def test_no_arranca_sin_clave_o_con_secreto_debil(tmp_path):
    with pytest.raises(ValueError):
        crear_app(str(tmp_path / "a.db"), "", SECRETO)
    with pytest.raises(ValueError):
        crear_app(str(tmp_path / "b.db"), CLAVE, "corto")


# ------------------------------------------------------------ autenticación
def test_vivo_sin_clave(cliente):
    r = cliente.get("/").json
    assert r["ok"] is True and r["servicio"] == "WM_Registry"


@pytest.mark.parametrize("cabecera", [{}, {"Authorization": "Bearer mala"},
                                      {"Authorization": CLAVE},
                                      {"Authorization": "Bearer ñ"}])
def test_sin_clave_correcta_401(cliente, cabecera):
    for metodo, ruta in (("get", "/ws"), ("get", "/ws/WS-04"), ("put", "/ws/WS-04"),
                         ("put", "/ws/WS-04/token"), ("delete", "/ws/WS-04")):
        r = getattr(cliente, metodo)(ruta, json={"ubicacion": "x"}, headers=cabecera)
        assert r.status_code == 401, (metodo, ruta)
    assert alta(cliente).status_code == 201      # no se dio de alta nada


# ---------------------------------------------------------------- alta
def test_alta_devuelve_token_valido_para_centrales(cliente):
    r = alta(cliente)
    assert r.status_code == 201
    assert r.json["ws_id"] == "WS-04" and r.json["ubicacion"] == "River Park"
    datos = verificar_token(r.json["token"], SECRETO, "WS-04")
    assert datos["exp"] - datos["iat"] == 60
    assert r.json["expira"].endswith("+00:00")


def test_alta_repetida_409(cliente):
    alta(cliente)
    r = alta(cliente, ubicacion="Otro sitio")
    assert r.status_code == 409 and r.json["ok"] is False
    assert cliente.get("/ws/WS-04", headers=CABECERA).json["ubicacion"] == "River Park"


@pytest.mark.parametrize("ws_id", ["WS04", "ws-04", "WS-", "FO-01", "WS-4a"])
def test_alta_id_no_valido(cliente, ws_id):
    assert alta(cliente, ws_id=ws_id).status_code == 400


@pytest.mark.parametrize("cuerpo", [None, {}, {"ubicacion": ""}, {"ubicacion": "  "},
                                    {"ubicacion": "a#b"}, {"ubicacion": 5},
                                    {"ubicacion": "x" * 101}, ["River Park"]])
def test_alta_ubicacion_no_valida(cliente, cuerpo):
    r = cliente.put("/ws/WS-04", json=cuerpo, headers=CABECERA)
    assert r.status_code == 400
    assert cliente.get("/ws", headers=CABECERA).json == []


def test_alta_sin_json(cliente):
    r = cliente.put("/ws/WS-04", data="ubicacion=River Park", headers=CABECERA)
    assert r.status_code == 400


def test_ubicacion_con_tildes_y_espacios(cliente):
    r = alta(cliente, ubicacion="  Jardín Ñ  ")
    assert r.json["ubicacion"] == "Jardín Ñ"
    assert "Jardín" in r.get_data(as_text=True)


# ---------------------------------------------------------- consultas
def test_listar_y_consultar_sin_token(cliente):
    alta(cliente, "WS-11", "Riverside Gardens")
    alta(cliente, "WS-04")
    lista = cliente.get("/ws", headers=CABECERA).json
    assert [e["ws_id"] for e in lista] == ["WS-04", "WS-11"]
    una = cliente.get("/ws/WS-11", headers=CABECERA).json
    assert set(una) == {"ws_id", "ubicacion", "alta"}       # el token no se publica
    assert cliente.get("/ws/WS-99", headers=CABECERA).status_code == 404


# ------------------------------------------------------- renovar y baja
def test_renovar_token(cliente, monkeypatch):
    viejo = alta(cliente).json["token"]
    # Un token depende solo de sus datos: pedido en el mismo milisegundo sale
    # igual. Se adelanta el reloj 10 s para ver que el nuevo dura más.
    import time
    ahora = time.time()
    monkeypatch.setattr(time, "time", lambda: ahora + 10)
    r = cliente.put("/ws/WS-04/token", headers=CABECERA)
    assert r.status_code == 200 and r.json["token"] != viejo
    assert (verificar_token(r.json["token"], SECRETO, "WS-04")["exp"]
            > verificar_token(viejo, SECRETO, "WS-04")["exp"])
    assert cliente.put("/ws/WS-99/token", headers=CABECERA).status_code == 404


def test_baja(cliente):
    alta(cliente)
    r = cliente.delete("/ws/WS-04", headers=CABECERA)
    assert r.status_code == 200
    assert cliente.get("/ws/WS-04", headers=CABECERA).status_code == 404
    assert cliente.delete("/ws/WS-04", headers=CABECERA).status_code == 404
    assert cliente.put("/ws/WS-04/token", headers=CABECERA).status_code == 404
    assert alta(cliente).status_code == 201              # se puede volver a dar de alta


def test_token_de_otra_ws_no_sirve(cliente):
    token = alta(cliente).json["token"]
    with pytest.raises(TokenInvalido):
        verificar_token(token, SECRETO, "WS-05")


def test_la_bd_sobrevive_a_un_reinicio(tmp_path):
    ruta = str(tmp_path / "registry.db")
    alta(crear_app(ruta, CLAVE, SECRETO).test_client())
    otro = crear_app(ruta, CLAVE, SECRETO).test_client()
    assert otro.get("/ws/WS-04", headers=CABECERA).status_code == 200
