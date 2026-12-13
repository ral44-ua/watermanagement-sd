"""
Base de datos SQLite de CENTRAL.

Una sola conexión compartida por todos los hilos de CENTRAL (sockets,
Kafka, panel). Por eso:
  - check_same_thread=False: por defecto sqlite3 prohíbe usar la conexión
    desde un hilo distinto al que la creó. Lo desactivamos...
  - ...y a cambio TODAS las operaciones van dentro de self.lock, para que
    dos hilos no usen la conexión a la vez.
"""

# Permite escribir anotaciones como "str | None" en Python 3.9: con esta línea
# Python no evalúa las anotaciones al cargar el módulo (las guarda como texto).
# Sin ella, en 3.9 da "TypeError: unsupported operand type(s) for |".
# Tiene que ir antes que cualquier otro import.
from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

# schema.sql está en la misma carpeta que este fichero, se ejecute desde donde se ejecute.
SCHEMA = Path(__file__).with_name("schema.sql")

# Operarios de prueba que se crean al arrancar si no existen.
OPERARIOS_PRUEBA = [("FO-01", "Operario 1"), ("FO-07", "Operario 7"),
                    ("FO-12", "Operario 12")]

# Columnas que actualizar_flags() permite tocar. Los nombres de columna no se
# pueden pasar como parámetro "?" en SQL, así que los metemos en el texto;
# con esta lista blanca evitamos que llegue cualquier otra cosa (inyección SQL).
CAMPOS_EDITABLES = {"conectada", "fuga", "bloqueada", "regando", "ultimo_riego",
                    "revocada", "alerta_clima"}

# Columnas que la Release 2 añade a "estaciones". Una BD creada con la
# Release 1 (la de Railway, por ejemplo) no las tiene, y CREATE TABLE IF NOT
# EXISTS no toca una tabla que ya existe: hay que añadirlas con ALTER TABLE.
COLUMNAS_R2 = {
    "revocada": "INTEGER NOT NULL DEFAULT 0",
    "alerta_clima": "INTEGER NOT NULL DEFAULT 0",
    "registrada": "INTEGER NOT NULL DEFAULT 1",
    "baja_ts": "REAL",
    "clave_cifrada": "TEXT",
}


class BD:
    def __init__(self, ruta: str):
        self.conn = sqlite3.connect(ruta, check_same_thread=False)
        # Las filas se pueden leer por nombre de columna: fila["ws_id"].
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.Lock()

    def inicializar(self) -> None:
        """Crea las tablas y deja las estaciones como al arrancar CENTRAL.

        Hasta que un Monitor no se conecte, CENTRAL no sabe el estado real de
        su WS: todas salen DESCONECTADA (conectada=0) y sin regar (regando=0).
        "bloqueada" SÍ se conserva: es una decisión de CENTRAL, no de la WS.
        """
        with self.lock:
            self.conn.executescript(SCHEMA.read_text(encoding="utf-8"))
            self._migrar()
            self.conn.execute("UPDATE estaciones SET conectada = 0, regando = 0")
            # INSERT OR IGNORE: si el operario ya existe, no hace nada.
            self.conn.executemany(
                "INSERT OR IGNORE INTO operarios (fo_id, nombre) VALUES (?, ?)",
                OPERARIOS_PRUEBA)
            self.conn.commit()

    def _migrar(self) -> None:
        """Añade las columnas de la Release 2 que falten (con self.lock cogido).

        PRAGMA table_info devuelve una fila por columna; la posición 1 es el
        nombre. Solo se añaden las que no están, así se puede ejecutar en
        cada arranque sin error.
        """
        existentes = {f[1] for f in self.conn.execute("PRAGMA table_info(estaciones)")}
        for columna, tipo in COLUMNAS_R2.items():
            if columna not in existentes:
                # Nombre y tipo salen de COLUMNAS_R2 (texto fijo nuestro), no
                # de fuera: no hay riesgo de inyección SQL.
                self.conn.execute(f"ALTER TABLE estaciones ADD COLUMN {columna} {tipo}")

    # ------------------------------------------------------------ estaciones
    def registrar_ws(self, ws_id: str, ubicacion: str) -> bool:
        """Da de alta la estación si no existe. Devuelve True si era nueva."""
        with self.lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO estaciones (ws_id, ubicacion) VALUES (?, ?)",
                (ws_id, ubicacion))
            self.conn.commit()
            return cur.rowcount == 1          # 1 fila insertada = era nueva

    def existe_ws(self, ws_id: str) -> bool:
        with self.lock:
            fila = self.conn.execute(
                "SELECT 1 FROM estaciones WHERE ws_id = ?", (ws_id,)).fetchone()
            return fila is not None

    def actualizar_flags(self, ws_id: str, **flags) -> None:
        """Ejemplo: actualizar_flags("WS-04", conectada=1, fuga=0)."""
        if not flags:
            return
        desconocidos = set(flags) - CAMPOS_EDITABLES
        if desconocidos:
            raise ValueError(f"Campos no permitidos: {desconocidos}")
        # Construye "conectada = ?, fuga = ?" con los nombres que nos pasan.
        asignaciones = ", ".join(f"{campo} = ?" for campo in flags)
        valores = [int(v) if isinstance(v, bool) else v for v in flags.values()]
        with self.lock:
            self.conn.execute(
                f"UPDATE estaciones SET {asignaciones} WHERE ws_id = ?",
                (*valores, ws_id))
            self.conn.commit()

    def listar_estaciones(self) -> list[dict]:
        """Estaciones con sus banderas y, además, agua_total: los litros de
        todos sus riegos guardados (el panel enseña el agua suministrada).

        LEFT JOIN: una estación sin riegos también sale (con 0 litros).
        COALESCE(x, 0) devuelve 0 cuando SUM no tiene nada que sumar (NULL).
        """
        with self.lock:
            filas = self.conn.execute(
                "SELECT e.*, COALESCE(SUM(r.volumen_total_l), 0) AS agua_total "
                "FROM estaciones e LEFT JOIN riegos r ON r.ws_id = e.ws_id "
                "GROUP BY e.ws_id ORDER BY e.ws_id").fetchall()
            return [dict(f) for f in filas]

    # --------------------------------------------- alta y baja (WM_Registry)
    def alta_registry(self, ws_id: str, ubicacion: str) -> bool:
        """WM_Registry avisa de un alta. Crea la estación o, si ya existía
        (por ejemplo, dada de baja antes), la vuelve a marcar como registrada
        con su ubicación nueva. Devuelve True si la estación era nueva."""
        with self.lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO estaciones (ws_id, ubicacion) VALUES (?, ?)",
                (ws_id, ubicacion))
            nueva = cur.rowcount == 1
            if not nueva:
                self.conn.execute(
                    "UPDATE estaciones SET ubicacion = ?, registrada = 1 WHERE ws_id = ?",
                    (ubicacion, ws_id))
            self.conn.commit()
            return nueva

    def baja_registry(self, ws_id: str, cuando: float) -> bool:
        """WM_Registry avisa de una baja. La estación NO se borra (su
        histórico de riegos sigue siendo útil): se marca como no registrada,
        se apunta la hora y se borra su clave. CENTRAL rechazará cualquier
        token emitido antes de esa hora. Devuelve False si no existía."""
        with self.lock:
            cur = self.conn.execute(
                "UPDATE estaciones SET registrada = 0, baja_ts = ?, clave_cifrada = NULL "
                "WHERE ws_id = ?", (cuando, ws_id))
            self.conn.commit()
            return cur.rowcount == 1

    def datos_registro(self, ws_id: str) -> dict | None:
        """{"registrada": bool, "baja_ts": float|None} o None si no existe."""
        with self.lock:
            fila = self.conn.execute(
                "SELECT registrada, baja_ts FROM estaciones WHERE ws_id = ?",
                (ws_id,)).fetchone()
            if fila is None:
                return None
            return {"registrada": bool(fila["registrada"]), "baja_ts": fila["baja_ts"]}

    # ------------------------------------------------------ claves de las WS
    def guardar_clave(self, ws_id: str, clave_cifrada: str | None) -> None:
        """Guarda la clave de la WS (ya cifrada con la maestra) o la borra (None)."""
        with self.lock:
            self.conn.execute("UPDATE estaciones SET clave_cifrada = ? WHERE ws_id = ?",
                              (clave_cifrada, ws_id))
            self.conn.commit()

    def claves_guardadas(self) -> list[tuple[str, str]]:
        """[(ws_id, clave cifrada)] de las estaciones que tienen clave."""
        with self.lock:
            filas = self.conn.execute(
                "SELECT ws_id, clave_cifrada FROM estaciones "
                "WHERE clave_cifrada IS NOT NULL").fetchall()
            return [(f["ws_id"], f["clave_cifrada"]) for f in filas]

    # ------------------------------------------------------------ auditoría
    def auditar(self, fecha: str, quien: str, ip: str | None, accion: str,
                parametros: str) -> None:
        with self.lock:
            self.conn.execute(
                "INSERT INTO auditoria (fecha, quien, ip, accion, parametros) "
                "VALUES (?, ?, ?, ?, ?)", (fecha, quien, ip, accion, parametros))
            self.conn.commit()

    def listar_auditoria(self, limite: int = 100) -> list[dict]:
        """Los últimos 'limite' eventos, del más reciente al más antiguo."""
        with self.lock:
            filas = self.conn.execute(
                "SELECT * FROM auditoria ORDER BY id DESC LIMIT ?", (limite,)).fetchall()
            return [dict(f) for f in filas]

    # ------------------------------------------------------------- operarios
    def listar_operarios(self) -> list[dict]:
        with self.lock:
            filas = self.conn.execute(
                "SELECT fo_id, nombre FROM operarios ORDER BY fo_id").fetchall()
            return [dict(f) for f in filas]

    def existe_operario(self, fo_id: str) -> bool:
        with self.lock:
            fila = self.conn.execute(
                "SELECT 1 FROM operarios WHERE fo_id = ?", (fo_id,)).fetchone()
            return fila is not None

    def registrar_operario(self, fo_id: str, nombre: str | None = None) -> bool:
        """Da de alta un operario. Devuelve True si era nuevo.

        La guía de corrección pide poder lanzar tantos FO como diga el
        profesor: un FO-03 que nadie dio de alta tiene que poder trabajar.
        CENTRAL lo da de alta en su primera petición (ver kafka_central).
        """
        with self.lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO operarios (fo_id, nombre) VALUES (?, ?)",
                (fo_id, nombre or f"Operario {fo_id}"))
            self.conn.commit()
            return cur.rowcount == 1

    # ---------------------------------------------------------------- riegos
    def guardar_riego(self, req_id, ws_id, fo_id, origen, inicio, fin,
                      duracion_s, volumen_total_l, motivo) -> bool:
        """Guarda un riego terminado y actualiza ultimo_riego de la estación.

        Kafka entrega "al menos una vez": el mismo FINISHED podría llegar dos
        veces. Con INSERT OR IGNORE y req_id como clave primaria, el segundo
        no hace nada. Devuelve True si se ha guardado (era nuevo).
        """
        with self.lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO riegos (req_id, ws_id, fo_id, origen, "
                "inicio, fin, duracion_s, volumen_total_l, motivo) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (req_id, ws_id, fo_id, origen, inicio, fin,
                 duracion_s, volumen_total_l, motivo))
            nuevo = cur.rowcount == 1
            if nuevo:
                self.conn.execute(
                    "UPDATE estaciones SET ultimo_riego = ? WHERE ws_id = ?",
                    (fin, ws_id))
            self.conn.commit()
            return nuevo

    def existe_riego(self, req_id: str) -> bool:
        with self.lock:
            fila = self.conn.execute(
                "SELECT 1 FROM riegos WHERE req_id = ?", (req_id,)).fetchone()
            return fila is not None

    def obtener_riego(self, req_id: str) -> dict | None:
        with self.lock:
            fila = self.conn.execute(
                "SELECT * FROM riegos WHERE req_id = ?", (req_id,)).fetchone()
            return dict(fila) if fila else None

    def corregir_totales(self, req_id: str, volumen_total_l: float,
                         duracion_s: int) -> None:
        """Pone en un riego ya guardado los totales que da el Engine.

        Caso: CENTRAL cierra un riego por su cuenta (fuga, desconexión) con la
        última telemetría que recibió. Después el Engine manda su FINISHED con
        el volumen exacto (por ejemplo, al recuperarse tras caerse). Así no se
        pierde lo que se regó en el último segundo.
        """
        with self.lock:
            self.conn.execute(
                "UPDATE riegos SET volumen_total_l = ?, duracion_s = ? WHERE req_id = ?",
                (volumen_total_l, duracion_s, req_id))
            self.conn.commit()

    def ultimos_riegos(self, limite: int = 20) -> list[dict]:
        """Riegos terminados, del más reciente al más antiguo (para la API)."""
        with self.lock:
            filas = self.conn.execute(
                "SELECT * FROM riegos ORDER BY fin DESC LIMIT ?", (limite,)).fetchall()
            return [dict(f) for f in filas]

    def listar_riegos(self, ws_id: str | None = None) -> list[dict]:
        with self.lock:
            if ws_id is None:
                filas = self.conn.execute("SELECT * FROM riegos").fetchall()
            else:
                filas = self.conn.execute(
                    "SELECT * FROM riegos WHERE ws_id = ?", (ws_id,)).fetchall()
            return [dict(f) for f in filas]

    def cerrar(self) -> None:
        with self.lock:
            self.conn.close()
