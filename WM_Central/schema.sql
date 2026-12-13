-- Base de datos de CENTRAL (SQLite).
-- "IF NOT EXISTS": se puede ejecutar en cada arranque sin borrar nada.

-- Estaciones de riego. Guardamos 4 banderas independientes (0/1) y el estado
-- que se pinta se calcula a partir de ellas (ver WM_Central/estados.py).
-- "reservada" NO se guarda: es un estado de pocos segundos que solo vive en memoria.
CREATE TABLE IF NOT EXISTS estaciones (
    ws_id         TEXT PRIMARY KEY,          -- "WS-04"
    ubicacion     TEXT NOT NULL,             -- "River Park"
    conectada     INTEGER NOT NULL DEFAULT 0,
    fuga          INTEGER NOT NULL DEFAULT 0,
    bloqueada     INTEGER NOT NULL DEFAULT 0,
    regando       INTEGER NOT NULL DEFAULT 0,
    ultimo_riego  TEXT,                      -- ISO 8601 del fin del último riego
    -- Release 2 (en una BD de la Release 1 las añade db.py con ALTER TABLE)
    revocada      INTEGER NOT NULL DEFAULT 0, -- claves restauradas: falta AUTH manual
    alerta_clima  INTEGER NOT NULL DEFAULT 0, -- WM_W avisa de helada o lluvia
    registrada    INTEGER NOT NULL DEFAULT 1, -- 0 tras la baja en WM_Registry
    baja_ts       REAL,                      -- hora (epoch) de la última baja
    clave_cifrada TEXT                       -- clave AES de la WS, cifrada con la maestra
);

-- Operarios dados de alta (los FO solo pueden pedir si existen aquí).
CREATE TABLE IF NOT EXISTS operarios (
    fo_id   TEXT PRIMARY KEY,                -- "FO-12"
    nombre  TEXT NOT NULL
);

-- Histórico de riegos. req_id es el UUID de la petición: al ser clave
-- primaria, un mismo riego no se puede guardar dos veces.
CREATE TABLE IF NOT EXISTS riegos (
    req_id           TEXT PRIMARY KEY,
    ws_id            TEXT NOT NULL,
    fo_id            TEXT,                   -- NULL si lo pidió la propia WS
    origen           TEXT NOT NULL,          -- "FO", "WS" o "CENTRAL"
    inicio           TEXT,                   -- ISO 8601
    fin              TEXT,                   -- ISO 8601
    duracion_s       INTEGER,
    volumen_total_l  REAL,
    motivo           TEXT                    -- TIEMPO, MANUAL, FUGA, BLOQUEO, DESCONEXION
);

-- Release 2: registro de auditoría. Una fila por evento de seguridad u
-- operación: cuándo, quién, desde qué IP, qué acción y con qué parámetros.
-- parametros es un JSON: así cada acción guarda sus propios datos sin
-- tener que añadir una columna por cada tipo de evento.
CREATE TABLE IF NOT EXISTS auditoria (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha       TEXT NOT NULL,               -- ISO 8601 en UTC
    quien       TEXT NOT NULL,               -- "WS-04", "FO-12", "CENTRAL", "WM_W"...
    ip          TEXT,                        -- IP de origen, si se conoce
    accion      TEXT NOT NULL,               -- AUTH_OK, AUTH_KO, FUGA, BLOQUEO...
    parametros  TEXT                         -- JSON con los detalles
);
