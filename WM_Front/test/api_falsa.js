/**
 * API_Central falsa para probar el Front sin levantar CENTRAL.
 *
 * Devuelve en GET /estado un JSON con la misma forma que el de verdad
 * (Central.estado_api() en WM_Central/WM_Central.py), con una red de ejemplo
 * que cambia sola: WS-02 riega y va sumando litros, y cada 20 s WS-03 entra o
 * sale de alerta climática.
 *
 * Uso manual (desde WM_Front/):
 *     node test/api_falsa.js 8000
 *     node test/api_falsa.js 8000 --sin-central   (503, como si CENTRAL estuviera caída)
 * Y en otra ventana:  API_CENTRAL_URL=http://127.0.0.1:8000 node servidor.js
 */
"use strict";

const http = require("node:http");

function estadoDeEjemplo(segundos) {
  const alerta = Math.floor(segundos / 20) % 2 === 1;
  const regado = Math.round((segundos % 60) * 10.4 / 60 * 100) / 100;
  const ws = (datos) => ({
    ws_id: null, ubicacion: null, estado: "DISPONIBLE", etiqueta: "Disponible", detalle: "",
    registrada: true, autenticada: true, token: "VALIDO", error: null,
    caudal: null, volumen: null, operario: null, agua_total: 0, clima: null, ...datos,
  });
  const clima = (ciudad, temp, descripcion, alertaClima = false, lluvia = false) =>
    ({ ciudad, temp, lluvia, alerta: alertaClima, descripcion, hora: new Date().toISOString() });
  return {
    hora: new Date().toISOString().slice(0, 19) + "+00:00",
    central: true, wm_w: true, openweather: true, openweather_detalle: "",
    ws: [
      ws({ ws_id: "WS-01", ubicacion: "River Park", agua_total: 120.5,
           clima: clima("Alicante", 17.5, "cielo claro") }),
      ws({ ws_id: "WS-02", ubicacion: "Riverside Gardens", estado: "REGANDO", etiqueta: "Regando",
           caudal: 10.4, volumen: regado, operario: "FO-12", agua_total: 300 + regado,
           clima: clima("Valencia", 15.1, "nubes dispersas") }),
      ws({ ws_id: "WS-03", ubicacion: "Central Park", token: "CADUCADO",
           estado: alerta ? "FUERA_SERVICIO" : "DISPONIBLE",
           etiqueta: alerta ? "Fuera de Servicio" : "Disponible",
           detalle: alerta ? "Alerta climática en Burgos" : "",
           clima: clima("Burgos", alerta ? -2.5 : 3.0, alerta ? "nieve" : "niebla", alerta) }),
      ws({ ws_id: "WS-04", ubicacion: "Botanic Garden", estado: "FUERA_SERVICIO",
           etiqueta: "Fuera de Servicio", autenticada: false, token: "REVOCADO",
           detalle: "Claves restauradas: falta autenticación MANUAL desde el Monitor",
           error: "Imposible conectar con WS-04. Mensajes no comprensibles." }),
      // Ubicación con HTML: el Front tiene que enseñarla como texto (XSS).
      ws({ ws_id: "WS-05", ubicacion: "<b>Castle</b> Gardens", estado: "FUGA", etiqueta: "Fuga",
           registrada: false, detalle: "Dada de baja en WM_Registry", token: null,
           clima: clima("Madrid", 9.0, "lluvia ligera", true, true) }),
      ws({ ws_id: "WS-06", ubicacion: "Castle Gardens", estado: "DESCONECTADA",
           etiqueta: "Desconectada", autenticada: false, token: null }),
    ],
    operarios: [
      { fo_id: "FO-12", nombre: "FO-12", regando_en: "WS-02" },
      { fo_id: "FO-07", nombre: "FO-07", regando_en: null },
    ],
    riegos: [{ req_id: "r-1", ws_id: "WS-02", operario: "FO-12", caudal: 10.4, volumen: regado }],
    resumen: { DISPONIBLE: alerta ? 1 : 2, REGANDO: 1, FUERA_SERVICIO: alerta ? 2 : 1,
               FUGA: 1, DESCONECTADA: 1 },
    eventos: [
      "[10:00:01] WS-01: autenticada desde 192.168.1.50",
      "[10:00:05] WS-05: alerta climática en Madrid (lluvia ligera)",
      "[10:00:09] WS-02: riego iniciado por FO-12",
    ],
    errores: ["[10:01:00] Imposible conectar con WS-04. Mensajes no comprensibles."],
  };
}

/** Arranca la API falsa. Devuelve el servidor (ya escuchando). */
function arrancar(puerto, sinCentral = false) {
  const inicio = Date.now();
  const srv = http.createServer((req, res) => {
    const responder = (codigo, datos) => {
      res.writeHead(codigo, { "Content-Type": "application/json; charset=utf-8" });
      res.end(JSON.stringify(datos));
    };
    if (req.url !== "/estado") return responder(404, { ok: false, mensaje: "No existe" });
    // Lo mismo que API_Central cuando CENTRAL no contesta.
    if (sinCentral) {
      return responder(503, { ok: false, mensaje: "CENTRAL no responde (ConnectionError)",
                              central: false });
    }
    responder(200, estadoDeEjemplo(Math.floor((Date.now() - inicio) / 1000)));
  });
  return srv.listen(puerto, "127.0.0.1");
}

module.exports = { arrancar, estadoDeEjemplo };

if (require.main === module) {
  const puerto = Number(process.argv[2]) || 8000;
  const sinCentral = process.argv.includes("--sin-central");
  arrancar(puerto, sinCentral);
  console.log(`API_Central falsa en http://127.0.0.1:${puerto}/estado` +
              (sinCentral ? " (simulando CENTRAL caída: 503)" : ""));
}
