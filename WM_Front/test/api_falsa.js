/**
 * API_Central falsa para probar el Front sin la de David.
 *
 * Devuelve en GET /estado un JSON con la forma del contrato (documento de
 * reparto), con una red de ejemplo que cambia sola: WS-02 riega y va sumando
 * litros, y cada 20 s WS-03 entra o sale de alerta climática.
 *
 * Uso manual (desde WM_Front/):
 *     node test/api_falsa.js 8000
 *     node test/api_falsa.js 8000 --sin-central   (responde 503, como si CENTRAL estuviera caída)
 * Y en otra ventana:  API_CENTRAL_URL=http://127.0.0.1:8000 node servidor.js
 */
"use strict";

const http = require("node:http");

function estadoDeEjemplo(segundos) {
  const alerta = Math.floor(segundos / 20) % 2 === 1;
  const regado = (segundos % 60) * 10.4 / 60;
  const hora = new Date().toTimeString().slice(0, 8);
  return {
    hora, central: true, wm_w: true, openweather: true,
    ws: [
      { ws_id: "WS-01", ubicacion: "River Park", estado: "DISPONIBLE", registrada: true,
        autenticada: true, token: "VALIDO", error: null, caudal: null, volumen: null,
        operario: null, clima: { ciudad: "Alicante", temp: 17.5, lluvia: false, alerta: false } },
      { ws_id: "WS-02", ubicacion: "Riverside Gardens", estado: "REGANDO", registrada: true,
        autenticada: true, token: "VALIDO", error: null, caudal: 10.4,
        volumen: Math.round(regado * 100) / 100, operario: "FO-12",
        clima: { ciudad: "Valencia", temp: 15.1, lluvia: false, alerta: false } },
      { ws_id: "WS-03", ubicacion: "Central Park", estado: alerta ? "FUERA_SERVICIO" : "DISPONIBLE",
        registrada: true, autenticada: true, token: "CADUCADO", error: null, caudal: null,
        volumen: null, operario: null,
        clima: { ciudad: "Burgos", temp: alerta ? -2.5 : 3.0, lluvia: false, alerta } },
      { ws_id: "WS-04", ubicacion: "Botanic Garden", estado: "DESCONECTADA", registrada: true,
        autenticada: false, token: "REVOCADO", error: "Mensajes no comprensibles", caudal: null,
        volumen: null, operario: null, clima: null },
      { ws_id: "WS-05", ubicacion: "<b>Castle</b> Gardens", estado: "FUGA", registrada: false,
        autenticada: true, token: "VALIDO", error: null, caudal: null, volumen: null,
        operario: null, clima: { ciudad: "Madrid", temp: 9.0, lluvia: true, alerta: true } },
    ],
    operarios: [
      { fo_id: "FO-12", ip: "192.168.1.77", ultima_peticion: hora },
      { fo_id: "FO-07", ip: "192.168.1.80", ultima_peticion: "10:02:11" },
    ],
    riegos: [{ req_id: "r-1", ws_id: "WS-02", fo_id: "FO-12", origen: "FO",
               segundos: segundos % 60, volumen: Math.round(regado * 100) / 100 }],
    eventos: [
      { hora: "10:00:01", texto: "WS-01 autenticada desde 192.168.1.50" },
      { hora: "10:00:05", texto: "WM_W: alerta climática en Madrid (lluvia)" },
      "WS-02: riego iniciado por FO-12",
    ],
    errores: [{ hora: "10:01:00", texto: "Imposible conectar con WS-04. Mensajes no comprensibles." }],
  };
}

/** Arranca la API falsa. Devuelve el servidor (ya escuchando). */
function arrancar(puerto, sinCentral = false) {
  const inicio = Date.now();
  const srv = http.createServer((req, res) => {
    if (req.url !== "/estado") {
      res.writeHead(404, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ error: "no existe" }));
    }
    if (sinCentral) {
      res.writeHead(503, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ error: "WM_Central no responde" }));
    }
    const segundos = Math.floor((Date.now() - inicio) / 1000);
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify(estadoDeEjemplo(segundos)));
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
