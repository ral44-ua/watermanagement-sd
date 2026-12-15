/**
 * WM_Front · Front de WaterManagement (Release 2).
 *
 * Una página web que muestra el cuadro de monitorización de CENTRAL pidiendo
 * los datos a API_Central. Es de SOLO LECTURA: bloquear, regar o restaurar
 * claves sigue en el panel de CENTRAL, que pide contraseña.
 *
 * Uso (desde esta carpeta, WM_Front/):
 *     npm install
 *     API_CENTRAL_URL=http://127.0.0.1:8000 node servidor.js
 *   Variables de entorno:
 *     API_CENTRAL_URL  dirección de API_Central (obligatoria)
 *     PORT             puerto del Front (por defecto 3000; Railway pone el suyo)
 *
 * Cómo funciona:
 *     navegador --GET /api/estado (cada 1 s)--> Front --GET /estado--> API_Central
 *   - GET /            la página (publico/index.html), servida tal cual.
 *   - GET /api/estado  el Front pide GET /estado a API_Central y devuelve su
 *                      JSON. Si API_Central no contesta: 503 con el motivo.
 *
 * Por qué el navegador no llama directamente a API_Central: así solo hay una
 * dirección que conocer (la del Front), la de API_Central queda en una
 * variable de entorno y API_Central no necesita permitir peticiones de otra
 * web (CORS).
 */
"use strict";

const path = require("node:path");
const express = require("express");

const TIMEOUT_API_MS = 3000;   // si API_Central tarda más, se da por caída

function log(texto) {
  const hora = new Date().toTimeString().slice(0, 8);
  console.log(`[${hora}] ${texto}`);
}

/** Texto corto del error de fetch(): "timeout", "ECONNREFUSED", "HTTP 500"... */
function motivo(err) {
  if (err.name === "TimeoutError") return `no contesta en ${TIMEOUT_API_MS / 1000} s`;
  const causa = err.cause || {};
  // En Windows, "localhost" prueba IPv6 e IPv4: el código va en errors[0].
  return causa.code || (causa.errors && causa.errors[0] && causa.errors[0].code)
      || causa.message || err.message;
}

/**
 * Crea la aplicación Express. Se separa de listen() para poder probarla
 * (test/servidor.test.js) con una API_Central falsa.
 */
function crearApp(urlApi) {
  const base = urlApi.replace(/\/+$/, "");     // sin "/" final
  const app = express();
  app.disable("x-powered-by");                  // no anunciar que es Express

  // Se avisa en el log solo cuando API_Central cae o vuelve, no cada segundo.
  let apiOk = null;
  function avisar(ok, detalle) {
    if (ok === apiOk) return;
    apiOk = ok;
    log(ok ? `[OK] API_Central responde en ${base}`
           : `[ERROR] Imposible conectar con API_Central en ${base} (${detalle})`);
  }

  // La página y lo que necesite (publico/).
  app.use(express.static(path.join(__dirname, "publico")));

  app.get("/api/estado", async (req, res) => {
    res.set("Cache-Control", "no-store");       // siempre el estado de ahora
    let r;
    try {
      r = await fetch(base + "/estado", { signal: AbortSignal.timeout(TIMEOUT_API_MS) });
    } catch (err) {
      avisar(false, motivo(err));
      return res.status(503).json({ error: "API_Central no responde", origen: "api",
                                    detalle: motivo(err) });
    }
    avisar(true);
    if (r.status === 503) {
      // API_Central está, pero no puede hablar con CENTRAL (contrato).
      return res.status(503).json({ error: "WM_Central no responde", origen: "central" });
    }
    try {
      const datos = await r.json();
      // API_Central explica sus errores en "mensaje" (p. ej. 502 si la clave
      // interna no coincide con la de CENTRAL): se enseña tal cual.
      if (!r.ok) throw new Error(datos.mensaje || `HTTP ${r.status}`);
      res.json(datos);
    } catch (err) {
      res.status(502).json({ error: "Respuesta de API_Central no válida", origen: "api",
                             detalle: err.message });
    }
  });

  return app;
}

module.exports = { crearApp };

// Solo si se ejecuta con "node servidor.js" (no al importarlo en los tests).
if (require.main === module) {
  const urlApi = process.env.API_CENTRAL_URL;
  if (!urlApi) {
    console.error("[ERROR] Falta la variable API_CENTRAL_URL (por ejemplo http://127.0.0.1:8000)");
    process.exit(1);
  }
  const puerto = Number(process.env.PORT) || 3000;
  crearApp(urlApi).listen(puerto, "0.0.0.0", () => {
    log(`=== WM_Front · http://127.0.0.1:${puerto} · API_Central en ${urlApi} ===`);
  });
}
