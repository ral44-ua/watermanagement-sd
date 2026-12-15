/**
 * Tests del servidor del Front, con la API_Central falsa.
 * Ejecutar desde WM_Front/:  npm test
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { crearApp } = require("../servidor");
const { arrancar } = require("./api_falsa");

/** Arranca algo en un puerto libre y devuelve [servidor, "http://127.0.0.1:puerto"]. */
async function escuchando(srv) {
  if (!srv.listening) await once(srv, "listening");
  return [srv, `http://127.0.0.1:${srv.address().port}`];
}

async function front(urlApi) {
  return escuchando(crearApp(urlApi).listen(0, "127.0.0.1"));
}

/** Cierra los servidores aunque fetch() deje conexiones abiertas (keep-alive). */
function cerrar(...servidores) {
  for (const s of servidores) { s.closeAllConnections(); s.close(); }
}

test("reenvía el estado de API_Central", async (t) => {
  const [api, urlApi] = await escuchando(arrancar(0));
  const [srv, url] = await front(urlApi + "/");          // con "/" final también vale
  t.after(() => cerrar(api, srv));
  const r = await fetch(url + "/api/estado");
  assert.equal(r.status, 200);
  assert.equal(r.headers.get("cache-control"), "no-store");
  const estado = await r.json();
  assert.equal(estado.ws.length, 6);
  assert.equal(estado.ws[1].estado, "REGANDO");
});

test("sirve la página", async (t) => {
  const [srv, url] = await front("http://127.0.0.1:9");
  t.after(() => cerrar(srv));
  const r = await fetch(url + "/");
  assert.equal(r.status, 200);
  assert.match(await r.text(), /WaterManagement/);
  assert.equal(r.headers.get("x-powered-by"), null);
});

test("API_Central caída: 503 con el motivo", async (t) => {
  const [srv, url] = await front("http://127.0.0.1:9");    // nadie escucha ahí
  t.after(() => cerrar(srv));
  const r = await fetch(url + "/api/estado");
  assert.equal(r.status, 503);
  const error = await r.json();
  assert.equal(error.error, "API_Central no responde");
  assert.equal(error.origen, "api");
});

test("error de API_Central: se enseña su mensaje", async (t) => {
  const http = require("node:http");
  const api = http.createServer((req, res) => {
    res.writeHead(502, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: false, mensaje: "API_Central y CENTRAL no tienen la misma WM_INTERNO_CLAVE" }));
  }).listen(0, "127.0.0.1");
  const [, urlApi] = await escuchando(api);
  const [srv, url] = await front(urlApi);
  t.after(() => cerrar(api, srv));
  const r = await fetch(url + "/api/estado");
  assert.equal(r.status, 502);
  assert.match((await r.json()).detalle, /WM_INTERNO_CLAVE/);
});

test("CENTRAL caída (API_Central responde 503)", async (t) => {
  const [api, urlApi] = await escuchando(arrancar(0, true));
  const [srv, url] = await front(urlApi);
  t.after(() => cerrar(api, srv));
  const r = await fetch(url + "/api/estado");
  assert.equal(r.status, 503);
  assert.deepEqual(await r.json(), { error: "WM_Central no responde", origen: "central" });
});
