"""
WM_W · Weather Control Office (Release 2, D7).

Uso (desde la raíz del repo):
    python -m WM_W.WM_W <url de API_Central> [--ciudades FICHERO] [--clave-ow FICHERO]
    python -m WM_W.WM_W https://wm-api-production.up.railway.app

Secretos (nunca en el repositorio):
    - API key de OpenWeather: en un fichero (por defecto openweather.key, que
      está en .gitignore) o en la variable OPENWEATHER_API_KEY.
    - Clave para escribir en API_Central: variable WM_API_KEY.

Qué hace (enunciado, "Weather Control Office"):
  1. Lee de un fichero en qué ciudad está cada WS. El fichero se puede
     editar a mano o desde el menú, y los cambios se aplican EN CALIENTE, sin
     reiniciar nada (el profesor cambia ciudades durante la corrección).
  2. Cada 4 s consulta a OpenWeather ("Current weather data") el clima de
     cada ciudad. Una consulta por CIUDAD, no por WS: dos WS en la misma
     ciudad no gastan dos consultas (el plan gratuito permite 60 por minuto;
     con una cada 4 s son 15 por minuto y ciudad).
  3. Si la temperatura baja de 0 ºC o llueve -> alerta. Envía el clima de
     cada WS a API_Central (PUT /clima/WS-04, con alerta true/false) y, cuando
     la alerta se acaba, la cancela (DELETE /clima/WS-04/alerta). CENTRAL se
     encarga de parar la WS (el riego en curso termina con normalidad).
     Si se quita una WS del fichero, se avisa a CENTRAL (DELETE /clima/WS-04)
     para que olvide su clima y le quite la alerta.
  4. Errores controlados, sin que el programa se caiga:
       - OpenWeather no responde, API key mala o sin activar (401), ciudad
         que no existe (404), demasiadas consultas (429): se avisa por
         pantalla y a CENTRAL (PUT /clima/openweather) y la alerta de esa
         WS SE QUEDA COMO ESTABA. Quedarse sin datos no es buen tiempo.
       - API_Central no responde: se avisa y se reintenta. Como el clima se
         reenvía cada 4 s, al volver CENTRAL recibe el estado actual.

Formato del fichero de ciudades (una WS por línea; '#' empieza un comentario):
    WS-04 = Alicante,ES
    WS-05 = Oslo,NO

Hilos:
  - Principal: el menú (teclado).
  - Consultas: cada 4 s, recarga el fichero si ha cambiado, consulta y envía.
"""

from __future__ import annotations      # "str | None" en Python 3.9

import argparse
import os
import re
import sys
import threading
import time
from datetime import datetime

import requests

INTERVALO = 4                # s entre consultas (lo pide el enunciado)
TIMEOUT = 3                  # s máximos esperando a OpenWeather o a API_Central
MAX_CIUDADES_PLAN_GRATIS = 4  # 4 ciudades x 15 consultas/min = 60/min
URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
# Condiciones de OpenWeather que cuentan como lluvia (campo weather[0].main).
LLUVIA = {"Rain", "Drizzle", "Thunderstorm"}
RE_LINEA = re.compile(r"^\s*(WS-\d+)\s*=\s*(.+?)\s*$")


def log(texto: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {texto}", flush=True)


# ---------------------------------------------------------------------------
# Fichero de ciudades
# ---------------------------------------------------------------------------
def leer_ciudades(ruta: str) -> dict[str, str]:
    """{"WS-04": "Alicante,ES", ...}. Las líneas mal escritas se avisan y se
    saltan: un error de tecleo no debe parar la vigilancia de las demás WS."""
    ciudades = {}
    try:
        with open(ruta, encoding="utf-8") as f:
            for n, linea in enumerate(f, 1):
                linea = linea.split("#", 1)[0].strip()      # quitar comentarios
                if not linea:
                    continue
                encontrado = RE_LINEA.match(linea)
                if encontrado:
                    ciudades[encontrado.group(1)] = encontrado.group(2)
                else:
                    log(f"[AVISO] {ruta}, línea {n}: no se entiende ({linea!r}). "
                        f"Formato: WS-04 = Alicante,ES")
    except FileNotFoundError:
        pass                     # sin fichero = sin ciudades (se crea desde el menú)
    return ciudades


def escribir_ciudades(ruta: str, ciudades: dict[str, str]) -> None:
    """Guarda el fichero entero. Se escribe en uno temporal y se renombra:
    os.replace es atómico, así el hilo de consultas nunca lee medio fichero."""
    temporal = ruta + ".tmp"
    with open(temporal, "w", encoding="utf-8") as f:
        f.write("# Ciudad de cada estación de riego (se aplica sin reiniciar)\n")
        for ws_id in sorted(ciudades):
            f.write(f"{ws_id} = {ciudades[ws_id]}\n")
    os.replace(temporal, ruta)


def leer_api_key(ruta: str) -> str:
    """API key de OpenWeather: variable de entorno o fichero (primera línea)."""
    clave = os.environ.get("OPENWEATHER_API_KEY", "").strip()
    if clave:
        return clave
    try:
        with open(ruta, encoding="utf-8") as f:
            return f.readline().strip()
    except FileNotFoundError:
        return ""


# ---------------------------------------------------------------------------
# OpenWeather
# ---------------------------------------------------------------------------
class ErrorClima(Exception):
    """No hay dato de clima de una ciudad (el motivo va en el mensaje)."""


def consultar_clima(ciudad: str, api_key: str, url: str = URL_OPENWEATHER) -> dict:
    """Clima actual de una ciudad: {"ciudad","temp","lluvia","alerta","descripcion"}.

    units=metric: temperatura en ºC (por defecto OpenWeather la da en kelvin).
    lang=es: descripción en castellano ("lluvia ligera", "cielo claro"...).
    """
    if not api_key:
        raise ErrorClima("falta la API key de OpenWeather")
    try:
        r = requests.get(url, timeout=TIMEOUT,
                         params={"q": ciudad, "appid": api_key, "units": "metric", "lang": "es"})
    except requests.RequestException as e:
        raise ErrorClima(f"OpenWeather no responde ({e.__class__.__name__})") from None
    if r.status_code == 401:
        raise ErrorClima("API key no válida o aún no activada (puede tardar unas horas)")
    if r.status_code == 404:
        raise ErrorClima(f"ciudad no encontrada: {ciudad}")
    if r.status_code == 429:
        raise ErrorClima("demasiadas consultas (límite del plan gratuito)")
    if r.status_code != 200:
        raise ErrorClima(f"OpenWeather responde HTTP {r.status_code}")
    try:
        datos = r.json()
        temp = float(datos["main"]["temp"])          # lo que pide el enunciado
        tiempo = (datos.get("weather") or [{}])[0]
    except (ValueError, KeyError, TypeError, IndexError):
        raise ErrorClima("respuesta de OpenWeather sin temperatura") from None
    # Llueve si la condición principal es de lluvia o si viene el bloque "rain"
    # (milímetros en la última hora).
    lluvia = tiempo.get("main") in LLUVIA or "rain" in datos
    return {"ciudad": datos.get("name") or ciudad, "temp": round(temp, 1),
            "lluvia": lluvia, "alerta": temp < 0 or lluvia,
            "descripcion": tiempo.get("description", "")}


# ---------------------------------------------------------------------------
# Oficina meteorológica
# ---------------------------------------------------------------------------
class OficinaClima:
    def __init__(self, url_api: str, api_key_api: str, ruta_ciudades: str,
                 api_key_ow: str, url_ow: str = URL_OPENWEATHER):
        self.url_api = url_api.rstrip("/")
        self.cabeceras = {"Authorization": f"Bearer {api_key_api}"}
        self.ruta = ruta_ciudades
        self.api_key_ow = api_key_ow
        self.url_ow = url_ow
        self.lock = threading.Lock()         # ciudades y último clima (dos hilos)
        self.ciudades = leer_ciudades(ruta_ciudades)
        self.texto = self._leer_texto()
        self.ultimo = {}                     # ws_id -> último clima enviado
        self.alertas = set()                 # WS con alerta activa
        self.por_quitar = set()              # WS quitadas que CENTRAL aún no sabe
        self.api_ok = None                   # ¿responde API_Central?
        self.ow_ok = None                    # ¿responde OpenWeather?
        self.parar = threading.Event()

    def _leer_texto(self) -> str | None:
        """El fichero de ciudades tal cual (None si no existe).

        Se compara el texto y no la hora de modificación: en Windows dos
        escrituras seguidas (menos de ~15 ms) pueden quedar con la misma hora
        y el cambio no se vería. Son pocas líneas: leerlo cada 4 s no cuesta."""
        try:
            with open(self.ruta, encoding="utf-8") as f:
                return f.read()
        except OSError:
            return None

    # ---------------------------------------------------- fichero en caliente
    def recargar_si_cambia(self) -> None:
        """Si alguien ha editado el fichero (a mano o desde el menú), se vuelve
        a leer. Las WS que desaparecen dejan de vigilarse y se apuntan para
        avisar a CENTRAL (DELETE /clima/WS-04): olvida su clima y les quita la
        alerta, porque ya no sabemos su clima y no tiene sentido dejarlas
        paradas ni enseñar un dato viejo."""
        texto = self._leer_texto()
        if texto == self.texto:
            return
        self.texto = texto
        nuevas = leer_ciudades(self.ruta)
        with self.lock:
            antes = self.ciudades
            self.ciudades = nuevas
        for ws_id in sorted(set(antes) | set(nuevas)):
            if antes.get(ws_id) != nuevas.get(ws_id):
                log(f"[CIUDADES] {ws_id}: {antes.get(ws_id, '-')} -> {nuevas.get(ws_id, '-')}")
        # Si una WS se quita y se vuelve a poner antes de avisar, no se quita.
        self.por_quitar = (self.por_quitar | (set(antes) - set(nuevas))) - set(nuevas)
        if len(set(nuevas.values())) > MAX_CIUDADES_PLAN_GRATIS:
            log(f"[AVISO] Hay {len(set(nuevas.values()))} ciudades distintas: con una "
                f"consulta cada {INTERVALO} s se pasa del límite del plan gratuito (60/min)")

    # ------------------------------------------------------------- API_Central
    def _api(self, metodo: str, ruta: str, **extra) -> bool:
        """Llamada a API_Central. Devuelve True si fue bien. Avisa solo cuando
        cambia (no cada 4 s) de si API_Central responde o no."""
        try:
            r = requests.request(metodo, self.url_api + ruta, headers=self.cabeceras,
                                 timeout=TIMEOUT, **extra)
            ok = r.status_code < 500
            if r.status_code == 401:
                log("[ERROR] API_Central rechaza nuestra clave (WM_API_KEY)")
            elif r.status_code == 404:
                log(f"[AVISO] API_Central: {ruta} no existe (¿WS no registrada en CENTRAL?)")
            detalle = "" if ok else f"HTTP {r.status_code}"
        except requests.RequestException as e:
            ok, detalle = False, e.__class__.__name__
        if ok != self.api_ok:
            if ok:
                log("[OK] Conectado con API_Central: se reenvía el estado del clima")
            else:
                log(f"[ERROR] Imposible conectar con API_Central ({detalle}). Se reintenta "
                    f"cada {INTERVALO} s")
            self.api_ok = ok
        return ok

    def _cancelar(self, ws_id: str) -> None:
        if self._api("DELETE", f"/clima/{ws_id}/alerta"):
            self.alertas.discard(ws_id)
            log(f"[CLIMA] {ws_id}: fin de la alerta climática")

    def _avisar_quitadas(self) -> None:
        """Avisa a CENTRAL de las WS quitadas. Si API_Central no responde, se
        quedan apuntadas y se reintenta en la siguiente vuelta (cada 4 s)."""
        for ws_id in sorted(self.por_quitar):
            if self._api("DELETE", f"/clima/{ws_id}"):
                self.por_quitar.discard(ws_id)
                self.alertas.discard(ws_id)
                with self.lock:
                    self.ultimo.pop(ws_id, None)
                log(f"[CIUDADES] {ws_id}: CENTRAL deja de mostrar su clima")

    # -------------------------------------------------------- una vuelta
    def ciclo(self) -> None:
        """Una consulta completa: recarga ciudades, pregunta a OpenWeather (una
        vez por ciudad) y manda a API_Central el clima de cada WS."""
        self.recargar_si_cambia()
        self._avisar_quitadas()
        with self.lock:
            ciudades = dict(self.ciudades)
        clima_de, errores = {}, {}
        for ciudad in sorted(set(ciudades.values())):
            try:
                clima_de[ciudad] = consultar_clima(ciudad, self.api_key_ow, self.url_ow)
            except ErrorClima as e:
                errores[ciudad] = str(e)

        # Estado de OpenWeather para CENTRAL (y por pantalla, solo si cambia).
        ow_ok = not errores
        detalle = "; ".join(f"{c}: {e}" for c, e in errores.items())
        if ow_ok != self.ow_ok or (not ow_ok and detalle != getattr(self, "detalle_ow", "")):
            if ow_ok:
                log("[OK] OpenWeather responde")
            else:
                log(f"[ERROR] Sin datos de OpenWeather: {detalle}. Las alertas se quedan "
                    f"como estaban")
            self.ow_ok, self.detalle_ow = ow_ok, detalle
        if ciudades:
            self._api("PUT", "/clima/openweather", json={"ok": ow_ok, "detalle": detalle})

        for ws_id, ciudad in sorted(ciudades.items()):
            clima = clima_de.get(ciudad)
            if clima is None:
                continue                     # sin dato: la alerta no se toca
            if not self._api("PUT", f"/clima/{ws_id}", json=clima):
                continue
            with self.lock:
                self.ultimo[ws_id] = clima
            if clima["alerta"] and ws_id not in self.alertas:
                self.alertas.add(ws_id)
                motivo = "helada" if clima["temp"] < 0 else "lluvia"
                log(f"[ALERTA] {ws_id} ({clima['ciudad']}): {motivo}, {clima['temp']} ºC, "
                    f"{clima['descripcion']}. CENTRAL parará la estación")
            elif not clima["alerta"] and ws_id in self.alertas:
                self._cancelar(ws_id)

    def bucle(self) -> None:
        while not self.parar.is_set():
            inicio = time.monotonic()
            try:
                self.ciclo()
            except Exception as e:           # nunca dejar morir el hilo
                log(f"[ERROR] Inesperado en la consulta: {e!r}")
            # Espera lo que falte hasta 4 s (la consulta ya ha tardado algo).
            self.parar.wait(max(0.0, INTERVALO - (time.monotonic() - inicio)))

    # ------------------------------------------------------------- menú
    def cambiar_ciudad(self, ws_id: str, ciudad: str | None) -> None:
        """Añade, cambia (ciudad) o quita (None) la ciudad de una WS. Se guarda
        en el fichero, y el hilo de consultas lo aplica en la siguiente vuelta."""
        with self.lock:
            ciudades = dict(self.ciudades)
        if ciudad is None:
            ciudades.pop(ws_id, None)
        else:
            ciudades[ws_id] = ciudad
        escribir_ciudades(self.ruta, ciudades)

    def mostrar(self) -> None:
        with self.lock:
            ciudades, ultimo = dict(self.ciudades), dict(self.ultimo)
        print(f"\n  {'WS':<7}{'CIUDAD':<24}{'TEMP':>8}  ESTADO")
        for ws_id, ciudad in sorted(ciudades.items()):
            c = ultimo.get(ws_id)
            if c is None:
                print(f"  {ws_id:<7}{ciudad:<24}{'-':>8}  sin datos todavía")
            else:
                estado = "ALERTA" if c["alerta"] else "ok"
                print(f"  {ws_id:<7}{ciudad:<24}{c['temp']:>6} ºC  {estado} ({c['descripcion']})")
        if not ciudades:
            print("  (ninguna: añade una con la opción 2)")
        print(f"  API_Central: {'OK' if self.api_ok else 'SIN CONEXIÓN' if self.api_ok is False else '-'}"
              f" · OpenWeather: {'OK' if self.ow_ok else 'ERROR' if self.ow_ok is False else '-'}\n")

    def menu(self) -> None:
        opciones = ("\n=== WM_W · Oficina meteorológica ===\n"
                    "  1 = ver ciudades y clima\n"
                    "  2 = añadir o cambiar la ciudad de una WS\n"
                    "  3 = quitar una WS\n"
                    "  q = salir\n")
        print(opciones)
        while True:
            try:
                opcion = input("> ").strip().lower()
            except EOFError:
                # Sin teclado (por ejemplo, en Docker sin -it): se sigue
                # consultando; las ciudades se cambian editando el fichero.
                self.parar.wait()
                return
            if opcion == "1":
                self.mostrar()
            elif opcion in ("2", "3"):
                ws_id = input("ID de la estación (ej. WS-04): ").strip().upper()
                if not re.fullmatch(r"WS-\d+", ws_id):
                    print("ID no válido")
                    continue
                if opcion == "2":
                    ciudad = input("Ciudad (ej. Alicante,ES): ").strip()
                    if not ciudad or "=" in ciudad or "#" in ciudad:
                        print("Ciudad no válida")
                        continue
                    self.cambiar_ciudad(ws_id, ciudad)
                    print(f"{ws_id} -> {ciudad} (se aplica en la próxima consulta)")
                else:
                    self.cambiar_ciudad(ws_id, None)
                    print(f"{ws_id} quitada (CENTRAL deja de mostrar su clima en la próxima consulta)")
            elif opcion == "q":
                return
            else:
                print(opciones)


def main() -> None:
    p = argparse.ArgumentParser(description="WM_W: oficina meteorológica de WaterManagement")
    p.add_argument("api_central", help="URL de API_Central (https://...)")
    p.add_argument("--ciudades", default=os.environ.get("WM_W_CIUDADES", "ciudades.txt"),
                   help="fichero con la ciudad de cada WS (por defecto ciudades.txt)")
    p.add_argument("--clave-ow", default=os.environ.get("WM_W_CLAVE_OW", "openweather.key"),
                   help="fichero con la API key de OpenWeather (o variable OPENWEATHER_API_KEY)")
    p.add_argument("--url-openweather", default=URL_OPENWEATHER, help=argparse.SUPPRESS)
    args = p.parse_args()

    api_key_ow = leer_api_key(args.clave_ow)
    if not api_key_ow:
        log(f"[ERROR] Falta la API key de OpenWeather (fichero {args.clave_ow} o variable "
            f"OPENWEATHER_API_KEY). WM_W seguirá en marcha avisando del error")
    api_key_api = os.environ.get("WM_API_KEY", "")
    if not api_key_api:
        log("[ERROR] Falta WM_API_KEY: API_Central rechazará los datos de clima")
    if not os.path.exists(args.ciudades):
        escribir_ciudades(args.ciudades, {})
        log(f"Creado {args.ciudades} vacío: añade ciudades con la opción 2 o editándolo")

    oficina = OficinaClima(args.api_central, api_key_api, args.ciudades, api_key_ow,
                           args.url_openweather)
    hilo = threading.Thread(target=oficina.bucle, daemon=True)
    hilo.start()
    log(f"Consultando OpenWeather cada {INTERVALO} s. Ciudades en {args.ciudades}")
    try:
        oficina.menu()
    except KeyboardInterrupt:
        pass
    oficina.parar.set()
    log("WM_W detenida")
    sys.exit(0)


if __name__ == "__main__":
    main()
