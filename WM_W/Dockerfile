# Imagen de WM_W (oficina meteorológica, Release 2). Va en el PC 1 del
# laboratorio, junto a los WM_FO (guía de despliegue de la Release 2).
#
# Se construye desde la RAÍZ del repo:
#     docker build -f WM_W/Dockerfile -t wm-w .
# Lo arranca scripts/pc_wm_w.ps1. A mano:
#     docker run -it --rm -v "%cd%\wm_w_datos:/datos" -e WM_API_KEY=... \
#         -e OPENWEATHER_API_KEY=... wm-w https://<dominio de wm-api>
#
# La carpeta /datos se monta desde el PC: ahí está ciudades.txt. Así el
# profesor puede cambiar ciudades editando el fichero en Windows (o desde el
# menú del contenedor) sin reiniciar nada.

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY WM_W/ WM_W/

# Fichero de ciudades en el volumen montado; la API key de OpenWeather llega
# en la variable OPENWEATHER_API_KEY (o en /datos/openweather.key).
ENV WM_W_CIUDADES=/datos/ciudades.txt \
    WM_W_CLAVE_OW=/datos/openweather.key
RUN mkdir -p /datos

# ENTRYPOINT (y no CMD): lo que se escriba tras "docker run ... wm-w" son los
# argumentos de WM_W, empezando por la URL de API_Central.
ENTRYPOINT ["python", "-m", "WM_W.WM_W"]
