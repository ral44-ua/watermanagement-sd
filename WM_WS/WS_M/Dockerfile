# Imagen del Monitor de una WS (WM_WS_M).
#
# Se construye desde la RAÍZ del repo (necesita common/ y certs/):
#     docker build -f WM_WS/WS_M/Dockerfile -t wm-ws-m .
# Ejecutar (con -it: tiene menú). El volumen guarda el token de WM_Registry,
# para que al relanzar el Monitor se autentique solo:
#     docker run -it --rm --name ws04-m --network wm -v wm-ws04m:/datos \
#         -e WM_REGISTRY_API_KEY wm-ws-m 9100 CENTRAL WS-04 \
#         --ubicacion "River Park" --registry https://REGISTRY --ip IP_DEL_PC
# "-e WM_REGISTRY_API_KEY" sin valor copia la variable del PC: la clave no
# aparece escrita en la orden.

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    WM_ESTADO_DIR=/datos \
    WM_CERT_CENTRAL=/app/certs/central.crt

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/ common/
COPY certs/ certs/
COPY WM_WS/__init__.py WM_WS/__init__.py
COPY WM_WS/WS_M/ WM_WS/WS_M/

RUN mkdir -p /datos

EXPOSE 9100

ENTRYPOINT ["python", "-m", "WM_WS.WS_M.WM_WS_M"]
