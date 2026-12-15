# Imagen de WM_Registry (API REST de alta y baja de las WS, con su BD SQLite).
#
# Se construye desde la RAÍZ del repo, porque necesita también common/:
#     docker build -f WM_Registry/Dockerfile -t wm-registry .
# Probar en local:
#     docker run --rm -p 8443:8443 -e WM_REGISTRY_API_KEY=... -e WM_TOKEN_SECRET=... wm-registry
# (y -e WM_CENTRAL_URL=... -e WM_INTERNO_CLAVE=... para que avise a CENTRAL
# de las altas y bajas)
#
# En Railway: variable RAILWAY_DOCKERFILE_PATH=WM_Registry/Dockerfile, las
# claves en Variables, un volumen montado en /data y "Generate Domain" al
# puerto 8443. Railway da el https:// (ver docs/railway.md).

FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/ common/
COPY WM_Registry/ WM_Registry/

# La BD en /data para que sobreviva a los redespliegues (volumen de Railway).
# Las claves NO van aquí: se pasan como variables de entorno.
ENV BD=/data/wm_registry.db \
    PORT=8443
RUN mkdir -p /data

EXPOSE 8443

CMD ["python", "-m", "WM_Registry.WM_Registry"]
