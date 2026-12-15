# Imagen de API_Central (API REST pública de WaterManagement, Release 2).
#
# Se construye desde la RAÍZ del repo:
#     docker build -f API_Central/Dockerfile -t wm-api .
# Probar en local (CENTRAL con su panel web en el puerto 8080 de este PC):
#     docker run --rm -p 5000:5000 -e WM_CENTRAL_URL=http://host.docker.internal:8080 \
#         -e WM_INTERNO_CLAVE=... -e WM_API_KEY=... wm-api
#
# En Railway: servicio "wm-api", variable RAILWAY_DOCKERFILE_PATH=API_Central/Dockerfile,
# "Generate Domain" al puerto 5000 (el Front y WM_W la usan por https) y
# WM_CENTRAL_URL=http://wm-central.railway.internal:8080 (red interna).
# No necesita volumen: no guarda nada, todo se lo pregunta a CENTRAL.

FROM python:3.12-slim

# PYTHONUNBUFFERED: los print salen al momento en los logs.
# PYTHONDONTWRITEBYTECODE: no crea carpetas __pycache__.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Primero las librerías (capa en caché) y después el código.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY API_Central/ API_Central/

ENV PORT=5000
EXPOSE 5000

# "exec": python es el proceso principal y recibe el SIGTERM de Railway.
CMD exec python -m API_Central.API_Central
