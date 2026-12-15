# Imagen del Front (Node.js + Express): la página de monitorización que
# consulta API_Central. Es de solo lectura.
#
# Se construye desde la RAÍZ del repo, como las demás imágenes:
#     docker build -f WM_Front/Dockerfile -t wm-front .
# Probar en local (con API_Central, o la falsa: node WM_Front/test/api_falsa.js 8000):
#     docker run --rm -p 3000:3000 -e API_CENTRAL_URL=http://host.docker.internal:8000 wm-front
#
# En Railway: RAILWAY_DOCKERFILE_PATH=WM_Front/Dockerfile, la variable
# API_CENTRAL_URL y "Generate Domain" (ver docs/railway.md).

FROM node:22-slim

ENV NODE_ENV=production \
    PORT=3000

WORKDIR /app

# Primero solo las dependencias: si no cambian, Docker reutiliza esta capa.
# "npm ci" instala exactamente las versiones de package-lock.json.
COPY WM_Front/package.json WM_Front/package-lock.json ./
RUN npm ci --omit=dev

COPY WM_Front/servidor.js ./
COPY WM_Front/publico/ publico/

EXPOSE 3000

# Sin privilegios de root: el usuario "node" ya viene en la imagen.
USER node

CMD ["node", "servidor.js"]
