# Certificado de CENTRAL

El socket Monitor–CENTRAL va con TLS. CENTRAL presenta su certificado y el
Monitor **solo acepta ese certificado**: así sabe que habla con nuestra
CENTRAL y no con un impostor en medio (MITM).

- `central.crt`: certificado **público**. Va en esta carpeta y se sube al
  repositorio: el Monitor lo necesita para comprobar a CENTRAL. No es secreto.
- `central.key`: clave **privada**. **Nunca** se sube (`*.key` está en
  `.gitignore`). Solo la tiene CENTRAL, en Railway.

## Crearlo (una sola vez, lo hace quien despliega CENTRAL)

En Git Bash, desde la raíz del repo:

```bash
MSYS_NO_PATHCONV=1 openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout central.key -out certs/central.crt -subj "/CN=WM_Central"
```

- `req -x509`: crea un certificado autofirmado (no lo firma ninguna autoridad).
- `-newkey rsa:2048 -nodes`: con una clave RSA nueva de 2048 bits, sin contraseña.
- `-days 365`: válido un año.
- `MSYS_NO_PATHCONV=1`: evita que Git Bash convierta `/CN=...` en una ruta de Windows.

Después: subir `certs/central.crt` y dar `central.key` a CENTRAL (en Railway,
como variable o fichero; nunca en el repo). Si se crea otro, hay que volver a
subir `certs/central.crt` y reconstruir la imagen del Monitor.
