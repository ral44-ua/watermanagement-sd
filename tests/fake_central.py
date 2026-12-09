"""
CENTRAL falsa (Release 2) para probar el Monitor sin el WM_Central de David.

Habla el mismo protocolo que la CENTRAL real (contrato del documento de reparto):
  - socket con TLS (certificado de CENTRAL);
  - AUTH#WS-04#<token>#<AUTO|MANUAL>#<ip> -> OK#AUTH#<clave AES> o KO#AUTH#<motivo>;
  - tramas cifradas C#<...> -> C#<OK#CODIGO cifrado>, KO#CIFRADO o KO#CLAVE_REVOCADA.
No vigila los ALIVE ni guarda nada: eso es trabajo de la CENTRAL real.

Uso manual (desde la raíz del repo):
    python -m tests.fake_central 9000 --cert certs/central.crt --key central.key
    (con WM_TOKEN_SECRET en el entorno comprueba los tokens de verdad;
     sin él, acepta cualquier token que no sea "-")
Órdenes por teclado mientras corre:
    revocar WS-04     restaurar claves: la WS queda fuera de servicio
    alterar WS-04     cambia la clave SOLO en este lado (mensajes no comprensibles)
"""
import argparse
import datetime
import os
import socket
import ssl
import threading

from common.cifrado import ErrorCifrado, cifrar, descifrar, generar_clave
from common.credenciales import TokenCaducado, TokenInvalido, verificar_token
from common.protocol import ACK, ENQ, enviar_trama, leer_byte, recibir_trama


def log(texto: str) -> None:
    print(f"[{datetime.datetime.now():%H:%M:%S}] CENTRAL falsa: {texto}", flush=True)


def crear_certificado(carpeta: str) -> tuple:
    """Certificado autofirmado + clave privada para los tests (como hace el
    comando openssl de certs/README.md). Devuelve (ruta .crt, ruta .key)."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    clave = ec.generate_private_key(ec.SECP256R1())
    nombre = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "WM_Central")])
    ahora = datetime.datetime.now(datetime.timezone.utc)
    publica = clave.public_key()
    cert = (x509.CertificateBuilder()
            .subject_name(nombre).issuer_name(nombre).public_key(publica)
            .serial_number(x509.random_serial_number())
            .not_valid_before(ahora - datetime.timedelta(days=1))
            .not_valid_after(ahora + datetime.timedelta(days=30))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(publica), critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(publica),
                           critical=False)
            .sign(clave, hashes.SHA256()))
    crt, key = os.path.join(carpeta, "central.crt"), os.path.join(carpeta, "central.key")
    with open(crt, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))
    with open(key, "wb") as f:
        f.write(clave.private_bytes(serialization.Encoding.PEM,
                                    serialization.PrivateFormat.PKCS8,
                                    serialization.NoEncryption()))
    return crt, key


class CentralFalsa:
    def __init__(self, cert: str, key: str, secreto: str = None):
        self.ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.ctx.load_cert_chain(cert, key)
        self.secreto = secreto
        self.lock = threading.Lock()
        self.claves = {}            # ws_id -> clave AES
        self.revocadas = set()
        self.auths = []             # cada AUTH recibido: dict con ws_id, token, modo, ip
        self.recibidas = []         # (ws_id, texto descifrado) de cada trama C#
        self.respuestas_auth = []   # respuestas forzadas para los próximos AUTH (tests)

    def arrancar(self, puerto: int = 0, host: str = "127.0.0.1") -> int:
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind((host, puerto))
        self.srv.listen()
        threading.Thread(target=self._aceptar, daemon=True).start()
        return self.srv.getsockname()[1]

    def _aceptar(self):
        while True:
            try:
                conn, addr = self.srv.accept()
            except OSError:
                return                                  # servidor cerrado
            threading.Thread(target=self._atender, args=(conn, addr), daemon=True).start()

    def _atender(self, conn, addr):
        ws_id = None
        try:
            conn = self.ctx.wrap_socket(conn, server_side=True)
            if leer_byte(conn) != ENQ:
                return
            conn.sendall(ACK)
            while True:
                texto = recibir_trama(conn)
                campos = texto.split("#")
                if campos[0] == "AUTH":
                    respuesta, ws_id = self._auth(campos)
                elif campos[0] == "C" and ws_id is not None:
                    respuesta = self._cifrada(ws_id, texto[2:])
                else:
                    respuesta = f"KO#{campos[0]}#NO_AUTENTICADA"
                enviar_trama(conn, respuesta)
                if respuesta == "KO#CLAVE_REVOCADA":
                    return                              # se cierra la sesión
        except (OSError, ValueError) as e:
            log(f"conexión de {addr[0]} terminada ({e.__class__.__name__})")
        finally:
            conn.close()

    def _auth(self, campos):
        if len(campos) < 5:
            return "KO#AUTH#FORMATO", None
        ws_id, token, modo, ip = campos[1:5]
        with self.lock:
            self.auths.append({"ws_id": ws_id, "token": token, "modo": modo, "ip": ip})
            if self.respuestas_auth:
                return self.respuestas_auth.pop(0), None
            try:
                if self.secreto:
                    verificar_token(token, self.secreto, ws_id)
                elif token == "-":
                    raise TokenInvalido("sin token")
            except TokenCaducado:
                return "KO#AUTH#TOKEN_CADUCADO", None
            except (TokenInvalido, ValueError):
                return "KO#AUTH#TOKEN_INVALIDO", None
            if ws_id in self.revocadas and modo != "MANUAL":
                return "KO#AUTH#CLAVE_REVOCADA", None
            self.revocadas.discard(ws_id)
            clave = self.claves.setdefault(ws_id, generar_clave())
        log(f"{ws_id} autenticada ({modo}, IP {ip})")
        return f"OK#AUTH#{clave}", ws_id

    def _cifrada(self, ws_id, datos):
        with self.lock:
            if ws_id in self.revocadas:
                return "KO#CLAVE_REVOCADA"
            clave = self.claves.get(ws_id)
        try:
            texto = descifrar(clave, datos, ws_id)
        except ErrorCifrado:
            log(f"Imposible conectar con {ws_id}: mensajes no comprensibles")
            return "KO#CIFRADO"
        with self.lock:
            self.recibidas.append((ws_id, texto))
        return "C#" + cifrar(clave, "OK#" + texto.split("#")[0], ws_id)

    # ------------------------------------------------ órdenes (tests y teclado)
    def revocar(self, ws_id):
        with self.lock:
            self.revocadas.add(ws_id)
            self.claves.pop(ws_id, None)

    def alterar(self, ws_id):
        with self.lock:
            self.claves[ws_id] = generar_clave()

    def cerrar(self):
        self.srv.close()


def main() -> None:
    p = argparse.ArgumentParser(description="CENTRAL falsa (Release 2) para probar el Monitor")
    p.add_argument("puerto", type=int)
    p.add_argument("--cert", default="certs/central.crt")
    p.add_argument("--key", default="central.key")
    args = p.parse_args()
    central = CentralFalsa(args.cert, args.key, os.environ.get("WM_TOKEN_SECRET"))
    central.arrancar(args.puerto, "0.0.0.0")
    log(f"escuchando con TLS en el puerto {args.puerto}. Órdenes: revocar WS-04 · alterar WS-04")
    try:
        while True:
            orden = input().split()
            if len(orden) == 2 and orden[0] in ("revocar", "alterar"):
                getattr(central, orden[0])(orden[1])
                log(f"{orden[0]} {orden[1]}: hecho")
    except (KeyboardInterrupt, EOFError):
        central.cerrar()


if __name__ == "__main__":
    main()
