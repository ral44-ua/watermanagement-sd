"""
Servidor de sockets de CENTRAL para los Monitores (WM_WS_M). Release 2.

Seguridad (D1):
  1. TLS. Cada conexión se envuelve en TLS con el certificado de CENTRAL
     (certs/central.crt + su clave privada, que nunca está en el repositorio).
     El Monitor solo acepta ESE certificado: si alguien se pone en medio
     (MITM) con otro, el Monitor corta antes de enviar su token.
  2. Autenticación con el token que la WS obtuvo de WM_Registry. CENTRAL lo
     comprueba ella sola (firma HMAC con WM_TOKEN_SECRET y caducidad, ver
     common/credenciales.py): no necesita llamar a Registry, así que si
     Registry se cae las WS ya registradas siguen entrando.
  3. Si el AUTH es correcto, CENTRAL devuelve la clave AES ÚNICA de esa WS.
     Desde ahí, todas las tramas van cifradas con ella.

Protocolo (contrato del reparto, "Monitor y CENTRAL"):
  - Al conectar (ya dentro de TLS): el Monitor envía ENQ y CENTRAL responde ACK.
  - Tramas <STX>DATA<ETX><LRC> (common/protocol.py):
        AUTH#WS-04#<token>#<AUTO|MANUAL>#<ip del PC>
            -> OK#AUTH#<clave AES en base64>
            -> KO#AUTH#TOKEN_INVALIDO | TOKEN_CADUCADO | NO_REGISTRADA
                      | CLAVE_REVOCADA | YA_CONECTADA | FORMATO
        C#<cifrado de "ALIVE#WS-04">        -> C#<cifrado de "OK#ALIVE">
        C#<cifrado de "LEAK#WS-04#motivo">  -> C#<cifrado de "OK#LEAK">
        C#<cifrado de "RECOVERED#WS-04">    -> C#<cifrado de "OK#RECOVERED">
        C#<algo que no se puede descifrar>  -> KO#CIFRADO
        cualquier C#... tras restaurar claves -> KO#CLAVE_REVOCADA (y se cierra)
  - La trama REGISTER de la Release 1 desaparece: el alta es solo por WM_Registry.
  - Una WS con las claves restauradas solo entra con MANUAL (opción del menú
    del Monitor). La reconexión automática usa AUTO y se rechaza.
  - La conexión es persistente: si se cae, o pasan 5 s sin ALIVE, la WS
    pasa a DESCONECTADA.

Por qué las respuestas de error (KO#CIFRADO, KO#CLAVE_REVOCADA) van en claro:
si la clave no coincide, una respuesta cifrada tampoco la entendería el
Monitor. No contienen nada secreto.

Hilos:
  - uno que acepta conexiones;
  - uno por cada Monitor conectado (el saludo TLS se hace en ese hilo: un
    cliente lento no frena al resto);
  - un watchdog que cada segundo busca estaciones sin ALIVE.
"""

from __future__ import annotations      # "X | None" en Python 3.9

import os
import re
import socket
import ssl
import tempfile
import threading
import time

from WM_Central import auditoria as au
from common.cifrado import ErrorCifrado, cifrar, descifrar
from common.credenciales import TokenCaducado, TokenInvalido, verificar_token
from common.protocol import ACK, ENQ, NACK, enviar_trama, leer_byte, recibir_trama

SEG_SIN_ALIVE = 5        # contrato: sin ALIVE durante 5 s -> DESCONECTADA
SEG_SALUDO_TLS = 10      # tiempo máximo para el saludo TLS y el ENQ


def contexto_tls(ruta_cert: str | None = None, ruta_key: str | None = None) -> ssl.SSLContext:
    """Contexto TLS de servidor con el certificado de CENTRAL.

    De dónde salen el certificado y la clave privada (en este orden):
      - los parámetros (--cert y --key de WM_Central);
      - variables con la RUTA: WM_CENTRAL_CERT y WM_CENTRAL_KEY;
      - variables con el CONTENIDO PEM: WM_CENTRAL_CERT_PEM y WM_CENTRAL_KEY_PEM.
        Es lo cómodo en Railway: se pega el fichero entero en la variable y
        así la clave privada no está en la imagen ni en el repositorio.
      - por defecto, el certificado público del repo: certs/central.crt.
    """
    ruta_cert = ruta_cert or os.environ.get("WM_CENTRAL_CERT") or \
        _pem_a_fichero("WM_CENTRAL_CERT_PEM") or "certs/central.crt"
    ruta_key = ruta_key or os.environ.get("WM_CENTRAL_KEY") or \
        _pem_a_fichero("WM_CENTRAL_KEY_PEM")
    if not ruta_key:
        raise ValueError("Falta la clave privada del certificado de CENTRAL "
                         "(--key, WM_CENTRAL_KEY o WM_CENTRAL_KEY_PEM)")
    # PROTOCOL_TLS_SERVER: negocia la versión más alta que soporten los dos
    # y nunca SSLv2/SSLv3. Mínimo TLS 1.2 (las versiones anteriores están rotas).
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(ruta_cert, ruta_key)
    return ctx


def _pem_a_fichero(variable: str) -> str | None:
    """load_cert_chain solo acepta rutas: si el PEM viene en una variable de
    entorno, se escribe en un fichero temporal que solo puede leer este
    usuario (mkstemp lo crea con permisos 600)."""
    contenido = os.environ.get(variable)
    if not contenido:
        return None
    # En Railway a veces los saltos de línea se pegan como "\n" literales.
    contenido = contenido.replace("\\n", "\n")
    fd, ruta = tempfile.mkstemp(suffix=".pem")
    with os.fdopen(fd, "w") as f:
        f.write(contenido)
    return ruta


class ServidorSockets:
    def __init__(self, central, puerto: int, ctx_tls: ssl.SSLContext | None = None,
                 seg_sin_alive: float = SEG_SIN_ALIVE):
        self.central = central          # objeto Central (WM_Central.py)
        self.puerto = puerto
        self.ctx_tls = ctx_tls          # None solo en algún test antiguo: sin TLS
        self.seg_sin_alive = seg_sin_alive
        # ws_id -> socket de su Monitor. Lo usan el watchdog y expulsar()
        # para cerrar el socket de una WS. Varios hilos lo tocan: lleva lock.
        self.conexiones = {}
        self.lock_conexiones = threading.Lock()
        central.sockets = self

    # ------------------------------------------------------------- arranque
    def arrancar(self) -> int:
        """Abre el puerto y lanza los hilos. Devuelve el puerto real."""
        self.servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Mismo criterio que el Monitor de Rubén (crear_servidor en WM_WS_M):
        #  - Linux: SO_REUSEADDR deja reabrir el puerto nada más reiniciar
        #    CENTRAL, sin el "Address already in use" de unos segundos.
        #  - Windows: SO_REUSEADDR permitiría que DOS programas escuchen en el
        #    mismo puerto a la vez (con CENTRAL abierta dos veces, cada Monitor
        #    iría a una al azar). SO_EXCLUSIVEADDRUSE hace el puerto solo nuestro.
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):        # solo existe en Windows
            self.servidor.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            self.servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.servidor.bind(("0.0.0.0", self.puerto))   # todas las interfaces
        self.servidor.listen()
        self.puerto = self.servidor.getsockname()[1]
        # daemon=True: los hilos mueren solos al cerrar CENTRAL.
        threading.Thread(target=self._aceptar, daemon=True).start()
        threading.Thread(target=self._watchdog, daemon=True).start()
        self.central.log(f"Servidor de sockets escuchando en el puerto {self.puerto}"
                         + (" (TLS)" if self.ctx_tls else " (SIN TLS)"))
        return self.puerto

    def _aceptar(self):
        while True:
            conn, addr = self.servidor.accept()
            threading.Thread(target=self._atender, args=(conn, addr),
                             daemon=True).start()

    # ------------------------------------------------- un hilo por Monitor
    def _atender(self, conn, addr):
        # Estado de ESTA conexión (cada Monitor tiene el suyo, en su hilo):
        #   ws_id: se rellena cuando el AUTH es correcto.
        #   ip: la que manda el Monitor en el AUTH. Detrás del TCP proxy de
        #       Railway, addr[0] es la IP del proxy, no la del PC del aula.
        sesion = {"ws_id": None, "ip": addr[0]}
        try:
            # Saludo TLS aquí (y no en _aceptar) para que un cliente lento o
            # que no habla TLS solo bloquee su propio hilo. Con tiempo máximo:
            # alguien que abre el puerto y no dice nada no se queda para siempre.
            conn.settimeout(SEG_SALUDO_TLS)
            if self.ctx_tls is not None:
                conn = self.ctx_tls.wrap_socket(conn, server_side=True)
            # El ENQ se lee aparte: recibir_trama() descarta todo lo que no
            # sea STX, así que si lo usáramos el ENQ se perdería sin responder.
            if leer_byte(conn) != ENQ:
                conn.sendall(NACK)
                return
            conn.sendall(ACK)
            conn.settimeout(None)       # a partir de aquí manda el watchdog
            self.central.log(f"Conexión TLS de un Monitor desde {addr[0]}")
            while True:
                texto = recibir_trama(conn)
                respuesta, cerrar = self._despachar(texto, sesion, conn)
                enviar_trama(conn, respuesta)
                if cerrar:
                    return
        except ssl.SSLError as ex:
            # Alguien que no habla TLS, o que no acepta nuestro certificado.
            self.central.log(f"Saludo TLS fallido desde {addr[0]} ({ex.reason})")
        except (OSError, ValueError):
            # OSError incluye ConnectionError (socket cerrado), timeout y el
            # IOError de enviar_trama (sin ACK tras 3 intentos).
            # ValueError: trama que no es UTF-8 válido.
            pass
        finally:
            conn.close()
            self._conexion_perdida(sesion["ws_id"], conn)

    def _conexion_perdida(self, ws_id, conn):
        if ws_id is None:
            return
        with self.lock_conexiones:
            # Solo desconectamos si este socket sigue siendo el de esa WS.
            # Si el watchdog ya la desconectó, o el Monitor ya se ha vuelto a
            # conectar con otro socket, no hay que tocar nada.
            if self.conexiones.get(ws_id) is not conn:
                return
            del self.conexiones[ws_id]
        est = self.central.red.get(ws_id)
        self.central.log(f"{ws_id}: socket del Monitor cerrado -> DESCONECTADA")
        self.central.auditar(ws_id, au.DESCONEXION, est.ip, motivo="socket cerrado")
        self.central.aplicar(est, est.desconectar, motivo="DESCONEXION")

    # ----------------------------------------------------- tipos de trama
    def _despachar(self, texto, sesion, conn):
        """Procesa una trama. Devuelve (respuesta, ¿cerrar la conexión?)."""
        campos = texto.split("#")
        codigo = campos[0]
        if codigo == "AUTH":
            return self._auth(campos, sesion, conn), False
        if codigo == "C":
            return self._cifrada(texto[2:], sesion)
        if codigo in ("ALIVE", "LEAK", "RECOVERED"):
            # En la Release 2 todo va cifrado: una trama en claro se rechaza.
            # Si se aceptara, el cifrado se podría saltar simplemente no cifrando.
            return f"KO#{codigo}#SIN_CIFRAR", False
        return f"KO#{codigo}#Código desconocido", False

    # ----------------------------------------------------------------- AUTH
    def _auth(self, campos, sesion, conn):
        """AUTH#WS-04#<token>#<AUTO|MANUAL>#<ip>. Devuelve la respuesta.

        Comprobaciones, de la más barata a la más cara:
          formato -> token (firma y caducidad) -> registrada en CENTRAL y sin
          baja posterior al token -> claves restauradas (solo MANUAL) -> ya
          conectada. Solo si todo está bien se entrega la clave.
        """
        if sesion["ws_id"] is not None:
            return "KO#AUTH#YA_AUTENTICADA"
        if len(campos) < 5 or not re.fullmatch(r"WS-\d+", campos[1]) \
                or campos[3] not in ("AUTO", "MANUAL"):
            return "KO#AUTH#FORMATO"
        ws_id, token, modo, ip = campos[1], campos[2], campos[3], campos[4] or sesion["ip"]
        sesion["ip"] = ip

        def denegar(motivo, texto):
            self.central.log(f"{ws_id}: autenticación DENEGADA desde {ip} ({texto})")
            self.central.auditar(ws_id, au.AUTH_KO, ip, motivo=motivo, modo=modo)
            return f"KO#AUTH#{motivo}"

        # 1) Sin token = la WS no se ha dado de alta en WM_Registry. Es el
        #    caso de la guía: "intento sin registro -> denegación de CENTRAL".
        if not token or token == "-":
            return denegar("NO_REGISTRADA", "sin token: no se ha dado de alta en WM_Registry")

        # 2) Token: firmado por WM_Registry, de esta WS y sin caducar.
        if not self.central.secreto_token:
            return denegar("TOKEN_INVALIDO", "CENTRAL no tiene WM_TOKEN_SECRET")
        try:
            datos = verificar_token(token, self.central.secreto_token, ws_id)
        except TokenCaducado:
            return denegar("TOKEN_CADUCADO", "token caducado")
        except (TokenInvalido, ValueError):
            # ValueError: secreto demasiado corto (configuración mal hecha).
            return denegar("TOKEN_INVALIDO", "token no válido")

        # 3) ¿Sigue registrada? Tras una baja en Registry, CENTRAL apunta la
        #    hora y rechaza todo token emitido antes (iat): un token robado
        #    o antiguo no vale después de la baja.
        reg = self.central.bd.datos_registro(ws_id)
        if reg is not None and reg["baja_ts"] is not None and datos["iat"] <= reg["baja_ts"]:
            return denegar("NO_REGISTRADA", "dada de baja en WM_Registry")
        if reg is None or not reg["registrada"]:
            # Token válido y posterior a la baja: Registry la dio de alta pero
            # su aviso no llegó a CENTRAL (CENTRAL caída en ese momento). El
            # token firmado ya demuestra el alta, así que se da de alta aquí.
            # La ubicación real llegará cuando Registry reenvíe el aviso.
            est_previa = self.central.red.get(ws_id)
            ubicacion = est_previa.ubicacion if est_previa else "Pendiente de WM_Registry"
            self.central.alta_registry(ws_id, ubicacion, ip)
        est = self.central.red.get(ws_id)

        # 4) Claves restauradas: solo se vuelve con la opción MANUAL del menú.
        manual = modo == "MANUAL"
        if est.revocada and not manual:
            return denegar("CLAVE_REVOCADA", "claves restauradas: falta autenticación MANUAL")

        # 5) Comprobar y marcar como conectada dentro del lock de la estación:
        #    si dos Monitores con el mismo ID llegan a la vez, solo entra uno.
        with est.lock:
            if est.conectada:
                return denegar("YA_CONECTADA", "ya hay un Monitor conectado con ese ID")
            acciones = est.autenticada(manual=manual)
            est.ip = ip
            est.token_exp = datos["exp"]
        clave = self.central.claves.obtener_o_crear(ws_id)
        with self.lock_conexiones:
            self.conexiones[ws_id] = conn
        sesion["ws_id"] = ws_id
        # tras_evento fuera del lock de la estación (ver Central.tras_evento).
        self.central.tras_evento(est, acciones)
        self.central.log(f"{ws_id}: autenticada desde {ip} ({modo}) -> "
                         f"{est.estado_visible()}. Clave de cifrado entregada")
        self.central.auditar(ws_id, au.AUTH_OK, ip, modo=modo)
        return f"OK#AUTH#{clave}"

    # ----------------------------------------------------- tramas cifradas
    def _cifrada(self, datos, sesion):
        """C#<...>: se descifra con la clave de la WS de esta conexión."""
        ws_id = sesion["ws_id"]
        if ws_id is None:
            return "KO#C#NO_AUTENTICADA", False
        est = self.central.red.get(ws_id)
        clave = self.central.claves.get(ws_id)
        if est.revocada or clave is None:
            # Restaurar claves: se avisa y se cierra. El Monitor deja la WS
            # fuera de servicio y espera a la autenticación manual.
            self.central.log(f"{ws_id}: trama con claves restauradas -> KO#CLAVE_REVOCADA")
            return "KO#CLAVE_REVOCADA", True
        try:
            texto = descifrar(clave, datos, ws_id)
        except ErrorCifrado:
            self.central.marcar_error_cifrado(est, True, "socket")
            return "KO#CIFRADO", False
        self.central.marcar_error_cifrado(est, False, "socket")

        campos = texto.split("#")
        codigo = campos[0]
        if codigo not in ("ALIVE", "LEAK", "RECOVERED"):
            respuesta = f"KO#{codigo}#Código desconocido"
        elif len(campos) < 2 or campos[1] != ws_id:
            respuesta = f"KO#{codigo}#El ID no coincide con el autenticado"
        else:
            if codigo == "ALIVE":
                est.alive()             # solo apunta la hora: no cambia el estado
            elif codigo == "LEAK":
                motivo = campos[2] if len(campos) > 2 else "sin detalle"
                self.central.log(f"{ws_id}: FUGA detectada ({motivo})")
                self.central.auditar(ws_id, au.FUGA, est.ip, motivo=motivo)
                self.central.aplicar(est, est.fuga_detectada, motivo="FUGA")
            else:
                self.central.log(f"{ws_id}: fuga reparada")
                self.central.auditar(ws_id, au.FUGA_REPARADA, est.ip)
                self.central.aplicar(est, est.reparada)
            respuesta = f"OK#{codigo}"
        # La respuesta va cifrada con la misma clave.
        return "C#" + cifrar(clave, respuesta, ws_id), False

    # ----------------------------------------------- echar a un Monitor
    def expulsar(self, ws_id: str) -> None:
        """Cierra el socket del Monitor de esa WS (baja en Registry)."""
        with self.lock_conexiones:
            conn = self.conexiones.pop(ws_id, None)
        est = self.central.red.get(ws_id)
        if est is not None:
            self.central.aplicar(est, est.desconectar, motivo="BAJA")
        _cerrar(conn)

    # ------------------------------------------------------------ watchdog
    def _watchdog(self):
        """Cada segundo: la WS que lleve más de 5 s sin ALIVE -> DESCONECTADA."""
        while True:
            time.sleep(1)
            ahora = time.monotonic()
            for est in self.central.red.todas():
                with est.lock:
                    caducada = (est.conectada and
                                ahora - est.ultimo_alive > self.seg_sin_alive)
                if not caducada:
                    continue
                with self.lock_conexiones:
                    conn = self.conexiones.pop(est.ws_id, None)
                self.central.log(f"{est.ws_id}: {self.seg_sin_alive} s sin ALIVE -> DESCONECTADA")
                self.central.auditar(est.ws_id, au.DESCONEXION, est.ip,
                                     motivo=f"{self.seg_sin_alive} s sin ALIVE")
                self.central.aplicar(est, est.desconectar, motivo="DESCONEXION")
                _cerrar(conn)


def _cerrar(conn) -> None:
    """shutdown despierta al hilo que está bloqueado en recv() de ese
    socket; así termina y libera la conexión."""
    if conn is None:
        return
    try:
        conn.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    conn.close()
