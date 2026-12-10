# WM_WS_M.py - Monitor de la estación de riego
# Habla con la Central (socket), vigila a su Engine (HEALTH?) y tiene un menú.
# Variables de entorno: WM_REGISTRY_URL, WM_REGISTRY_CERT, WS_IP
# Uso: python3 WM_WS_M.py <ip_e> <puerto_e> <puerto_escucha_e> <ip_central> <puerto_central> <id_ws> [ubicacion]
import sys
import os
import socket
import threading
import time
import base64
import hashlib
import requests
from cryptography.fernet import Fernet
from cifrado import cifrar, descifrar
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import rsa, padding

# Relleno RSA (el mismo que usa la Central)
OAEP = padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()), algorithm=hashes.SHA256(), label=None)

# Bytes de control del protocolo con Central
ENQ = b'\x05'   # lo mandamos al conectar para ver si Central nos atiende
ACK = b'\x06'   # Central nos dice que sí
NACK = b'\x15'  # Central nos dice que no

# Socket con la Central (lo usan varios hilos)
sock_central_global = None

TIMEOUT_PULSO = 3           # segundos que esperamos la respuesta del engine
estacion_averiada = False   # True desde que avisamos de una avería hasta que se arregla
alerta_averia = None        # qué avería mandamos (ALERT#FUGA o ALERT#ENGINE_CAIDO), para repetirla al reconectar
LATIDO_CENTRAL = 2          # cada cuántos segundos mandamos PING a Central
lock_envio_central = threading.Lock()   # para que dos hilos no escriban a la vez en el socket

# Carpeta de datos (la comparten Monitor y Engine)
DIR_DATOS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "datos")
TIMEOUT_REGISTRY = 10       # segundos máximos esperando al Registry


def ruta_token(ws_id):
    return os.path.join(DIR_DATOS, f"token_{ws_id}.txt")


def ruta_clave(ws_id):
    return os.path.join(DIR_DATOS, f"clave_{ws_id}.key")


def ruta_clave_buena(ws_id):
    return os.path.join(DIR_DATOS, f"clave_{ws_id}.buena")


def ruta_publica_central():
    return os.path.join(DIR_DATOS, "central_publica.pem")


# Clave privada RSA de esta estación
def ruta_privada_monitor(ws_id):
    return os.path.join(DIR_DATOS, f"monitor_privada_{ws_id}.pem")


# Guarda un fichero. Si es secreto, solo lo puede leer su dueño (permisos 600)
def escribir_fichero(ruta, contenido, secreto=False):
    os.makedirs(DIR_DATOS, exist_ok=True)
    if isinstance(contenido, str):
        datos = contenido.encode("utf-8")
    else:
        datos = contenido
    if secreto:
        descriptor = os.open(ruta, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "wb") as f:
            f.write(datos)
    else:
        with open(ruta, "wb") as f:
            f.write(datos)


# Devuelve el token guardado (primera línea del fichero) o None
def leer_token(ws_id):
    contenido = leer_fichero(ruta_token(ws_id))
    if not contenido:
        return None
    lineas = contenido.splitlines()
    return lineas[0].strip()


# Segundos desde que llegó el token (segunda línea del fichero) o None
def edad_token(ws_id):
    contenido = leer_fichero(ruta_token(ws_id))
    try:
        return time.time() - float(contenido.splitlines()[1])
    except (AttributeError, IndexError, ValueError):
        return None


def borrar_token(ws_id):
    if os.path.exists(ruta_token(ws_id)):
        os.remove(ruta_token(ws_id))


def leer_fichero(ruta):
    try:
        with open(ruta, "r", encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return None



# --- Envíos a la Central ---

# Cifra una trama con la clave del fichero (se lee cada vez)
def cifrar_trama(ws_id, trama):
    clave = leer_fichero(ruta_clave(ws_id))
    if not clave:
        return None
    try:
        return cifrar(clave, {"trama": trama})
    except Exception:
        # La clave no es válida: se manda sin cifrar y la Central la rechazará
        return trama


# Manda una trama cifrada a la Central (acaba en "\n")
def avisar_central(ws_id, trama):
    if not sock_central_global:
        print(f"[{ws_id} - CLIENTE] Sin conexión con Central: no se puede enviar '{trama}'.")
        return
    linea = cifrar_trama(ws_id, trama)
    if linea is None:
        print(f"[{ws_id} - CLIENTE] Sin clave de cifrado: no se puede enviar '{trama}'.")
        return
    try:
        print(f"[{ws_id} - CLIENTE] Enviando '{trama}' (cifrado) a WM_Central...")
        with lock_envio_central:
            sock_central_global.sendall((linea + "\n").encode("utf-8"))
    except OSError as e:
        print(f"[{ws_id} - CLIENTE] No se pudo avisar a Central: {e}")


# Hilo: manda un PING cifrado a la Central cada 2 s
def enviar_latidos(ws_id):
    while True:
        time.sleep(LATIDO_CENTRAL)
        sock = sock_central_global   # copia, por si otro hilo lo pone a None
        linea = cifrar_trama(ws_id, "PING")
        if sock and linea:
            try:
                with lock_envio_central:
                    sock.sendall((linea + "\n").encode("utf-8"))
            except OSError:
                pass   # la caída la detecta mantener_conexion_central


# Avisa de una avería a la Central (solo la primera vez)
def reportar_averia(ws_id, motivo, alerta):
    global estacion_averiada, alerta_averia
    if estacion_averiada:
        return
    estacion_averiada = True
    alerta_averia = alerta
    print(f"\n[{ws_id} - ALERTA] {motivo}")
    avisar_central(ws_id, alerta)


# Avisa a la Central de que la avería se ha arreglado
def reportar_resuelta(ws_id):
    global estacion_averiada
    if not estacion_averiada:
        return
    estacion_averiada = False
    print(f"\n[{ws_id} - SALUD] El Engine vuelve a responder OK. Avería resuelta.")
    avisar_central(ws_id, "ALERT#RESUELTA")



# --- Servidor para el Engine ---

# Hilo: cada segundo pregunta HEALTH? al Engine (OK, KO o sin respuesta)
def health_pulse_worker(engine_socket, ws_id):
    print(f"[{ws_id} - SALUD] Iniciando monitoreo periódico cada 1s con el Engine...")
    engine_socket.settimeout(TIMEOUT_PULSO)

    while True:
        time.sleep(1)
        try:
            engine_socket.sendall(b"HEALTH?")
            respuesta = engine_socket.recv(1024)
        except socket.timeout:
            reportar_averia(ws_id, f"El Engine no responde en {TIMEOUT_PULSO}s.", "ALERT#ENGINE_CAIDO")
            break
        except OSError as e:
            reportar_averia(ws_id, f"Conexión con el Engine perdida ({e}).", "ALERT#ENGINE_CAIDO")
            break

        if respuesta == b"OK":
            reportar_resuelta(ws_id)
            continue
        if respuesta == b"KO":
            reportar_averia(ws_id, "¡El Engine ha respondido KO (avería/fuga)!", "ALERT#FUGA")
            continue
        if not respuesta:
            reportar_averia(ws_id, "El Engine ha cerrado la conexión.", "ALERT#ENGINE_CAIDO")
            break
        print(f"[{ws_id} - SALUD] Respuesta desconocida del Engine: {respuesta}")

    engine_socket.close()


# El Engine se conecta: le decimos qué estación es y empieza el pulso de salud
def handle_engine_connection(engine_socket, engine_address, ws_id):
    print(f"[{ws_id} - SERVIDOR] Engine conectado desde {engine_address}")
    engine_socket.sendall(f"ID#{ws_id}".encode("utf-8"))
    t_health = threading.Thread(target=health_pulse_worker, args=(engine_socket, ws_id), daemon=True)
    t_health.start()


# Espera a que se conecte el Engine (si se cae y vuelve, se acepta otra vez)
def start_engine_server(listen_port, ws_id):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", listen_port))
    server.listen(1)
    print(f"[{ws_id} - SERVIDOR] Esperando conexión local del Engine en el puerto {listen_port}...")

    while True:
        engine_sock, addr = server.accept()
        t = threading.Thread(target=handle_engine_connection, args=(engine_sock, addr, ws_id), daemon=True)
        t.start()



# --- Cliente de la Central ---

# IP de este equipo (o la de WS_IP)
def mi_ip():
    if os.environ.get("WS_IP"):
        return os.environ["WS_IP"]
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))   # no envía nada, solo elige la tarjeta de red
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return "127.0.0.1"


# Lee del socket hasta el primer "\n". Devuelve (línea, lo que sobra)
def leer_linea(sock, buffer=b""):
    while b"\n" not in buffer:
        trozo = sock.recv(4096)
        if not trozo:
            raise ConnectionError("Central cerró la conexión")
        buffer += trozo
    linea, resto = buffer.split(b"\n", 1)
    return linea.decode("utf-8", "replace").strip(), resto


# Monta la trama REG#id#token_cifrado#publica_monitor#ip (sin token, va vacío)
def trama_autenticacion(ws_id):
    token = leer_token(ws_id)
    pem_central = leer_fichero(ruta_publica_central())
    token_cifrado = ""
    if token and pem_central:
        publica_central = serialization.load_pem_public_key(pem_central.encode("utf-8"))
        # El token va cifrado con la pública de la Central
        token_cifrado = base64.b64encode(publica_central.encrypt(token.encode("utf-8"), OAEP)).decode("ascii")
    # Nuestra pública en base64 (para que no tenga saltos de línea)
    publica = base64.b64encode(publica_monitor_pem(ws_id).encode("utf-8")).decode("ascii")
    return f"REG#{ws_id}#{token_cifrado}#{publica}#{mi_ip()}\n"


# Descifra CLAVE#... con nuestra privada y la guarda en datos/
def guardar_clave_recibida(ws_id, linea):
    if not linea.startswith("CLAVE#"):
        raise ValueError(f"se esperaba CLAVE#..., ha llegado {linea[:30]!r}")
    cifrada = base64.b64decode(linea[len("CLAVE#"):])
    clave = cargar_privada_monitor(ws_id).decrypt(cifrada, OAEP)
    escribir_fichero(ruta_clave(ws_id), clave, secreto=True)
    # Copia para poder volver a ella con la opción 3 ("buena")
    escribir_fichero(ruta_clave_buena(ws_id), clave, secreto=True)


# Rechazos con los que hay que registrarse otra vez
MOTIVOS_SIN_REMEDIO = ("TOKEN_INVALIDO", "TOKEN_INCORRECTO", "TOKEN_ILEGIBLE", "DADA_DE_BAJA", "NO_EXISTE")


# Conecta, hace ENQ/ACK y se autentica. Devuelve (socket, resto), None (reintentar),
# "SIN_REGISTRO" (sin token o caducado) o "RECHAZADO" (NACK sin remedio)
def connect_to_central(central_ip, central_port, ws_id, ubicacion, silencioso=False):
    global sock_central_global

    # En los reintentos automáticos no se imprime nada
    def log(texto):
        if not silencioso:
            print(texto)

    trama = trama_autenticacion(ws_id)
    if trama is None:
        log(f"[{ws_id} - CLIENTE] Primero regístrate (1).")
        return "SIN_REGISTRO"
    log(f"[{ws_id} - CLIENTE] Conectando con Central en {central_ip}:{central_port}...")
    try:
        client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_sock.settimeout(5)
        client_sock.connect((central_ip, central_port))
        log(f"[{ws_id} - CLIENTE] Conexión física establecida. Enviando <ENQ>...")

        # 1. Saludo
        client_sock.sendall(ENQ)
        response = client_sock.recv(1)
        if response != ACK:
            log(f"[{ws_id} - CLIENTE] Central rechazó el apretón de manos inicial ({response}).")
            client_sock.close()
            return None

        # 2. Autenticación
        log(f"[{ws_id} - CLIENTE] ¡<ACK> recibido de WM_Central! Enviando autenticación (token cifrado)...")
        client_sock.sendall(trama.encode("utf-8"))

        reg_response = client_sock.recv(1)
        if reg_response != ACK:
            # Detrás del NACK llega el motivo (esperamos 2 s como mucho)
            motivo = None
            try:
                client_sock.settimeout(2)
                motivo, _ = leer_linea(client_sock)
            except Exception:
                pass
            client_sock.close()
            if motivo == "TOKEN_CADUCADO":
                borrar_token(ws_id)
                log(f"[{ws_id} - CLIENTE] Token caducado. Vuelve a registrarte (1).")
                return "SIN_REGISTRO"
            if motivo in MOTIVOS_SIN_REMEDIO:
                borrar_token(ws_id)
                print(f"[{ws_id} - CLIENTE] La Central ha rechazado la autenticación ({motivo}). "
                      "Vuelve a registrarte (1).")
                return "RECHAZADO"
            if motivo:
                log(f"[{ws_id} - CLIENTE] La Central ha rechazado la autenticación ({motivo}).")
            else:
                log(f"[{ws_id} - CLIENTE] La Central ha rechazado la autenticación.")
            return None   # p. ej. DUPLICADO: se reintenta

        # 3. Llega CLAVE#...: nuestra clave simétrica
        linea, resto = leer_linea(client_sock)
        guardar_clave_recibida(ws_id, linea)
        borrar_token(ws_id)   # el token es de un solo uso
        log(f"[{ws_id} - CLIENTE] ¡Autenticación OK! Clave simétrica recibida y guardada en {ruta_clave(ws_id)}")
        client_sock.settimeout(None)   # ya autenticados: sin límite de espera
        sock_central_global = client_sock
        return client_sock, resto

    except ConnectionRefusedError:
        log(f"[{ws_id} - CLIENTE] Error: No se pudo conectar a Central. Comprueba que WM_Central.py esté ejecutándose.")
        return None
    except Exception as e:
        log(f"[{ws_id} - CLIENTE] Error en la comunicación con Central: {e}")
        return None


# Descifra y enseña una orden de la Central
def procesar_mensaje_central(ws_id, linea):
    if not linea:
        return
    datos = descifrar(leer_fichero(ruta_clave(ws_id)), linea)
    if not isinstance(datos, dict) or "trama" not in datos:
        print(f"\n[{ws_id} - CENTRAL] Mensaje de la Central que no se puede descifrar: clave incorrecta.")
        return
    mensaje = str(datos["trama"])
    if mensaje == "ORDEN#BLOQUEAR":
        print(f"\n[{ws_id} - CENTRAL]  ORDEN#BLOQUEAR recibida: la estación pasa a FUERA DE SERVICIO por orden de Central.")
    elif mensaje == "ORDEN#CLAVE_REVOCADA":
        global clave_revocada
        clave_revocada = True   # así no se reintenta solo
        print(f"\n[{ws_id} - CENTRAL]  La Central ha REVOCADO nuestra clave: la estación queda FUERA DE SERVICIO."
              f"\n[{ws_id} - CENTRAL]  Para obtener una clave nueva hay que volver a autenticarse: 1 y luego 2.")
    elif mensaje == "ORDEN#ACTIVAR":
        print(f"\n[{ws_id} - CENTRAL]  ORDEN#ACTIVAR recibida: la estación vuelve a estar ACTIVADA (disponible).")
    else:
        print(f"\n[{ws_id} - CENTRAL] Mensaje desconocido de Central: {mensaje}")

REINTENTO_CENTRAL = 3   # segundos entre intentos normales
REINTENTO_CAIDA = 5     # segundos entre reintentos si se cae la Central
EDAD_MAX_TOKEN = 25     # si el token es más viejo, pedimos otro
clave_revocada = False  # la Central nos ha revocado la clave
reconectando = False    # True mientras reintentamos solos


# Hilo: conecta con la Central y escucha sus órdenes. Si se cae, reintenta
def mantener_conexion_central(central_ip, central_port, ws_id, ubicacion):
    global sock_central_global, reconectando, clave_revocada
    reconectando = False
    while not parar_conexion.is_set():   # se para con 0, 1, 2 o 4
        if reconectando:
            # Si no hay token o es viejo, pedimos otro al Registry
            edad = edad_token(ws_id)
            if not leer_token(ws_id) or edad is None or edad > EDAD_MAX_TOKEN:
                token_ok = False
                if registry_url:
                    token_ok = registrarse(ws_id, ubicacion, cerrar_conexion=False, silencioso=True)
                if not token_ok:
                    parar_conexion.wait(REINTENTO_CAIDA)   # otra vez en 5 s
                    continue
        resultado = connect_to_central(central_ip, central_port, ws_id, ubicacion, silencioso=reconectando)
        intento_terminado.set()          # el menú ya puede volver a pintarse
        if reconectando and not isinstance(resultado, tuple):
            if resultado == "RECHAZADO":
                break
            parar_conexion.wait(REINTENTO_CAIDA)
            continue
        if resultado in ("SIN_REGISTRO", "RECHAZADO"):
            # En Docker (sin menú) nos registramos solos
            if modo_automatico and registry_url and registrarse(ws_id, ubicacion, cerrar_conexion=False):
                continue
            break
        if resultado is None:
            print(f"[{ws_id} - CLIENTE] Reintentando conexión con Central en {REINTENTO_CENTRAL}s...")
            parar_conexion.wait(REINTENTO_CENTRAL)   # como sleep, pero se puede cortar
            continue
        sock, resto = resultado
        if reconectando:
            print(f"\n[{ws_id} - CLIENTE] WM_Central vuelve a estar disponible.")
            reconectando = False
        clave_revocada = False

        print(f"[{ws_id}] Canal con Central abierto y listo. Pulsa Ctrl+C para finalizar.\n")
        if estacion_averiada:
            # Si la avería sigue, se lo repetimos a la Central
            avisar_central(ws_id, alerta_averia)

        # Escuchamos a la Central hasta que se corte la conexión
        buffer = resto.decode("utf-8", "replace")
        try:
            while True:
                datos = sock.recv(1024)
                if not datos:
                    break
                buffer += datos.decode("utf-8", "replace")
                # Cada orden acaba en "\n": procesamos las completas
                while "\n" in buffer:
                    linea, buffer = buffer.split("\n", 1)
                    procesar_mensaje_central(ws_id, linea.strip())
        except OSError:
            pass

        print(f"\n[{ws_id} - CLIENTE] X Conexión con WM_Central perdida.")
        sock_central_global = None
        sock.close()
        # Si no ha sido revocación, baja ni corte a mano: reintentamos solos
        if not clave_revocada and not parar_conexion.is_set():
            print(f"[{ws_id} - CLIENTE] Imposible conectar con WM_Central. Reintentando...")
            reconectando = True
    reconectando = False
    print(f"[{ws_id} - CLIENTE] Ya no se intenta conectar con la Central.")



# --- Par RSA del Monitor ---

# La primera vez crea el par RSA y guarda la privada
def asegurar_par_monitor(ws_id):
    ruta = ruta_privada_monitor(ws_id)
    if os.path.exists(ruta):
        return False
    privada = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = privada.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                serialization.NoEncryption())
    escribir_fichero(ruta, pem, secreto=True)
    print(f"[{ws_id} - CLAVES] Par RSA del Monitor creado en {ruta}")
    return True


def cargar_privada_monitor(ws_id):
    asegurar_par_monitor(ws_id)
    with open(ruta_privada_monitor(ws_id), "rb") as f:
        return serialization.load_pem_private_key(f.read(), password=None)


# Nuestra clave pública en texto PEM
def publica_monitor_pem(ws_id):
    publica = cargar_privada_monitor(ws_id).public_key()
    return publica.public_bytes(serialization.Encoding.PEM,
                                serialization.PublicFormat.SubjectPublicKeyInfo).decode("utf-8")



# --- Registry (HTTPS) ---

registry_url = os.environ.get("WM_REGISTRY_URL", "").rstrip("/")


# Dirección del Registry (si no está, se pide por teclado)
def obtener_url_registry():
    global registry_url
    if not registry_url:
        registry_url = input("Dirección del Registry (ej. https://localhost:8443): ").strip().rstrip("/")
    if registry_url.startswith("http://"):
        print("[REGISTRY] AVISO: la dirección es http://, el token viajaría sin cifrar. Usa https://")
    return registry_url


# Certificado para comprobar el Registry: WM_REGISTRY_CERT o los del sistema
def verificacion_https():
    certificado = os.environ.get("WM_REGISTRY_CERT")
    if certificado:
        return certificado
    return True


NO_RESPONDE = "WM_Registry no responde."


# True si la respuesta es del Registry (lleva "id" o "error" como texto)
def es_del_registry(codigo, datos):
    if codigo >= 500:
        return False
    if not isinstance(datos, dict):
        return False
    if "id" in datos:
        return True
    return isinstance(datos.get("error"), str)


# Petición al Registry. Devuelve (codigo, json) o (None, texto del error)
def peticion_registry(metodo, ruta, cuerpo=None):
    url = obtener_url_registry() + ruta
    try:
        r = requests.request(metodo, url, json=cuerpo, timeout=TIMEOUT_REGISTRY, verify=verificacion_https())
    except requests.exceptions.SSLError:
        return None, ("No se puede verificar el certificado del Registry. Si es el autofirmado, "
                      "pon WM_REGISTRY_CERT con la ruta de registry.crt")
    except requests.exceptions.RequestException:
        return None, NO_RESPONDE
    try:
        datos = r.json()
    except ValueError:
        return None, NO_RESPONDE   # no es JSON
    if not es_del_registry(r.status_code, datos):
        return None, NO_RESPONDE   # 5xx o JSON de otro
    return r.status_code, datos


# Opción 1: pide un token al Registry. Devuelve True si lo consigue
def registrarse(ws_id, ubicacion, cerrar_conexion=True, silencioso=False):
    if cerrar_conexion and (sock_central_global or (hilo_conexion and hilo_conexion.is_alive())):
        # Antes de cortar, comprobamos que el Registry responde
        codigo, datos = peticion_registry("GET", f"/registry/estaciones/{ws_id}")
        if codigo is None:
            print(f"[{ws_id} - REGISTRY] {datos}")
            return False
        print(f"[{ws_id} - CLIENTE] Cerrando la conexión con la Central para volver a empezar...")
        parar_hilo_conexion()
        time.sleep(0.5)             # que la Central vea que nos hemos ido
    codigo, datos = peticion_registry("POST", "/registry/estaciones", {"id": ws_id, "ubicacion": ubicacion})
    if silencioso:   # reintento automático: sin mensajes
        if codigo != 201:
            return False
        escribir_fichero(ruta_token(ws_id), f"{datos['token']}\n{time.time()}", secreto=True)
        escribir_fichero(ruta_publica_central(), datos["clave_publica_central"])
        return True
    if codigo is None:
        print(f"[{ws_id} - REGISTRY] {datos}")
        return False
    if codigo != 201:
        print(f"[{ws_id} - REGISTRY] El Registry ha contestado {codigo}: {datos.get('error', datos)}")
        return False
    # Token y hora en que llegó
    escribir_fichero(ruta_token(ws_id), f"{datos['token']}\n{time.time()}", secreto=True)
    escribir_fichero(ruta_publica_central(), datos["clave_publica_central"])
    print(f"[{ws_id} - REGISTRY] Registrada en el Registry como {ws_id} ({ubicacion}).")
    print(f"[{ws_id} - REGISTRY] Token guardado en {ruta_token(ws_id)} y clave pública de la Central en {ruta_publica_central()}")
    print(f"[{ws_id} - REGISTRY] Token válido 30 s: autentícate con la opción 2")
    return True


# Opción 4: darse de baja en el Registry
def darse_de_baja(ws_id):
    parar_conexion.set()   # primero dejamos de reintentar la conexión
    codigo, datos = peticion_registry("DELETE", f"/registry/estaciones/{ws_id}")
    if codigo is None or codigo not in (200, 404):
        parar_conexion.clear()   # no se ha dado de baja: todo sigue igual
        if codigo is None:
            print(f"[{ws_id} - REGISTRY] " + datos)
        else:
            print(f"[{ws_id} - REGISTRY] " + f"El Registry ha contestado {codigo}: {datos.get('error', datos)}")
        return
    if codigo == 200:
        print(f"[{ws_id} - REGISTRY] {ws_id} dada de baja. Ya no puede autenticarse en la Central.")
    else:
        print(f"[{ws_id} - REGISTRY] {ws_id} no estaba registrada.")
    for ruta in (ruta_token(ws_id), ruta_clave(ws_id), ruta_clave_buena(ws_id)):
        if os.path.exists(ruta):
            os.remove(ruta)
    detener_conexion()


# Convierte un texto en una clave Fernet válida (si ya lo es, igual)
def clave_fernet_de_texto(texto):
    try:
        Fernet(texto.encode("utf-8"))
        return texto
    except (ValueError, TypeError):
        return base64.urlsafe_b64encode(hashlib.sha256(texto.encode("utf-8")).digest()).decode("ascii")


# Opción 3: cambiar la clave a mano ("buena" vuelve a la de la Central)
def modificar_clave(ws_id):
    texto = input("Nueva clave (un texto cualquiera, o 'buena' para volver a la de la Central): ").strip()
    if not texto:
        print("No se ha cambiado nada.")
        return
    if texto.lower() == "buena":
        buena = leer_fichero(ruta_clave_buena(ws_id))
        if not buena:
            print("No hay clave buena guardada: autentícate primero (opción 2).")
            return
        escribir_fichero(ruta_clave(ws_id), buena, secreto=True)
        print(f"[{ws_id} - CLAVES] Vuelve a estar la clave buena en {ruta_clave(ws_id)}")
        return
    escribir_fichero(ruta_clave(ws_id), clave_fernet_de_texto(texto), secreto=True)
    print(f"[{ws_id} - CLAVES] Clave cambiada en {ruta_clave(ws_id)} (ya no es la de la Central)")


# Opción 5: resumen de cómo está la estación
def ver_estado(ws_id):
    def si_no(v):
        if v:
            return "sí"
        return "no"

    print(f"\n  Estación:            {ws_id}")
    if registry_url:
        texto_registry = registry_url
    else:
        texto_registry = "(sin configurar)"
    print(f"  Registry:            {texto_registry}")
    edad = edad_token(ws_id)
    texto_edad = ""
    if edad is not None:
        texto_edad = f" (recibido hace {edad:.0f} s)"
    print(f"  Token guardado:      {si_no(leer_token(ws_id))}" + texto_edad)
    print(f"  Pública de Central:  {si_no(os.path.exists(ruta_publica_central()))}")
    print(f"  Par RSA del Monitor: {si_no(os.path.exists(ruta_privada_monitor(ws_id)))}")
    print(f"  Clave simétrica:     {si_no(os.path.exists(ruta_clave(ws_id)))}")
    print(f"  Conectado a Central: {si_no(sock_central_global is not None)}\n")



# --- Hilo de conexión con la Central (lo arranca la opción 2) ---

hilo_conexion = None
modo_automatico = False              # True sin terminal (Docker)
parar_conexion = threading.Event()   # para el hilo de conexión
# El menú espera a que termine cada intento (para no mezclar mensajes)
intento_terminado = threading.Event()
ESPERA_AUTENTICACION = 15            # segundos máximos que el menú espera


# Opción 2: arranca el hilo de conexión (solo uno a la vez)
def iniciar_autenticacion(ip_central, puerto_central, ws_id, ubicacion):
    global hilo_conexion
    intento_terminado.clear()
    if hilo_conexion and hilo_conexion.is_alive():
        parar_hilo_conexion()
        if hilo_conexion.is_alive():
            print(f"[{ws_id} - CLIENTE] La conexión anterior aún se está cerrando. Prueba otra vez en unos segundos.")
            intento_terminado.set()
            return
    if not leer_token(ws_id) and not modo_automatico:
        # Se intenta igual: la Central contesta NACK con el motivo
        print(f"[{ws_id} - CLIENTE] No hay token: se intenta igualmente.")
    parar_conexion.clear()
    hilo_conexion = threading.Thread(target=mantener_conexion_central,
                                     args=(ip_central, puerto_central, ws_id, ubicacion), daemon=True)
    hilo_conexion.start()


def cerrar_socket_central():
    sock = sock_central_global
    if sock:
        try:
            sock.shutdown(socket.SHUT_RDWR)   # corta el recv del hilo de conexión
        except OSError:
            pass


def detener_conexion():
    parar_conexion.set()
    cerrar_socket_central()


# Para el hilo de conexión y espera a que termine
def parar_hilo_conexion():
    detener_conexion()
    if hilo_conexion and hilo_conexion is not threading.current_thread():
        hilo_conexion.join(TIMEOUT_REGISTRY + 6)


MENU = """
------------------- MENÚ DEL MONITOR -------------------
  1 Registrarse en el Registry
  2 Autenticarse en la Central
  3 Modificar clave
  4 Darse de baja en el Registry
  5 Ver estado
  0 Salir
--------------------------------------------------------"""


def menu(ip_central, puerto_central, ws_id, ubicacion):
    time.sleep(0.5)   # que salgan antes los mensajes de arranque de los otros hilos
    while True:
        print(MENU)
        opcion = input("Opción: ").strip()
        if opcion == "1":
            registrarse(ws_id, ubicacion)
        elif opcion == "2":
            iniciar_autenticacion(ip_central, puerto_central, ws_id, ubicacion)
            # Esperamos a que termine el intento
            intento_terminado.wait(ESPERA_AUTENTICACION)
        elif opcion == "3":
            modificar_clave(ws_id)
        elif opcion == "4":
            darse_de_baja(ws_id)
        elif opcion == "5":
            ver_estado(ws_id)
        elif opcion == "0":
            return
        elif opcion:
            print("Opción no válida.")
        time.sleep(0.3)   # que salgan antes los mensajes de los otros hilos



# --- Programa principal ---
if __name__ == "__main__":
    if len(sys.argv) < 7:
        print("Uso: python3 WM_WS_M.py <ip_e> <puerto_e> <puerto_escucha_e> <ip_central> <puerto_central> <id_ws> [ubicacion]")
        print("Ejemplo: python3 WM_WS_M.py 127.0.0.1 6001 5001 127.0.0.1 8000 WS-01 'River Park'")
        sys.exit(1)

    # ip_engine y puerto_engine no se usan: el Engine se conecta a nosotros
    ip_engine = sys.argv[1]
    puerto_engine = int(sys.argv[2])
    puerto_escucha_engine = int(sys.argv[3])
    ip_central = sys.argv[4]
    puerto_central = int(sys.argv[5])
    ws_id = sys.argv[6]
    if len(sys.argv) > 7:
        ubicacion = sys.argv[7]
    else:
        ubicacion = "River Park"

    print("=" * 55)
    print(f"   INICIANDO MONITOR ({ws_id}) [CLIENTE & SERVIDOR]")
    print("=" * 55)

    # Hilo 1: servidor para el Engine
    engine_server_thread = threading.Thread(
        target=start_engine_server,
        args=(puerto_escucha_engine, ws_id),
        daemon=True
    )
    engine_server_thread.start()

    # Hilo 2: latido hacia la Central
    threading.Thread(target=enviar_latidos, args=(ws_id,), daemon=True).start()

    # Par RSA (solo la primera vez)
    asegurar_par_monitor(ws_id)

    try:
        if sys.stdin and sys.stdin.isatty():
            # Con terminal: menú
            menu(ip_central, puerto_central, ws_id, ubicacion)
        else:
            # Sin terminal (Docker): se registra y se autentica solo
            modo_automatico = True
            if not leer_token(ws_id) and registry_url:
                registrarse(ws_id, ubicacion, cerrar_conexion=False)
            iniciar_autenticacion(ip_central, puerto_central, ws_id, ubicacion)
            while True:
                time.sleep(3600)
    except (KeyboardInterrupt, EOFError):
        pass
    print(f"\n[{ws_id}] Monitor detenido.")
    detener_conexion()
