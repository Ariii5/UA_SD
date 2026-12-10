# ============================================================
#  WM_WS_M.py - Monitor de la estación de riego
#
#  El monitor hace dos cosas a la vez, cada una en su hilo:
#   1. CLIENTE de Central: se autentica (ENQ/ACK + REG#id#token_cifrado#publica#ip,
#      y recibe CLAVE#<su clave simétrica cifrada con nuestra pública>), le manda
#      un PING cada 2 s para que sepa que seguimos vivos y le avisa de las
#      averías y de cuando se arreglan (ALERT#RESUELTA). Hay dos averías:
#      ALERT#FUGA (el engine contesta KO) y ALERT#ENGINE_CAIDO (el engine no
#      contesta o se desconecta).
#   2. SERVIDOR para su engine: el engine se conecta a nosotros y cada
#      segundo le preguntamos HEALTH?. Si contesta KO o no contesta, es avería.
#   3. MENÚ (Release 2), si se lanza en una terminal:
#        1 Registrarse en el Registry (por HTTPS): guarda el token y la
#          clave pública de la Central en datos/
#        2 Autenticarse en la Central (para volver a autenticarse: 1 y luego 2;
#          el token es de un solo uso y caduca a los 30 s)
#        3 Modificar la clave (escribe datos/clave_WS-XX.key, para la prueba del profe)
#        4 Darse de baja en el Registry
#        5 Ver el estado de la estación
#      Sin terminal (en Docker, en segundo plano) no hay menú: se autentica directamente.
#
#  Dirección del Registry (variables de entorno):
#    WM_REGISTRY_URL   p. ej. https://uasd-production-ac6b.up.railway.app  o  https://localhost:8443
#    WM_REGISTRY_CERT  certificado autofirmado (registry.crt) si el Registry no es el de Railway
#  Si WM_REGISTRY_URL no está, el menú la pide al registrarse.
#
#  Uso: python3 WM_WS_M.py <ip_e> <puerto_e> <puerto_escucha_e> <ip_central> <puerto_central> <id_ws> [ubicacion]
# ============================================================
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

# Relleno RSA para cifrar: OAEP con SHA-256 (el mismo que usa la Central)
OAEP = padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()), algorithm=hashes.SHA256(), label=None)

# Bytes de control del protocolo con Central
ENQ = b'\x05'   # lo mandamos al conectar para ver si Central nos atiende
ACK = b'\x06'   # Central nos dice que sí
NACK = b'\x15'  # Central nos dice que no

#Socket con Central. Es global porque lo usan varios hilos
#(el del pulso de salud para avisar de averías y el del latido)
sock_central_global = None

TIMEOUT_PULSO = 3           # segundos que esperamos la respuesta del engine
estacion_averiada = False   # True desde que avisamos de una avería hasta que se arregla
alerta_averia = None        # qué avería mandamos (ALERT#FUGA o ALERT#ENGINE_CAIDO), para repetirla al reconectar
LATIDO_CENTRAL = 2          # cada cuántos segundos mandamos PING a Central
lock_envio_central = threading.Lock()   # para que dos hilos no escriban a la vez en el socket

# Carpeta de datos de la estación: la misma que usa el Engine (WM_WS/datos, o
# /app/datos en Docker). Monitor y Engine comparten ahí la clave simétrica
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


# La guía dice datos/monitor_privada.pem. Le añadimos el id de la estación
# porque en local varias estaciones comparten la carpeta datos/ (en Docker
# cada una tiene su volumen) y así cada una tiene de verdad su propio par
def ruta_privada_monitor(ws_id):
    return os.path.join(DIR_DATOS, f"monitor_privada_{ws_id}.pem")


# Guarda texto en un fichero. Si es secreto (token, clave privada, clave
# simétrica) se crea con permisos 600: solo lo puede leer su dueño
def escribir_fichero(ruta, contenido, secreto=False):
    os.makedirs(DIR_DATOS, exist_ok=True)
    datos = contenido.encode("utf-8") if isinstance(contenido, str) else contenido
    if secreto:
        descriptor = os.open(ruta, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "wb") as f:
            f.write(datos)
    else:
        with open(ruta, "wb") as f:
            f.write(datos)


# El fichero del token tiene dos líneas: el token y la hora (time.time()) en que
# se recibió. Devuelve solo el token, o None si no hay
def leer_token(ws_id):
    contenido = leer_fichero(ruta_token(ws_id))
    return contenido.splitlines()[0].strip() if contenido else None


# Segundos desde que se recibió el token (solo para enseñarlo en "Ver estado":
# quien decide si ha caducado es la Central), o None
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



#Envíos a Central

# Cifra una trama con la clave de la estación, que se lee del fichero CADA VEZ
# (si el profe la cambia con la opción 3, se nota al momento).
# Lo que se manda es cifrar(clave, {"trama": "PING"}): un texto sin saltos de línea
def cifrar_trama(ws_id, trama):
    clave = leer_fichero(ruta_clave(ws_id))
    if not clave:
        return None
    try:
        return cifrar(clave, {"trama": trama})
    except Exception:
        # El fichero tiene algo que no es una clave Fernet (editado a mano): no se
        # puede cifrar. Se manda tal cual y la Central no lo aceptará (clave incorrecta)
        return trama


# Manda una trama a Central, cifrada. Todas las tramas acaban en "\n" para que
# Central sepa dónde termina cada una aunque le lleguen dos juntas
def avisar_central(ws_id, trama): #trama=mensaje (ALERT#FUGA)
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


#Hilo que manda un PING a Central cada 2 s. Si Central deja de recibirlos
#durante 6 s, da la estación por DESCONECTADA (monitor colgado, red caída...)
def enviar_latidos(ws_id):
    while True:
        time.sleep(LATIDO_CENTRAL)
        sock = sock_central_global #si se pone a none por otro proceso cuando entra en el try, salta un error q no captura osError,
                                    #por eso se mete en otra variable
        linea = cifrar_trama(ws_id, "PING")   # el PING también va cifrado
        if sock and linea:
            try:
                with lock_envio_central:
                    sock.sendall((linea + "\n").encode("utf-8"))
            except OSError:
                #Si falla no hacemos nada aquí: la caída ya la detecta
                #mantener_conexion_central y se encarga de reconectar
                pass


#Avisa de la avería a Central solo la primera vez (para no mandar la
#alerta cada segundo mientras dure).
#  motivo -> la frase que se enseña en la pantalla del monitor
#  alerta -> la trama que se manda a Central: "ALERT#FUGA" si el engine
#            contesta KO, "ALERT#ENGINE_CAIDO" si no contesta o se desconecta
def reportar_averia(ws_id, motivo, alerta):
    global estacion_averiada, alerta_averia
    if estacion_averiada:
        return
    estacion_averiada = True
    alerta_averia = alerta
    print(f"\n[{ws_id} - ALERTA] {motivo}")
    avisar_central(ws_id, alerta)


#Si veníamos de una avería y el engine vuelve a decir OK, avisamos a Central
def reportar_resuelta(ws_id):
    global estacion_averiada
    if not estacion_averiada:
        return
    estacion_averiada = False
    print(f"\n[{ws_id} - SALUD] El Engine vuelve a responder OK. Avería resuelta.")
    avisar_central(ws_id, "ALERT#RESUELTA")



#Servidor para el engine
# Pulso de salud: cada segundo le preguntamos HEALTH? al engine.
#   OK       -> todo bien (y si estaba averiado, avisamos de que se ha arreglado)
#   KO       -> avería, pero seguimos preguntando para saber cuándo se arregla
#   no responde en 3 s o se cierra la conexión -> avería y dejamos de preguntar
#   (cuando el engine vuelva a conectarse empezará un pulso nuevo)
def health_pulse_worker(engine_socket, ws_id):
    print(f"[{ws_id} - SALUD] Iniciando monitoreo periódico cada 1s con el Engine...")
    engine_socket.settimeout(TIMEOUT_PULSO)   #así el recv no se queda esperando para siempre, 3

    while True:
        time.sleep(1)
        try:
            engine_socket.sendall(b"HEALTH?")
            respuesta = engine_socket.recv(1024)
        except socket.timeout: #ya no pregunta
            reportar_averia(ws_id, f"El Engine no responde en {TIMEOUT_PULSO}s.", "ALERT#ENGINE_CAIDO")
            break
        except OSError as e:
            reportar_averia(ws_id, f"Conexión con el Engine perdida ({e}).", "ALERT#ENGINE_CAIDO") #ya no pregunta
            break

        if respuesta == b"OK": #sigue preguntando, pero no enviando ok
            reportar_resuelta(ws_id)
            continue
        if respuesta == b"KO": #sigue preguntando, pero no enviando ko
            reportar_averia(ws_id, "¡El Engine ha respondido KO (avería/fuga)!", "ALERT#FUGA")
            continue
        if not respuesta:
            reportar_averia(ws_id, "El Engine ha cerrado la conexión.", "ALERT#ENGINE_CAIDO")
            break
        print(f"[{ws_id} - SALUD] Respuesta desconocida del Engine: {respuesta}") #si pasa cualquier otra cosa, alguien se conecta al mismo puerto

    engine_socket.close() #cuelga la llamada rota


#Se ejecuta cuando el engine se conecta: le decimos qué estación es
#(ID#WS-01) y arrancamos su pulso de salud en otro hilo
def handle_engine_connection(engine_socket, engine_address, ws_id): #este hilo termina una vez se conecta a health pulse worder que es el que se queda vvigilando
    print(f"[{ws_id} - SERVIDOR] Engine conectado desde {engine_address}")
    engine_socket.sendall(f"ID#{ws_id}".encode("utf-8"))
    t_health = threading.Thread(target=health_pulse_worker, args=(engine_socket, ws_id), daemon=True)
    t_health.start()


#Abre el puerto local y espera a que se conecte el engine. Si el engine se
#cae y vuelve, se acepta otra vez y empieza un pulso de salud nuevo
def start_engine_server(listen_port, ws_id):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM) #por red y tcp
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)   #poder reiniciar sin esperar a que se libere el puerto
    server.bind(("0.0.0.0", listen_port)) #le asigna el puerto, el 0.0 acepta llamadas desde cualquier camino
    server.listen(1) #se queda esperando como mucho 1 llamada mientras no se descuelga de la anterior
    print(f"[{ws_id} - SERVIDOR] Esperando conexión local del Engine en el puerto {listen_port}...")

    while True: #bucle porque el engine puede caerse y volver a un hilo nuevo
        engine_sock, addr = server.accept()
        # daemon=True: el hilo se cierra solo cuando cerramos el monitor con Ctrl+C
        t = threading.Thread(target=handle_engine_connection, args=(engine_sock, addr, ws_id), daemon=True)
        t.start()



#Cliente de Central

# IP de este equipo (la de la tarjeta por la que saldría a internet). La
# mandamos al autenticarnos porque en Railway la Central nos ve con la IP de
# su proxy. Dentro de Docker sería la del contenedor: se puede fijar con WS_IP
def mi_ip():
    if os.environ.get("WS_IP"):
        return os.environ["WS_IP"]
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))   # en UDP no se envía nada: solo elige la tarjeta
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return "127.0.0.1"


# Lee del socket hasta el primer "\n" (la trama CLAVE# puede llegar en varios
# trozos). Devuelve (línea, lo que haya llegado detrás)
def leer_linea(sock, buffer=b""):
    while b"\n" not in buffer:
        trozo = sock.recv(4096)
        if not trozo:
            raise ConnectionError("Central cerró la conexión")
        buffer += trozo
    linea, resto = buffer.split(b"\n", 1)
    return linea.decode("utf-8", "replace").strip(), resto


# Monta la trama de autenticación REG#id#token_cifrado#publica_monitor#ip.
# Sin token (o sin la pública de la Central) el token va vacío: la Central
# contesta NACK con el motivo y lo audita
def trama_autenticacion(ws_id):
    token = leer_token(ws_id)
    pem_central = leer_fichero(ruta_publica_central())
    token_cifrado = ""
    if token and pem_central:
        publica_central = serialization.load_pem_public_key(pem_central.encode("utf-8"))
        # El token va cifrado con la clave pública de la Central: si alguien escucha
        # la conexión no lo puede leer (solo la privada de la Central lo descifra)
        token_cifrado = base64.b64encode(publica_central.encrypt(token.encode("utf-8"), OAEP)).decode("ascii")
    # Nuestra pública, para que la Central nos mande la clave cifrada. El PEM
    # tiene saltos de línea, así que va en base64 (si no, partiría la trama)
    publica = base64.b64encode(publica_monitor_pem(ws_id).encode("utf-8")).decode("ascii")
    return f"REG#{ws_id}#{token_cifrado}#{publica}#{mi_ip()}\n"


# Recibe CLAVE#<clave cifrada en base64>, la descifra con nuestra privada y la
# guarda en datos/clave_WS-XX.key (la leerá también el Engine)
def guardar_clave_recibida(ws_id, linea):
    if not linea.startswith("CLAVE#"):
        raise ValueError(f"se esperaba CLAVE#..., ha llegado {linea[:30]!r}")
    cifrada = base64.b64decode(linea[len("CLAVE#"):])
    clave = cargar_privada_monitor(ws_id).decrypt(cifrada, OAEP)
    escribir_fichero(ruta_clave(ws_id), clave, secreto=True)
    # Copia de la clave buena, para poder volver a ponerla con la opción 3 ("buena")
    escribir_fichero(ruta_clave_buena(ws_id), clave, secreto=True)


# Motivos de rechazo con los que no tiene sentido reintentar con el mismo token:
# hay que registrarse otra vez para conseguir uno nuevo
MOTIVOS_SIN_REMEDIO = ("TOKEN_INVALIDO", "TOKEN_INCORRECTO", "TOKEN_ILEGIBLE", "DADA_DE_BAJA", "NO_EXISTE")


#Conecta con Central, hace el saludo ENQ/ACK y se autentica con su token.
# Devuelve (socket, resto) si todo va bien; None si falla y hay que reintentar;
# "SIN_REGISTRO" si no tenemos token o ha caducado; "RECHAZADO" si NACK sin remedio
def connect_to_central(central_ip, central_port, ws_id, ubicacion, silencioso=False):
    global sock_central_global
    log = (lambda *a, **k: None) if silencioso else print   # en los reintentos automáticos no llenamos la pantalla
    trama = trama_autenticacion(ws_id)
    if trama is None:
        log(f"[{ws_id} - CLIENTE] Primero regístrate (1).")
        return "SIN_REGISTRO"
    log(f"[{ws_id} - CLIENTE] Conectando con Central en {central_ip}:{central_port}...")
    try:
        client_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM) #por red y tcp
        client_sock.settimeout(5)   #si Central no contesta en 5 s, lo damos por fallido
        client_sock.connect((central_ip, central_port)) #tiene el timeout de arriba (5)
        log(f"[{ws_id} - CLIENTE] Conexión física establecida. Enviando <ENQ>...")

        #1. Saludo
        client_sock.sendall(ENQ)
        response = client_sock.recv(1)
        if response != ACK:
            log(f"[{ws_id} - CLIENTE] Central rechazó el apretón de manos inicial ({response}).")
            client_sock.close()
            return None

        #2. Autenticación con el token cifrado y nuestra clave pública
        log(f"[{ws_id} - CLIENTE] ¡<ACK> recibido de WM_Central! Enviando autenticación (token cifrado)...")
        client_sock.sendall(trama.encode("utf-8"))

        reg_response = client_sock.recv(1)
        if reg_response != ACK:
            # Detrás del NACK la Central manda el motivo (TOKEN_CADUCADO\n...).
            # Si no llega nada en 2 s, seguimos sin motivo
            motivo = None
            try:
                client_sock.settimeout(2)
                motivo, _ = leer_linea(client_sock)
            except Exception:
                pass
            client_sock.close()
            if motivo == "TOKEN_CADUCADO":
                borrar_token(ws_id)   # ya no sirve: hay que pedir otro
                log(f"[{ws_id} - CLIENTE] Token caducado. Vuelve a registrarte (1).")
                return "SIN_REGISTRO"
            if motivo in MOTIVOS_SIN_REMEDIO:
                borrar_token(ws_id)
                print(f"[{ws_id} - CLIENTE] La Central ha rechazado la autenticación ({motivo}). "
                      "Vuelve a registrarte (1).")
                return "RECHAZADO"   # sin remedio: no se reintenta solo
            log(f"[{ws_id} - CLIENTE] La Central ha rechazado la autenticación"
                  + (f" ({motivo})." if motivo else "."))
            return None   # p. ej. DUPLICADO: el monitor viejo aún no se ha ido; se reintenta

        #3. Detrás del ACK llega CLAVE#...: nuestra clave simétrica
        linea, resto = leer_linea(client_sock)
        guardar_clave_recibida(ws_id, linea)
        borrar_token(ws_id)   # el token es de un solo uso: ya no sirve para nada
        log(f"[{ws_id} - CLIENTE] ¡Autenticación OK! Clave simétrica recibida y guardada en {ruta_clave(ws_id)}")
        client_sock.settimeout(None)   #ya autenticados: a partir de aquí esperamos sin límite
        sock_central_global = client_sock
        return client_sock, resto

    except ConnectionRefusedError: #la central no está encendida
        log(f"[{ws_id} - CLIENTE] Error: No se pudo conectar a Central. Comprueba que WM_Central.py esté ejecutándose.")
        return None
    except Exception as e: #cualquier otro error
        log(f"[{ws_id} - CLIENTE] Error en la comunicación con Central: {e}")
        return None


#Muestra por pantalla las órdenes que nos manda Central. Llegan cifradas con
#nuestra clave: si no se pueden descifrar (la clave del fichero no es la buena)
#se avisa y no se hace nada con ellas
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
        clave_revocada = True   # si luego se corta la conexión, no se reintenta solo
        print(f"\n[{ws_id} - CENTRAL]  La Central ha REVOCADO nuestra clave: la estación queda FUERA DE SERVICIO."
              f"\n[{ws_id} - CENTRAL]  Para obtener una clave nueva hay que volver a autenticarse: 1 y luego 2.")
    elif mensaje == "ORDEN#ACTIVAR":
        print(f"\n[{ws_id} - CENTRAL]  ORDEN#ACTIVAR recibida: la estación vuelve a estar ACTIVADA (disponible).")
    else:
        print(f"\n[{ws_id} - CENTRAL] Mensaje desconocido de Central: {mensaje}")

REINTENTO_CENTRAL = 3   #segundos entre intentos de reconexión con Central
REINTENTO_CAIDA = 5     #segundos entre reintentos automáticos si se cae la Central
EDAD_MAX_TOKEN = 25     #segundos: si el token es más viejo, pedimos otro (caduca a los 30)
clave_revocada = False  #la Central nos ha revocado la clave: no se reintenta solo
reconectando = False    #True mientras reintentamos solos tras caerse la Central


#Bucle principal del cliente: conecta con Central y se queda escuchando.
#Si Central se cae, lo detectamos aquí y volvemos a intentarlo cada 3 s
def mantener_conexion_central(central_ip, central_port, ws_id, ubicacion):
    global sock_central_global, reconectando, clave_revocada
    reconectando = False
    while not parar_conexion.is_set():   # se para al darse de baja, con 0 o al pulsar 1/2
        if reconectando:
            # El token es de un solo uso: si no hay o está a punto de caducar, pedimos otro
            edad = edad_token(ws_id)
            if not leer_token(ws_id) or edad is None or edad > EDAD_MAX_TOKEN:
                if not (registry_url and registrarse(ws_id, ubicacion, cerrar_conexion=False, silencioso=True)):
                    parar_conexion.wait(REINTENTO_CAIDA)   # Registry caído o 409: otra vez en 5 s
                    continue
        resultado = connect_to_central(central_ip, central_port, ws_id, ubicacion, silencioso=reconectando)
        intento_terminado.set()          # el menú ya puede volver a pintarse
        if reconectando and not isinstance(resultado, tuple):
            if resultado == "RECHAZADO":   # NACK sin remedio: dejamos de intentarlo
                break
            parar_conexion.wait(REINTENTO_CAIDA)   # Central sigue caída o token caducado
            continue
        if resultado in ("SIN_REGISTRO", "RECHAZADO"):
            # Sin terminal (Docker) nadie puede pulsar 1: nos registramos solos y seguimos
            if modo_automatico and registry_url and registrarse(ws_id, ubicacion, cerrar_conexion=False):
                continue
            break
        if resultado is None:
            print(f"[{ws_id} - CLIENTE] Reintentando conexión con Central en {REINTENTO_CENTRAL}s...")
            parar_conexion.wait(REINTENTO_CENTRAL)   # como sleep, pero se corta si nos damos de baja
            continue
        sock, resto = resultado
        if reconectando:
            print(f"\n[{ws_id} - CLIENTE] WM_Central vuelve a estar disponible.")
            reconectando = False
        clave_revocada = False

        print(f"[{ws_id}] Canal con Central abierto y listo. Pulsa Ctrl+C para finalizar.\n")
        if estacion_averiada:
            #Al registrarnos Central nos pone en DISPONIBLE, pero si la avería
            #sigue hay que volver a avisarle para que nos ponga en rojo
            avisar_central(ws_id, alerta_averia) #no se envia reportar_averia porque ya está en true estacion_Averiada

        #Escuchamos lo que nos manda Central. Mientras esté viva, recv espera;
        #si se cae, recv devuelve b"" o da error y salimos del bucle
        buffer = resto.decode("utf-8", "replace")   # por si llegó algo pegado a la clave
        try:
            while True:
                datos = sock.recv(1024)
                if not datos:
                    break
                buffer += datos.decode("utf-8", "replace") #sustituye el buffer que habia con lo que habia + lo nuevo
                #Cada orden de Central acaba en "\n": procesamos las que estén completas
                while "\n" in buffer:
                    linea, buffer = buffer.split("\n", 1) #corta 1 vez en el \m
                    procesar_mensaje_central(ws_id, linea.strip())
        except OSError:
            pass

        print(f"\n[{ws_id} - CLIENTE] X Conexión con WM_Central perdida.")
        sock_central_global = None   #mientras no haya conexión, avisar_central no intenta enviar
        sock.close()
        # Caída de la Central (sin revocación, baja ni corte a mano): reintentamos solos
        if not clave_revocada and not parar_conexion.is_set():
            print(f"[{ws_id} - CLIENTE] Imposible conectar con WM_Central. Reintentando...")
            reconectando = True
    reconectando = False
    print(f"[{ws_id} - CLIENTE] Ya no se intenta conectar con la Central.")



#Par RSA del Monitor

# La primera vez genera el par RSA 2048 de esta estación y guarda la privada
# en datos/. La pública no hace falta guardarla: se saca de la privada.
# La pública se la mandaremos a la Central al autenticarnos, para que nos
# envíe la clave simétrica cifrada y solo nosotros la podamos leer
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



#Registry (API REST por HTTPS)

registry_url = os.environ.get("WM_REGISTRY_URL", "").rstrip("/")


# Dirección del Registry: la de WM_REGISTRY_URL o, si no hay, se pide por teclado
def obtener_url_registry():
    global registry_url
    if not registry_url:
        registry_url = input("Dirección del Registry (ej. https://localhost:8443): ").strip().rstrip("/")
    if registry_url.startswith("http://"):
        print("[REGISTRY] AVISO: la dirección es http://, el token viajaría sin cifrar. Usa https://")
    return registry_url


# Qué certificado se usa para comprobar el del Registry: el autofirmado de
# WM_REGISTRY_CERT, o los normales del sistema (el de Railway es de verdad).
# Nunca verify=False: entonces cualquiera podría hacerse pasar por el Registry
def verificacion_https():
    return os.environ.get("WM_REGISTRY_CERT") or True


NO_RESPONDE = "WM_Registry no responde."


# True si la respuesta tiene el formato del propio Registry ("id" o "error" como
# texto). Así un 404 de Railway ("Application not found") no cuenta como respuesta
def es_del_registry(codigo, datos):
    if codigo >= 500 or not isinstance(datos, dict):
        return False
    return "id" in datos or isinstance(datos.get("error"), str)


# Hace la petición al Registry y devuelve (codigo, json) o (None, texto del error)
def peticion_registry(metodo, ruta, cuerpo=None):
    url = obtener_url_registry() + ruta
    try:
        r = requests.request(metodo, url, json=cuerpo, timeout=TIMEOUT_REGISTRY, verify=verificacion_https())
    except requests.exceptions.SSLError:
        return None, ("No se puede verificar el certificado del Registry. Si es el autofirmado, "
                      "pon WM_REGISTRY_CERT con la ruta de registry.crt")
    except requests.exceptions.RequestException:
        return None, NO_RESPONDE   # caído o timeout
    try:
        datos = r.json()
    except ValueError:
        return None, NO_RESPONDE   # no es JSON: no es el Registry
    if not es_del_registry(r.status_code, datos):
        return None, NO_RESPONDE   # 5xx o JSON de otro (p. ej. Railway)
    return r.status_code, datos


# Opción 1: registrarse. Guarda el token (secreto) y la clave pública de la Central
# Opción 1. También sirve para "volver a autenticarse": 1 y luego 2. Si estamos
# conectados, primero se cierra el socket viejo (si no, el Registry contestaría
# 409 porque la estación sigue conectada). Devuelve True si ha conseguido token
def registrarse(ws_id, ubicacion, cerrar_conexion=True, silencioso=False):
    if cerrar_conexion and (sock_central_global or (hilo_conexion and hilo_conexion.is_alive())):
        # Antes de cortar con la Central comprobamos que el Registry responde:
        # si no, no perdemos la conexión que ya tenemos
        codigo, datos = peticion_registry("GET", f"/registry/estaciones/{ws_id}")
        if codigo is None:
            print(f"[{ws_id} - REGISTRY] {datos}")
            return False
        print(f"[{ws_id} - CLIENTE] Cerrando la conexión con la Central para volver a empezar...")
        parar_hilo_conexion()       # también corta el reintento automático
        time.sleep(0.5)             # y a que la Central vea que nos hemos ido (si no: 409 "Estación conectada")
    codigo, datos = peticion_registry("POST", "/registry/estaciones", {"id": ws_id, "ubicacion": ubicacion})
    if silencioso:   # reintento automático: solo guardamos el token, sin mensajes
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
    # Fichero del token: el token y, en la segunda línea, la hora en que llegó
    escribir_fichero(ruta_token(ws_id), f"{datos['token']}\n{time.time()}", secreto=True)
    escribir_fichero(ruta_publica_central(), datos["clave_publica_central"])
    print(f"[{ws_id} - REGISTRY] Registrada en el Registry como {ws_id} ({ubicacion}).")
    print(f"[{ws_id} - REGISTRY] Token guardado en {ruta_token(ws_id)} y clave pública de la Central en {ruta_publica_central()}")
    print(f"[{ws_id} - REGISTRY] Token válido 30 s: autentícate con la opción 2")
    return True


# Opción 4: darse de baja. Borra el token (ya no vale) y deja de conectarse a la Central
def darse_de_baja(ws_id):
    # Antes de pedir la baja dejamos de reintentar la conexión: al darnos de baja
    # la Central nos echa, y no queremos que el bucle vuelva a llamar a su puerta
    parar_conexion.set()
    codigo, datos = peticion_registry("DELETE", f"/registry/estaciones/{ws_id}")
    if codigo is None or codigo not in (200, 404):
        parar_conexion.clear()   # no se ha dado de baja: todo sigue como estaba
        print(f"[{ws_id} - REGISTRY] " + (datos if codigo is None
              else f"El Registry ha contestado {codigo}: {datos.get('error', datos)}"))
        return
    if codigo == 200:
        print(f"[{ws_id} - REGISTRY] {ws_id} dada de baja. Ya no puede autenticarse en la Central.")
    else:
        print(f"[{ws_id} - REGISTRY] {ws_id} no estaba registrada.")
    for ruta in (ruta_token(ws_id), ruta_clave(ws_id), ruta_clave_buena(ws_id)):
        if os.path.exists(ruta):
            os.remove(ruta)
    detener_conexion()


# Convierte un texto cualquiera en una clave Fernet válida (32 bytes en base64).
# Si ya es una clave Fernet, se queda igual. Así, con "prueba123", el Monitor y el
# Engine siguen pudiendo cifrar, pero con una clave que no es la de la Central:
# la Central no lo puede descifrar, que es justo lo que se quiere probar
def clave_fernet_de_texto(texto):
    try:
        Fernet(texto.encode("utf-8"))
        return texto
    except (ValueError, TypeError):
        return base64.urlsafe_b64encode(hashlib.sha256(texto.encode("utf-8")).digest()).decode("ascii")


# Opción 3: modificar la clave a mano (prueba del profe). Con una clave mala la
# Central no puede descifrar nada de esta estación y la pone FUERA DE SERVICIO.
# Con "buena" se vuelve a poner la que dio la Central y la estación vuelve sola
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
        return "sí" if v else "no"
    print(f"\n  Estación:            {ws_id}")
    print(f"  Registry:            {registry_url or '(sin configurar)'}")
    edad = edad_token(ws_id)
    print(f"  Token guardado:      {si_no(leer_token(ws_id))}" + (f" (recibido hace {edad:.0f} s)" if edad is not None else ""))
    print(f"  Pública de Central:  {si_no(os.path.exists(ruta_publica_central()))}")
    print(f"  Par RSA del Monitor: {si_no(os.path.exists(ruta_privada_monitor(ws_id)))}")
    print(f"  Clave simétrica:     {si_no(os.path.exists(ruta_clave(ws_id)))}")
    print(f"  Conectado a Central: {si_no(sock_central_global is not None)}\n")



#Conexión con la Central en su propio hilo (la arranca la opción 2)

hilo_conexion = None
modo_automatico = False              # True sin terminal (Docker): se registra y autentica solo
parar_conexion = threading.Event()   # se activa al darse de baja: deja de reintentar
# Se activa cuando termina un intento de autenticación (bien o mal). El menú
# lo espera antes de volver a pintarse, para que los mensajes no se mezclen
intento_terminado = threading.Event()
ESPERA_AUTENTICACION = 15            # segundos máximos que el menú espera


# Opción 2: autenticarse. Si ya hay conexión, la cierra y el bucle vuelve a
# conectar y a autenticarse (así se obtiene una clave nueva)
def iniciar_autenticacion(ip_central, puerto_central, ws_id, ubicacion):
    global hilo_conexion
    intento_terminado.clear()
    if hilo_conexion and hilo_conexion.is_alive():
        parar_hilo_conexion()   # solo un hilo de conexión a la vez (corta también el reintento)
        if hilo_conexion.is_alive():
            print(f"[{ws_id} - CLIENTE] La conexión anterior aún se está cerrando. Prueba otra vez en unos segundos.")
            intento_terminado.set()
            return
    if not leer_token(ws_id) and not modo_automatico:
        # Se intenta igual: la Central contesta NACK con el motivo y lo audita
        print(f"[{ws_id} - CLIENTE] No hay token: se intenta igualmente.")
    parar_conexion.clear()
    hilo_conexion = threading.Thread(target=mantener_conexion_central,
                                     args=(ip_central, puerto_central, ws_id, ubicacion), daemon=True)
    hilo_conexion.start()


def cerrar_socket_central():
    sock = sock_central_global
    if sock:
        try:
            sock.shutdown(socket.SHUT_RDWR)   # el recv del bucle termina y vuelve a conectar
        except OSError:
            pass


def detener_conexion():
    parar_conexion.set()
    cerrar_socket_central()


# Para el hilo de conexión (y su reintento) y espera a que termine
def parar_hilo_conexion():
    detener_conexion()
    if hilo_conexion and hilo_conexion is not threading.current_thread():
        hilo_conexion.join(TIMEOUT_REGISTRY + 6)   # puede estar esperando al Registry o a la Central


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
            # Esperamos a que termine el intento (con Railway tarda un poco, va por internet)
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
        time.sleep(0.3)   # para que los mensajes de los otros hilos salgan antes del menú



#Programa principal
if __name__ == "__main__":
    if len(sys.argv) < 7:
        print("Uso: python3 WM_WS_M.py <ip_e> <puerto_e> <puerto_escucha_e> <ip_central> <puerto_central> <id_ws> [ubicacion]")
        print("Ejemplo: python3 WM_WS_M.py 127.0.0.1 6001 5001 127.0.0.1 8000 WS-01 'River Park'")
        sys.exit(1)

    #ip_engine y puerto_engine los pide el enunciado, pero no se usan:
    #es el engine quien se conecta a nosotros en puerto_escucha_engine
    ip_engine = sys.argv[1]
    puerto_engine = int(sys.argv[2])
    puerto_escucha_engine = int(sys.argv[3])
    ip_central = sys.argv[4]
    puerto_central = int(sys.argv[5])
    ws_id = sys.argv[6]
    ubicacion = sys.argv[7] if len(sys.argv) > 7 else "River Park"

    print("=" * 55)
    print(f"   INICIANDO MONITOR ({ws_id}) [CLIENTE & SERVIDOR]")
    print("=" * 55)

    #Hilo 1: servidor para el engine
    engine_server_thread = threading.Thread(
        target=start_engine_server,
        args=(puerto_escucha_engine, ws_id),
        daemon=True
    )
    engine_server_thread.start()

    #Hilo 2: latido hacia Central
    threading.Thread(target=enviar_latidos, args=(ws_id,), daemon=True).start()

    #Par RSA de esta estación (solo se crea la primera vez)
    asegurar_par_monitor(ws_id)

    try:
        if sys.stdin and sys.stdin.isatty():
            #Con terminal: menú. La conexión con Central va en su hilo (opción 2)
            menu(ip_central, puerto_central, ws_id, ubicacion)
        else:
            #Sin terminal (Docker, segundo plano): si no tenemos token y está
            #WM_REGISTRY_URL, nos registramos; luego nos autenticamos y el hilo
            #principal se queda esperando (se reconecta solo si Central se cae)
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
