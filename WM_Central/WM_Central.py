# ============================================================
#  WM_Central.py - Central del sistema de riego
#
#  Qué hace:
#   - Servidor de sockets para los monitores de las estaciones: los registra
#     (comprobándolos en SQLite), recibe sus PING y sus avisos de avería y
#     les manda las órdenes de bloquear y activar
#   - Kafka: recibe las peticiones de riego de los operarios, comprueba que
#     la estación está disponible, le manda ABRIR al engine, sigue la
#     telemetría y al final le manda el resumen al operario
#   - Panel en la terminal (en local) y panel web (para Railway)
#   - Comandos de administración: regar, parar, bloquear, activar y dar de alta
#
#  Uso: python3 WM_Central.py <puerto_sockets> <ip_kafka:puerto> [puerto_web]
# ============================================================
import sys
import json
import io
import time
import uuid
import socket
import threading
import re
import os
import hmac
import base64
import collections
import http.server
import urllib.parse
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
from prompt_toolkit.application import Application
from prompt_toolkit.formatted_text import ANSI
from prompt_toolkit.key_binding import KeyBindings
from prompt_toolkit.layout import HSplit, Layout, Window
from prompt_toolkit.layout.controls import FormattedTextControl
from prompt_toolkit.layout.dimension import Dimension
from prompt_toolkit.patch_stdout import patch_stdout
from prompt_toolkit.widgets import TextArea
from db_manager import *
import db_manager
from auditoria import auditar, obtener_eventos, ultimo_seq_auditoria
import tokens
import claves_central
import ipaddress
from cryptography.fernet import Fernet
from cifrado import cifrar, descifrar
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
import logging
logging.getLogger("kafka").addHandler(logging.NullHandler())   # para que kafka-python no llene la pantalla de avisos


# ------------------------------------------------------------
#  Errores en la auditoría
#  Los except de la Central, además de imprimir, registran un evento ERROR
#  para que el panel (y el Front) puedan enseñarlo.
#  Si el mismo error se repite (por ejemplo, Kafka caído: el bucle lo
#  reintenta cada 2 s) solo se registra una vez por minuto, para no llenar
#  el log con cientos de líneas iguales.
# ------------------------------------------------------------
REPETIR_ERROR_CADA = 60          # segundos
lock_errores = threading.Lock()
ultimos_errores = {}             # {(donde, texto del error): hora en que se registró}


def auditar_error(donde, error, quien="CENTRAL", ip="-", datos=None):
    clave = (donde, str(error))
    ahora = time.time()
    with lock_errores:
        if ahora - ultimos_errores.get(clave, 0) < REPETIR_ERROR_CADA:
            return   # ya lo registramos hace menos de un minuto
        ultimos_errores[clave] = ahora
    detalle = {"funcion": donde, "tipo_error": type(error).__name__, "error": str(error)}
    if datos:
        detalle.update(datos)
    auditar("ERROR", f"Error en {donde}: {error}", nivel="ERROR", quien=quien, ip=ip, datos=detalle)


#db_manager llama aquí cuando WM_BD se cae o vuelve (una vez cada cosa)
def aviso_bd(disponible):
    if disponible:
        auditar("BD_VUELVE", "La base de datos vuelve a estar disponible")
    else:
        auditar("ERROR", "Base de datos no disponible. Se sigue con lo último leído",
                nivel="ERROR", datos={"funcion": "db_manager"})


db_manager.al_cambiar_bd = aviso_bd

# Bytes de control del protocolo con los monitores
ENQ = b'\x05'   # el monitor lo manda al conectarse
ACK = b'\x06'   # respuesta: OK
NACK = b'\x15'  # respuesta: rechazado

# Códigos ANSI para dar color al panel de la terminal
RESET = "\033[0m"
BOLD = "\033[1m"

COLOR_VERDE = "\033[32m"
COLOR_VERDE_PARPADEO = "\033[5;32m"  # verde parpadeante para REGANDO
COLOR_ROJO = "\033[31m"              # rojo para AVERIADA
COLOR_NARANJA = "\033[33m"           # naranja para FUERA DE SERVICIO
COLOR_GRIS = "\033[90m"              # gris para DESCONECTADA


# Devuelve el texto del estado con su color, para el panel de la terminal
def colorear_estado(estado: str) -> str:
    est = (estado or "").upper()
    if est == "DISPONIBLE":
        return f"{COLOR_VERDE}{BOLD}DISPONIBLE{RESET}"
    elif est == "REGANDO":
        return f"{COLOR_VERDE_PARPADEO}{BOLD}REGANDO{RESET}"
    elif est in ("AVERIADA", "FUGA"):
        return f"{COLOR_ROJO}{BOLD}AVERIADA / FUGA{RESET}"
    elif est in ("FUERA DE SERVICIO", "BLOQUEADA"):
        return f"{COLOR_NARANJA}{BOLD}FUERA DE SERVICIO{RESET}"
    elif est == "DESCONECTADA":
        return f"{COLOR_GRIS}{BOLD}DESCONECTADA{RESET}"
    return f"{RESET}{estado}"


# ============================================================
#  SOCKETS CON LOS MONITORES
# ============================================================

# Monitores conectados ahora mismo: {"WS-01": socket, ...}
# Lo usan varios hilos, por eso va con lock
lock_monitores = threading.Lock()
monitores_conectados = {}
ip_estaciones = {}   # IP que declaró cada estación en su REG (para auditar lo que llega por Kafka)


# IP de la estación para la auditoría: la que declaró al autenticarse
def ip_ws(ws_id):
    return ip_estaciones.get(ws_id, "-")


# IP de quien pide un riego: la del FO; en los manuales, la de la estación
def ip_sol(sol):
    if sol.get("ip"):
        return sol["ip"]
    if str(sol.get("op_id", "")).startswith("MANUAL-"):
        return ip_ws(sol.get("ws_id"))
    return "-"

# Estaciones que estaban bloqueadas (naranja) cuando les entró una avería.
# Al arreglarse tienen que volver a naranja, no a verde
bloqueadas_con_averia = set()


# Manda una orden (ORDEN#BLOQUEAR, ORDEN#ACTIVAR) al monitor de una estación.
# Va cifrada con la clave de la estación: cifrar(clave, {"trama": orden}) + "\n".
# El texto que da Fernet no tiene saltos de línea, así que el "\n" sigue
# separando una trama de otra
def notificar_monitor(ws_id: str, orden: str):
    with lock_monitores:
        sock = monitores_conectados.get(ws_id)
    if sock:
        clave = obtener_clave_ws(ws_id)
        if not clave:
            print(f"[CENTRAL] {ws_id} no tiene clave: no se le puede mandar {orden}.")
            return
        try:
            sock.sendall(cifrar(clave, {"trama": orden}).encode("utf-8") + b"\n")
        except Exception as e:
            # La orden no ha llegado al monitor (seguramente se acaba de caer)
            auditar_error("notificar_monitor", e, quien=ws_id, datos={"orden": orden})

# Estaciones dadas de baja en el Registry cuyo monitor estamos echando.
# handle_monitor_client lo mira al salir para registrar el motivo correcto
expulsados = set()


# Echa al monitor de una estación (se llama al darla de baja en el Registry).
# Cierra su socket: el recv de handle_monitor_client termina, y su finally
# la marca DESCONECTADA como siempre. Si el monitor intenta volver a entrar,
# la autenticación falla porque ya no está registrada
def expulsar_monitor(ws_id):
    with lock_monitores:
        sock = monitores_conectados.get(ws_id)
        if sock:
            expulsados.add(ws_id)
    if sock:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass   # ya estaba cerrado

TIMEOUT_MONITOR = 6     # si en 6 s no llega nada del monitor (ni un PING), la estación pasa a DESCONECTADA
TIMEOUT_HANDSHAKE = 10  # tiempo máximo para hacer el saludo y el registro

# Qué hacer con cada trama que nos manda un monitor ya registrado.
# ip es la del monitor, para la auditoría
def procesar_trama_monitor(ws_id, texto, ip="-"):
    if texto == "PING":
        return   # solo sirve para saber que el monitor sigue vivo

    # Las dos averías ponen la estación en AVERIADA (rojo); solo cambia qué se
    # registra en la auditoría:
    #   ALERT#FUGA         -> el engine contesta KO
    #   ALERT#ENGINE_CAIDO -> el engine no contesta o se ha desconectado del monitor
    if texto in ("ALERT#FUGA", "ALERT#ENGINE_CAIDO"):
        estado_antes = get_estado_estacion(ws_id)
        if estado_antes == "FUERA DE SERVICIO":
            bloqueadas_con_averia.add(ws_id)   # nos acordamos de que estaba bloqueada
        actualizar_estado_estacion(ws_id, "AVERIADA")
        datos = {"estado_anterior": estado_antes, "estado_nuevo": "AVERIADA"}
        if texto == "ALERT#FUGA":
            print(f"\n[ALERTA CRÍTICA] ¡Avería/Fuga detectada en {ws_id}! -> Estado en BD: AVERIADA\n")
            auditar("FUGA", f"Fuga detectada en {ws_id}", nivel="ERROR", quien=ws_id, ip=ip, datos=datos)
        else:
            print(f"\n[ALERTA CRÍTICA] ¡El Engine de {ws_id} se ha caído! -> Estado en BD: AVERIADA\n")
            auditar("ENGINE_CAIDO", f"El Engine de {ws_id} se ha caído", nivel="ERROR", quien=ws_id, ip=ip, datos=datos)

    elif texto == "ALERT#RESUELTA":
        estado = get_estado_estacion(ws_id)
        if estado == "AVERIADA":
            # Si estaba bloqueada antes de la avería, vuelve a naranja; si no, a verde
            if ws_id in bloqueadas_con_averia:
                bloqueadas_con_averia.discard(ws_id)
                nuevo = "FUERA DE SERVICIO"
            elif ws_id in alertas_clima:   #con alerta de clima no puede volver a regar
                fuera_por_clima.add(ws_id)
                nuevo = "FUERA DE SERVICIO"
            else:
                nuevo = "DISPONIBLE"
            actualizar_estado_estacion(ws_id, nuevo)
            print(f"\n[CENTRAL] Avería resuelta en {ws_id} -> Estado en BD: {nuevo}\n")
            auditar("FUGA_RESUELTA", f"Avería resuelta en {ws_id}", quien=ws_id, ip=ip,
                    datos={"estado_anterior": "AVERIADA", "estado_nuevo": nuevo})
        else:
            print(f"[CENTRAL] {ws_id} avisa de avería resuelta, pero está en {estado}: no se cambia.")

    elif texto:
        print(f"[CENTRAL] Trama desconocida de {ws_id}: {texto!r}")


# ------------------------------------------------------------
#  Autenticación por socket (Release 2)
# ------------------------------------------------------------

# Relleno RSA para cifrar: OAEP con SHA-256 (el mismo en Central y Monitor).
# Con OAEP cifrar dos veces lo mismo da resultados distintos
OAEP = padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()), algorithm=hashes.SHA256(), label=None)
MAX_TRAMA_REGISTRO = 16_384   # bytes: la trama REG ocupa unos 1 200; más que esto es basura
TOKEN_CADUCIDAD = float(os.environ.get("WM_TOKEN_CADUCIDAD", 30))   # segundos de vida del token


# Error de autenticación: lleva el motivo (para la auditoría) y una frase
class AutenticacionFallida(Exception):
    def __init__(self, motivo, frase, ws_id="DESCONOCIDO", texto=None):
        super().__init__(frase)
        self.motivo, self.frase, self.ws_id = motivo, frase, ws_id
        self.texto = texto or f"{ws_id} rechazada: {frase}"   # lo que sale en la auditoría


# Lee del socket hasta el primer "\n". La trama REG ocupa más de 1 024 bytes
# (lleva una clave pública entera), así que un solo recv(1024) no basta: puede
# llegar en varios trozos. Devuelve (línea, lo que haya llegado detrás)
def leer_linea(sock, buffer=b""):
    while b"\n" not in buffer:
        if len(buffer) > MAX_TRAMA_REGISTRO:
            raise AutenticacionFallida("FORMATO", "trama de registro demasiado larga")
        trozo = sock.recv(4096)
        if not trozo:
            raise AutenticacionFallida("FORMATO", "cerró la conexión sin terminar el registro")
        buffer += trozo
    linea, resto = buffer.split(b"\n", 1)
    return linea.decode("utf-8", "replace").strip(), resto


# Comprueba la trama REG#id#token_cifrado#publica_monitor[#ip] y devuelve
# (ws_id, clave pública del monitor, ip que declara el monitor o None).
# Si algo falla lanza AutenticacionFallida con el motivo
def comprobar_trama_registro(linea):
    partes = linea.split("#")
    if len(partes) not in (4, 5) or partes[0] != "REG":
        raise AutenticacionFallida("FORMATO", "registro mal formado (se esperaba REG#id#token#clave)")
    ws_id = partes[1].strip().upper()

    # La estación tiene que existir y estar dada de alta en el Registry
    registro = get_registro_estacion(ws_id)
    if registro is None:
        raise AutenticacionFallida("NO_EXISTE", "no existe", ws_id)
    if not registro[2]:
        raise AutenticacionFallida("DADA_DE_BAJA", "no está registrada en el Registry", ws_id)

    # Sin token (el monitor no se ha registrado o ya lo gastó)
    if not partes[2].strip():
        raise AutenticacionFallida("TOKEN_INVALIDO", "no tiene token (ya se usó o no se ha registrado)", ws_id)
    # El token llega cifrado con NUESTRA clave pública: solo nuestra privada lo descifra
    try:
        token = claves_central.cargar_privada().decrypt(base64.b64decode(partes[2]), OAEP).decode("utf-8")
    except Exception:
        raise AutenticacionFallida("TOKEN_ILEGIBLE", "el token no está cifrado con la clave de la Central", ws_id)

    # Token guardado: sal, hash y los segundos que hace que se dio
    guardado = get_token(ws_id)
    if guardado is None:
        raise AutenticacionFallida("TOKEN_INVALIDO", "no tiene token (ya se usó o no se ha registrado)", ws_id)
    # Caduca a los 30 s: se borra y tendrá que pedir otro al Registry
    if guardado["segundos"] > TOKEN_CADUCIDAD:
        borrar_token(ws_id)
        raise AutenticacionFallida("TOKEN_CADUCADO", "token caducado", ws_id,
                                   texto=f"Token de {ws_id} caducado ({guardado['segundos']:.0f} s)")
    # Se compara su hash con el guardado (el token nunca se guarda)
    if not tokens.token_coincide(token, guardado["sal"], guardado["hash"]):
        raise AutenticacionFallida("TOKEN_INCORRECTO", "token incorrecto", ws_id)
    # Un solo uso: en cuanto se usa, se borra
    borrar_token(ws_id)

    # La clave pública del monitor (PEM pasado a base64, porque el PEM tiene saltos de línea)
    try:
        publica_monitor = serialization.load_pem_public_key(base64.b64decode(partes[3]))
    except Exception:
        raise AutenticacionFallida("FORMATO", "la clave pública del monitor no es válida", ws_id)

    # IP que dice tener el monitor (opcional). Hace falta en Railway: ahí la
    # conexión llega desde el proxy y client_address no es la IP de la estación
    ip_declarada = None
    if len(partes) == 5:
        try:
            ip_declarada = str(ipaddress.ip_address(partes[4].strip()))
        except ValueError:
            pass
    return ws_id, publica_monitor, ip_declarada


# IP que declara el monitor en REG#...#ip (o None). Para auditar también los fallos
def ip_de_trama(linea):
    partes = (linea or "").split("#")
    if len(partes) != 5:
        return None
    try:
        return str(ipaddress.ip_address(partes[4].strip()))
    except ValueError:
        return None


# Cada línea que manda el monitor después de autenticarse va cifrada con su
# clave: cifrar(clave, {"trama": "PING"}). Se descifra con la clave que le dimos.
#  - No se puede descifrar (la clave del monitor no es la buena): clave_incorrecta,
#    que la pone FUERA DE SERVICIO y lo apunta en noticias, y la trama se ignora
#  - Se descifra bien: clave_correcta (si estaba mal, vuelve sola) y se procesa
def procesar_linea_cifrada(ws_id, linea, ip):
    if not linea:
        return
    if ws_id in claves_revocadas:
        return   #sin clave no se puede descifrar: se ignora hasta que se vuelva a autenticar
    datos = descifrar(obtener_clave_ws(ws_id), linea)
    if not isinstance(datos, dict) or "trama" not in datos:
        clave_incorrecta(ws_id)
        return
    clave_correcta(ws_id)
    procesar_trama_monitor(ws_id, str(datos["trama"]), ip)


# Atiende a un monitor. Cada monitor que se conecta tiene su propio hilo
# ejecutando esta función. Pasos:
#   1. Saludo: el monitor manda ENQ y le contestamos ACK
#   2. Autenticación: manda REG#id#token_cifrado#publica_monitor[#ip]\n. Si el
#      token es bueno le contestamos ACK y CLAVE#<su clave simétrica cifrada>\n
#   3. Escucha: recibimos sus PING y sus avisos hasta que se desconecte
def handle_monitor_client(client_socket, client_address):
    ws_id = None
    ip = client_address[0]           # IP del monitor, para la auditoría
    motivo_salida = "ERROR"          # por qué se va el monitor (se cambia abajo si es por otra cosa)
    print(f"\n[CENTRAL] Conexión TCP entrante desde {client_address}")   # client_address = (IP, puerto)
    try:
        # Si en 10 s no completa el saludo y el registro, cerramos: una
        # conexión que no dice nada no puede tener un hilo ocupado para siempre
        client_socket.settimeout(TIMEOUT_HANDSHAKE)

        # --- 1. Saludo ---
        data = client_socket.recv(1024)
        if data != ENQ:
            print(f"[CENTRAL] Byte recibido incorrecto ({data}). Enviando <NACK>...")
            client_socket.sendall(NACK)
            auditar("AUTH_FALLIDA", f"Conexión desde {ip} rechazada: saludo incorrecto",
                    nivel="AVISO", quien="DESCONOCIDO", ip=ip,
                    datos={"motivo": "HANDSHAKE", "recibido": repr(data)})
            return

        client_socket.sendall(ACK)
        print(f"[CENTRAL] Handshake superado con {client_address}. Esperando registro...")

        # --- 2. Autenticación: REG#id#token_cifrado#publica_monitor[#ip] ---
        linea = None
        try:
            linea, resto = leer_linea(client_socket)
            ws_id_pedido, publica_monitor, ip_declarada = comprobar_trama_registro(linea)
        except AutenticacionFallida as fallo:
            # Detrás del NACK va el motivo, para que el Monitor sepa qué hacer
            # (con TOKEN_CADUCADO: "Vuelve a registrarte")
            client_socket.sendall(NACK + f"{fallo.motivo}\n".encode("utf-8"))
            print(f"[CENTRAL] Autenticación rechazada ({fallo.ws_id}): {fallo.frase}")
            # En los fallos también la IP declarada en REG; la de la conexión va en datos
            auditar("AUTH_FALLIDA", fallo.texto,
                    nivel="AVISO", quien=fallo.ws_id, ip=ip_de_trama(linea) or ip,
                    datos={"motivo": fallo.motivo, "ip_conexion": ip})
            return
        except BDNoDisponible:
            #sin base de datos no se puede comprobar el token
            client_socket.sendall(NACK + b"BD_NO_DISPONIBLE\n")
            auditar("AUTH_FALLIDA", f"Conexión desde {ip} rechazada: base de datos no disponible",
                    nivel="AVISO", quien="DESCONOCIDO", ip=ip_de_trama(linea) or ip,
                    datos={"motivo": "BD_NO_DISPONIBLE", "ip_conexion": ip})
            return
        except socket.timeout:
            client_socket.sendall(NACK + b"TIMEOUT_REGISTRO\n")
            auditar("AUTH_FALLIDA", f"Conexión desde {ip} rechazada: no completó el registro a tiempo",
                    nivel="AVISO", quien="DESCONOCIDO", ip=ip, datos={"motivo": "TIMEOUT_REGISTRO"})
            return

        # Una vez autenticada, la IP que declara la estación es la que usamos en la auditoría
        ip_conexion = ip
        if ip_declarada:
            ip = ip_declarada

        with lock_monitores:
            duplicado = ws_id_pedido in monitores_conectados
            if not duplicado:
                monitores_conectados[ws_id_pedido] = client_socket
        if duplicado:
            # Ya hay un monitor conectado con este ID: rechazamos al segundo.
            # Si el primero estaba colgado, a los 6 s sin PING se da por
            # desconectado y el nuevo podrá entrar en su siguiente intento
            client_socket.sendall(NACK + b"DUPLICADO\n")
            print(f"[CENTRAL] Rechazado: ya hay un Monitor conectado como {ws_id_pedido}.")
            auditar("AUTH_FALLIDA", f"{ws_id_pedido} rechazada: ya hay un monitor conectado con ese ID",
                    nivel="AVISO", quien=ws_id_pedido, ip=ip, datos={"motivo": "DUPLICADO", "ip_conexion": ip_conexion})
            return
        ws_id = ws_id_pedido   # a partir de aquí el finally la dará por desconectada al salir
        ip_estaciones[ws_id] = ip   # para auditar con su IP lo que llegue por Kafka

        # --- Clave simétrica de la estación ---
        # Una nueva en cada autenticación (Fernet: AES-128 + HMAC-SHA256). Se guarda
        # en la BD y se le manda cifrada con SU clave pública: solo ella la puede leer
        clave = Fernet.generate_key()
        guardar_clave_ws(ws_id, clave.decode("ascii"))
        clave_cifrada = base64.b64encode(publica_monitor.encrypt(clave, OAEP)).decode("ascii")
        estaciones_clave_mala.pop(ws_id, None)   #clave nueva: lo que pasara con la vieja ya no cuenta
        claves_revocadas.discard(ws_id)          #si se la habíamos revocado, ya tiene una nueva
        #si vuelve con una alerta de clima puesta, se queda fuera de servicio
        if ws_id in alertas_clima:
            fuera_por_clima.add(ws_id)
            estado_inicial = "FUERA DE SERVICIO"
        else:
            estado_inicial = "DISPONIBLE"
        actualizar_estado_estacion(ws_id, estado_inicial)
        client_socket.sendall(ACK + f"CLAVE#{clave_cifrada}\n".encode("utf-8"))
        print(f"[CENTRAL] Estación {ws_id} autenticada con éxito -> Estado: {estado_inicial} (clave enviada)")
        auditar("AUTH_OK", f"{ws_id} autenticada", quien=ws_id, ip=ip,
                datos={"ip_conexion": ip_conexion, "clave_nueva": True})

        # --- 3. Escucha ---
        # El monitor manda un PING cada 2 s. Si en 6 s no llega nada (monitor
        # colgado, red cortada...), salta el timeout y la damos por desconectada
        client_socket.settimeout(TIMEOUT_MONITOR)
        buffer = resto.decode("utf-8", "replace")
        while True:
            try:
                msg = client_socket.recv(1024)
            except socket.timeout:
                print(f"\n[CENTRAL] {ws_id} no da señales de vida en {TIMEOUT_MONITOR}s. Se da por desconectada.")
                motivo_salida = "TIMEOUT"
                break
            if not msg:
                motivo_salida = "CERRADA"
                break   # el monitor ha cerrado la conexión

            buffer += msg.decode('utf-8', 'replace')
            # Cada trama acaba en "\n". Puede que lleguen dos juntas o una a
            # medias, así que vamos sacando del buffer las que estén completas
            while "\n" in buffer:
                texto, buffer = buffer.split("\n", 1)
                procesar_linea_cifrada(ws_id, texto.strip(), ip)

    except Exception as e:
        print(f"[CENTRAL] Incidencia con {ws_id or client_address}: {e}")
        auditar_error("handle_monitor_client", e, quien=ws_id or "DESCONOCIDO", ip=ip)
    finally:
        # Al salir (por el motivo que sea) quitamos el monitor de la lista y
        # marcamos la estación como DESCONECTADA. Solo si este socket es el
        # que teníamos guardado: si es una conexión rechazada, no tocamos nada
        if ws_id:
            with lock_monitores:
                es_el_actual = monitores_conectados.get(ws_id) is client_socket
                if es_el_actual:
                    monitores_conectados.pop(ws_id, None)
            if es_el_actual:
                if ws_id in expulsados:   # la hemos echado nosotros al darla de baja
                    expulsados.discard(ws_id)
                    motivo_salida = "BAJA_REGISTRY"
                actualizar_estado_estacion(ws_id, "DESCONECTADA")
                print(f"[CENTRAL] Estación {ws_id} desconectada -> Estado: DESCONECTADA\n")
                # Si el monitor cerró bien es INFO; si se calló o hubo un error, AVISO
                auditar("MONITOR_DESCONECTADO", f"Monitor de {ws_id} desconectado ({motivo_salida})",
                        nivel="INFO" if motivo_salida == "CERRADA" else "AVISO",
                        quien=ws_id, ip=ip, datos={"motivo": motivo_salida})
        client_socket.close()


# Servidor de sockets: espera conexiones de monitores y lanza un hilo para cada una
def start_socket_server(port):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # Permite volver a arrancar Central enseguida sin esperar a que se libere el puerto
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    # 0.0.0.0 = escuchar en todas las interfaces de red del equipo
    server.bind(("0.0.0.0", port))
    server.listen(50)   # hasta 50 conexiones esperando a ser aceptadas
    print(f"[CENTRAL] Servidor de Sockets a la escucha en el puerto {port}...")

    while True:
        client_sock, addr = server.accept()
        thread = threading.Thread(target=handle_monitor_client, args=(client_sock, addr))
        # daemon = el hilo se cierra solo cuando se cierra Central
        thread.daemon = True
        thread.start()


# ============================================================
#  RIEGOS POR KAFKA
# ============================================================

# Topics (tienen que llamarse igual en WM_FO y WM_WS_E)
TOPIC_SOLICITUDES = "wm_solicitudes"   # Operario/estación -> Central: SOLICITUD, LISTAR
TOPIC_RESPUESTAS = "wm_respuestas"     # Central -> Operario: INFO, AUTORIZADO, DENEGADO, RESUMEN, LISTADO (y el LATIDO)
TOPIC_ORDENES = "wm_ordenes"           # Central -> Engine: ABRIR, CERRAR
TOPIC_TELEMETRIA = "wm_telemetria"     # Engine -> Central: INICIO, TELEMETRIA, FIN, RECHAZO (Central reenvía la telemetría al operario)
NUM_PARTICIONES = 3                    #particiones de cada topic. La clave (ws_id u op_id) hace que lo de uno vaya siempre a la misma y llegue en orden

TIMEOUT_APERTURA = 5      # segundos que esperamos a que el engine confirme que ha abierto (INICIO)
TIMEOUT_SIN_NOTICIAS = 8  # segundos sin telemetría de un riego en curso -> lo damos por terminado

producer = None
lock_riegos = threading.Lock()   # pendientes y activos los tocan varios hilos
# Riegos que hemos mandado abrir pero el engine todavía no ha confirmado: {ws_id: datos}
pendientes = {}
# Riegos en marcha: {ws_id: {req_id, op_id, caudal, volumen, transcurrido, ultimo, sol}}
activos = {}

TIMEOUT_FO = 6   #segundos sin LATIDO_FO para dar un operario por caído
#Operarios que mandan su latido: {op_id: {"ultimo": hora, "ip": ip, "caido": True/False}}
lock_operarios = threading.Lock()
operarios_vivos = {}

#Clima que manda WM_W: alertas_clima = {ws_id: {motivo, temperatura, ciudad}}
#y clima = {ws_id: lo último que ha dicho WM_W de esa estación}
lock_clima = threading.Lock()
alertas_clima = {}
clima = {}
fuera_por_clima = set()   #las que hemos puesto en FUERA DE SERVICIO por el clima (no por el admin)
clima_manual = {}         #temperatura puesta a mano desde el Front: {ws_id: temperatura}
TIMEOUT_WM_W = 15            #segundos sin clima de WM_W para darlo por caído
ultimo_clima_wm_w = time.time()   #última vez que WM_W mandó clima (o el arranque de Central)
wm_w_caido = False

#Estaciones de las que llegan mensajes que no se pueden descifrar: {ws_id: estado que tenían antes}
estaciones_clave_mala = {}

#Estaciones a las que la Central les ha revocado la clave. Hasta que vuelvan a
#autenticarse no se les puede mandar nada ni se entiende lo que mandan
claves_revocadas = set()


# Publica un mensaje en Kafka con la hora y espera a que salga
def enviar(topic, mensaje, clave):
    mensaje["ts"] = time.time()
    producer.send(topic, key=clave, value=mensaje)
    producer.flush(timeout=5)


#Clave de cifrado de una estación: la que le dio la Central al autenticarse
#(obtener_clave_ws). Para probar sin estaciones autenticadas, la variable de
#entorno WM_CLAVE_PRUEBA. Nunca va en el código
def clave_estacion(ws_id):
    return obtener_clave_ws(ws_id) or os.environ.get("WM_CLAVE_PRUEBA")


#Manda un mensaje cifrado con la clave de la estación, dentro de un sobre
#{"ws_id", "cifrado"}. La hora se pone ANTES de cifrar para que el Engine
#pueda comprobar si la orden es vieja. Devuelve False si la estación no tiene clave
def enviar_cifrado(topic, ws_id, mensaje):
    clave = clave_estacion(ws_id)
    if not clave:
        print(f"[CENTRAL-RIEGO] {ws_id} no tiene clave de cifrado: no se le puede mandar nada.")
        return False
    mensaje["ws_id"] = ws_id
    mensaje["ts"] = time.time()
    producer.send(topic, key=ws_id, value={"ws_id": ws_id, "cifrado": cifrar(clave, mensaje)})
    producer.flush(timeout=5)
    return True


#Abre el sobre de un mensaje que llega por Kafka. Devuelve el mensaje, o
#None si hay que ignorarlo. Lo de los operarios no va cifrado; lo de los
#Engines sí, y si no se puede descifrar es que la clave no es la buena
def abrir_sobre(topic, m):
    if "cifrado" not in m:
        #Un Engine siempre cifra: si llega telemetría o un riego manual sin
        #cifrar, alguien se está haciendo pasar por una estación
        if topic == TOPIC_TELEMETRIA or str(m.get("op_id", "")).startswith("MANUAL-"):
            print(f"[CENTRAL-RIEGO] Ignorado un mensaje de estación sin cifrar: {m.get('tipo')} de {m.get('ws_id')}")
            auditar("MENSAJE_NO_DESCIFRABLE", f"Mensaje sin cifrar de {m.get('ws_id')} ignorado",
                    nivel="AVISO", quien=str(m.get("ws_id")), ip=ip_ws(m.get("ws_id")), datos={"tipo": m.get("tipo")})
            return None
        return m
    ws_id = m.get("ws_id")
    datos = descifrar(clave_estacion(ws_id), m["cifrado"])
    if datos is None or datos.get("ws_id") != ws_id:
        clave_incorrecta(ws_id)
        return None
    clave_correcta(ws_id)
    return datos


#Llega algo de una estación que no se puede descifrar: se ignora, se apunta
#y la estación pasa a FUERA DE SERVICIO (solo la primera vez).
#La usa también el socket con el Monitor
def clave_incorrecta(ws_id):
    if ws_id in claves_revocadas:
        return   #no es que tenga la clave mal: se la hemos quitado nosotros (revocar_clave)
    estado = get_estado_estacion(ws_id)
    if estado is None or ws_id in estaciones_clave_mala:
        return   #no existe (alguien inventándose un ws_id) o ya estaba apuntada
    estaciones_clave_mala[ws_id] = estado
    auditar("MENSAJE_NO_DESCIFRABLE",
            f"Mensaje de {ws_id} que no se puede descifrar: clave incorrecta. Estación fuera de servicio",
            nivel="AVISO", quien=ws_id, ip=ip_ws(ws_id), datos={"estado_anterior": estado})
    if estado not in ("DESCONECTADA", "AVERIADA"):
        actualizar_estado_estacion(ws_id, "FUERA DE SERVICIO")


#Vuelve a llegar algo bien cifrado de una estación que tenía la clave mal:
#vuelve al estado de antes sin reiniciar nada
def clave_correcta(ws_id):
    if ws_id not in estaciones_clave_mala:
        return
    anterior = estaciones_clave_mala.pop(ws_id)
    if get_estado_estacion(ws_id) == "FUERA DE SERVICIO":
        if ws_id in alertas_clima:
            fuera_por_clima.add(ws_id)
        elif anterior in ("DISPONIBLE", "REGANDO"):
            actualizar_estado_estacion(ws_id, "DISPONIBLE")
    auditar("CLAVE_CORRECTA", f"{ws_id} vuelve a cifrar con la clave correcta", quien=ws_id, ip=ip_ws(ws_id))


# Manda un mensaje al operario que hizo la petición 'sol'
#Si la petición es un riego manual de una estación, la respuesta va cifrada
def responder_operario(tipo, sol, mensaje, **extra):
    datos = {"tipo": tipo, "op_id": sol.get("op_id"), "req_id": sol.get("req_id"),
             "ws_id": sol.get("ws_id"), "mensaje": mensaje}
    datos.update(extra)
    if str(sol.get("op_id")).startswith("MANUAL-"):
        enviar_cifrado(TOPIC_RESPUESTAS, sol.get("ws_id"), datos)
    else:
        enviar(TOPIC_RESPUESTAS, datos, clave=sol.get("op_id"))


def denegar(sol, motivo):
    print(f"[CENTRAL-RIEGO] DENEGADO {sol.get('op_id')} -> {sol.get('ws_id')}: {motivo}")
    auditar("RIEGO_DENEGADO", f"Riego denegado a {sol.get('op_id')} en {sol.get('ws_id')}: {motivo}",
            nivel="AVISO", quien=sol.get("op_id"), ip=ip_sol(sol),
            datos={"ws_id": sol.get("ws_id"), "req_id": sol.get("req_id"), "motivo": motivo})
    responder_operario("DENEGADO", sol, motivo)


# Petición de riego de un operario (o de Central, o manual desde la estación).
# Comprobamos operario y estación, la reservamos y le mandamos ABRIR al engine
def procesar_solicitud(sol):
    op_id = sol.get("op_id")
    ws_id = sol.get("ws_id")
    print(f"[CENTRAL-RIEGO] Petición de {op_id}: regar {ws_id} durante {sol.get('duracion')}s")
    # La IP la manda el FO en el mensaje; en los manuales, la de la estación
    auditar("RIEGO_SOLICITADO", f"{op_id} pide regar {ws_id} durante {sol.get('duracion')}s",
            quien=op_id, ip=ip_sol(sol),
            datos={"ws_id": ws_id, "req_id": sol.get("req_id"), "duracion": sol.get("duracion")})
    responder_operario("INFO", sol, f"CENTRAL ha recibido la petición. Comprobando {ws_id}...")

    # El operario tiene que estar dado de alta (salvo los riegos de Central y los manuales)
    interno = op_id == "CENTRAL" or str(op_id).startswith("MANUAL-")
    if not interno and not existe_operario(op_id):
        return denegar(sol, f"El operario {op_id} no está registrado en CENTRAL")

    # La estación tiene que existir, estar DISPONIBLE y no tener ya otro riego
    estado = get_estado_estacion(ws_id)
    if estado is None:
        return denegar(sol, f"La estación {ws_id} no existe")
    with lock_clima:
        alerta = alertas_clima.get(ws_id)
    if alerta:
        return denegar(sol, f"Alerta de clima en {ws_id}: {alerta.get('motivo')}. No se puede regar")
    if not clave_estacion(ws_id):
        return denegar(sol, f"La estación {ws_id} no tiene clave de cifrado (no se ha autenticado)")
    with lock_riegos:
        if ws_id in pendientes or ws_id in activos:
            return denegar(sol, f"La estación {ws_id} ya está ocupada con otro riego")
        if estado != "DISPONIBLE":
            return denegar(sol, f"La estación {ws_id} no está disponible (estado: {estado})")
        # La reservamos para que nadie más la pueda pedir mientras abre
        pendientes[ws_id] = {"enviado": time.time(), "sol": sol}

    responder_operario("INFO", sol, f"{ws_id} disponible. Solicitando apertura de la electroválvula...")
    enviar_cifrado(TOPIC_ORDENES, ws_id, {"tipo": "ABRIR", "op_id": op_id,
                                          "req_id": sol.get("req_id"),
                                          "duracion": int(sol.get("duracion", 10))})


#Un operario que acaba de arrancar pregunta si tiene riegos en marcha,
#para volver a enseñar su telemetría
def procesar_mis_riegos(sol):
    with lock_riegos:
        riegos = [{"ws_id": ws, "req_id": a["req_id"]} for ws, a in activos.items()
                  if a["op_id"] == sol.get("op_id")]
    responder_operario("EN_CURSO", sol, f"{len(riegos)} riego(s) en marcha", riegos=riegos)


#Latido de un operario: así sabemos qué operarios están conectados
def latido_operario(m):
    op_id = m.get("op_id")
    with lock_operarios:
        anterior = operarios_vivos.get(op_id)
        operarios_vivos[op_id] = {"ultimo": time.time(), "ip": m.get("ip", "-"), "caido": False}
    if anterior is None or anterior["caido"]:
        auditar("FO_CONECTADO", f"El operario {op_id} está conectado", quien=op_id, ip=m.get("ip", "-"))


# El operario quiere ver todas las estaciones y su estado
def procesar_listado(sol):
    estaciones = [{"ws_id": e[0], "ubicacion": e[1], "estado": e[2]} for e in get_estaciones()]
    responder_operario("LISTADO", sol, "Estado de las estaciones", estaciones=estaciones)


# Mensajes que llegan de los engines por wm_telemetria
def procesar_evento_ws(ev):
    tipo = ev.get("tipo")
    ws_id = ev.get("ws_id")

    # El engine ha abierto la válvula: el riego pasa de pendiente a activo
    # y ahora sí le decimos al operario que está AUTORIZADO
    if tipo == "INICIO":
        with lock_riegos:
            pend = pendientes.get(ws_id)
            if not pend or pend["sol"].get("req_id") != ev.get("req_id"):
                return
            del pendientes[ws_id]
            activos[ws_id] = {"req_id": ev.get("req_id"), "op_id": ev.get("op_id"),
                              "caudal": 0.0, "volumen": 0.0, "transcurrido": 0.0,
                              "ultimo": time.time(), "sol": pend["sol"]}
        actualizar_estado_estacion(ws_id, "REGANDO")
        print(f"[CENTRAL-RIEGO] {ws_id} REGANDO para {ev.get('op_id')}")
        auditar("RIEGO_INICIO", f"Riego iniciado en {ws_id} para {ev.get('op_id')}",
                quien=ws_id, ip=ip_ws(ws_id),   # llega por Kafka: la IP que declaró en REG; la del operario va en datos
                datos={"op_id": ev.get("op_id"), "ip_operario": ip_sol(pend["sol"]),
                       "req_id": ev.get("req_id"), "duracion": pend["sol"].get("duracion")})
        responder_operario("AUTORIZADO", pend["sol"],
                           f"Riego AUTORIZADO. {ws_id} ha abierto la electroválvula.")

    # El engine no ha podido abrir (avería, sin monitor...): se deniega
    elif tipo == "RECHAZO":
        with lock_riegos:
            pend = pendientes.pop(ws_id, None)
        if pend and pend["sol"].get("req_id") == ev.get("req_id"):
            denegar(pend["sol"], f"{ws_id} rechazó la apertura: {ev.get('motivo')}")

    # Datos de caudal y volumen de cada segundo
    elif tipo == "TELEMETRIA":
        sol = None
        with lock_riegos:
            act = activos.get(ws_id)
            if act and act["req_id"] == ev.get("req_id"):
                act["caudal"] = ev.get("caudal")
                act["volumen"] = ev.get("volumen")
                act["transcurrido"] = ev.get("transcurrido")
                act["ultimo"] = time.time()   # última vez que supimos de este riego
                sol = act["sol"]
        print(f"[CENTRAL-RIEGO] {ws_id} | {ev.get('caudal'):5.2f} l/min | "
              f"{ev.get('volumen'):7.2f} l | operario {ev.get('op_id')}")
        #Se la reenviamos al operario: la telemetría le llega siempre a través
        #de Central, así que si Central cae, al operario no le llega nada.
        #A los riegos de Central y a los manuales no (no hay operario que la lea).
        #Sin flush: llega una por segundo y no queremos frenar este hilo
        op = str(sol.get("op_id")) if sol else ""
        if sol and op != "CENTRAL" and not op.startswith("MANUAL-"):
            producer.send(TOPIC_RESPUESTAS, key=op, value={
                "tipo": "TELEMETRIA", "op_id": op, "req_id": sol.get("req_id"), "ws_id": ws_id,
                "caudal": ev.get("caudal"), "volumen": ev.get("volumen"),
                "transcurrido": ev.get("transcurrido"), "ts": time.time()})

    # Fin del riego: ponemos la estación en el estado que toque y mandamos el resumen
    elif tipo == "FIN":
        with lock_riegos:
            act = activos.get(ws_id)
            if act and act["req_id"] != ev.get("req_id"):
                return   # es el FIN atrasado de un riego anterior
            activos.pop(ws_id, None)
            pendientes.pop(ws_id, None)

        motivo = ev.get("motivo")
        estado_actual = get_estado_estacion(ws_id)

        # Si es un riego que no teníamos apuntado (por ejemplo, terminó mientras
        # Central estaba caída) no tocamos el estado, eso ya lo dice el monitor.
        # Solo mandamos el resumen al operario
        if not act:
            pass

        # Ha terminado por una fuga
        elif motivo == "FUGA":
            actualizar_estado_estacion(ws_id, "AVERIADA")

        # Ha terminado porque la hemos bloqueado, o ya estaba en FUERA DE SERVICIO
        elif motivo == "BLOQUEO_ADMIN_CENTRAL" or estado_actual in ("FUERA DE SERVICIO", "BLOQUEADA"):
            actualizar_estado_estacion(ws_id, "FUERA DE SERVICIO")

        # Ha terminado porque se ha caído el monitor
        elif motivo=="MONITOR_CAIDO":
            actualizar_estado_estacion(ws_id, "DESCONECTADA")

        #Llegó una alerta de clima mientras regaba: el riego ha acabado con
        #normalidad y ahora pasa a FUERA DE SERVICIO
        elif ws_id in alertas_clima:
            fuera_por_clima.add(ws_id)
            actualizar_estado_estacion(ws_id, "FUERA DE SERVICIO")
            notificar_monitor(ws_id, "ORDEN#BLOQUEAR")
            print(f"[CENTRAL-CLIMA] {ws_id} ha terminado su riego y pasa a FUERA DE SERVICIO por la alerta de clima.")

        # Fin normal (tiempo límite o parada manual): vuelve a DISPONIBLE
        elif estado_actual == "REGANDO":
            actualizar_estado_estacion(ws_id, "DISPONIBLE")

        # Sumamos los litros al total de la estación. También si no teníamos el
        # riego apuntado (terminó con Central caída): el agua se ha gastado igual
        sumar_litros(ws_id, ev.get("litros"))

        print(f"[CENTRAL-RIEGO] {ws_id} FIN de riego ({motivo}): "
              f"{ev.get('duracion')}s, {ev.get('litros')} l")
        # Si acabó por fuga o porque se cayó el monitor es AVISO; si no, INFO
        try:
            litros = round(float(ev.get("litros")), 2)
        except (TypeError, ValueError):
            litros = ev.get("litros")
        auditar("RIEGO_FIN", f"Riego terminado en {ws_id} ({motivo}). {litros} litros en {ev.get('duracion')} s",
                nivel="AVISO" if motivo in ("FUGA", "MONITOR_CAIDO") else "INFO",
                quien=ws_id, ip=ip_ws(ws_id),
                datos={"op_id": ev.get("op_id"), "ip_operario": ip_sol(act["sol"]) if act else "-",
                       "req_id": ev.get("req_id"), "motivo": motivo,
                       "litros": litros, "duracion": ev.get("duracion"),
                       "estado_nuevo": get_estado_estacion(ws_id)})
        sol = act["sol"] if act else {"op_id": ev.get("op_id"), "req_id": ev.get("req_id"),
                                      "ws_id": ws_id}
        responder_operario("RESUMEN", sol, f"Riego finalizado en {ws_id}. Motivo: {motivo}",
                           motivo=motivo, duracion=ev.get("duracion"), litros=ev.get("litros"))


# Hilo que cada segundo revisa dos cosas:
#  - riegos que mandamos abrir y el engine no ha confirmado en 5 s -> se deniegan
#  - riegos en marcha de los que no sabemos nada en 8 s (engine caído o FIN
#    perdido) -> se dan por terminados, para que la estación no se quede
#    ocupada para siempre
#WM_W manda clima cada 4 s: si pasan más de 15 s sin nada, se audita (una vez)
def vigilar_wm_w(ahora):
    global wm_w_caido
    if not wm_w_caido and ahora - ultimo_clima_wm_w > TIMEOUT_WM_W:
        wm_w_caido = True
        auditar("WM_W_NO_DISPONIBLE", "WM_W no disponible. Clima sin actualizar.", nivel="AVISO", quien="WM_W")


def vigilar_timeouts():
    while True:
        time.sleep(1)
        try:
            ahora = time.time()
            with lock_riegos:
                caducados = [(ws, p) for ws, p in pendientes.items()
                             if ahora - p["enviado"] > TIMEOUT_APERTURA]
                for ws, _ in caducados:
                    del pendientes[ws]
                perdidos = [(ws, a) for ws, a in activos.items()
                            if ahora - a["ultimo"] > TIMEOUT_SIN_NOTICIAS]
                for ws, _ in perdidos:
                    del activos[ws]
            for ws, p in caducados:
                denegar(p["sol"], f"{ws} no ha respondido a la orden de apertura")
            for ws, a in perdidos:
                if get_estado_estacion(ws) == "REGANDO":
                    actualizar_estado_estacion(ws, "DISPONIBLE")
                print(f"[CENTRAL-RIEGO] {ws}: sin noticias del riego en {TIMEOUT_SIN_NOTICIAS}s. Se da por terminado.")
                # No llegará el FIN, así que hacemos aquí lo que haría la rama FIN de
                # procesar_evento_ws: sumar los litros que llevaba (la última telemetría)
                # y registrar el RIEGO_FIN. Es AVISO porque el riego se ha perdido
                litros = round(float(a["volumen"] or 0.0), 2)
                segundos = round(float(a["transcurrido"] or 0.0), 1)
                sumar_litros(ws, litros)
                auditar("RIEGO_FIN", f"Riego terminado en {ws} (SIN_NOTICIAS_ESTACION). {litros} litros en {segundos} s",
                        nivel="AVISO", quien=ws, ip=ip_ws(ws),
                        datos={"op_id": a["op_id"], "ip_operario": ip_sol(a["sol"]),
                               "req_id": a["req_id"], "motivo": "SIN_NOTICIAS_ESTACION",
                               "litros": litros, "duracion": segundos,
                               "estado_nuevo": get_estado_estacion(ws)})
                responder_operario("RESUMEN", a["sol"], f"Sin noticias de {ws}: riego dado por terminado",
                                   motivo="SIN_NOTICIAS_ESTACION",
                                   duracion=a["transcurrido"], litros=a["volumen"])
            #Operarios que han dejado de mandar su latido (se avisa una sola vez)
            with lock_operarios:
                caidos = [(op, o["ip"]) for op, o in operarios_vivos.items()
                          if not o["caido"] and ahora - o["ultimo"] > TIMEOUT_FO]
                for op, _ in caidos:
                    operarios_vivos[op]["caido"] = True
            for op, ip in caidos:
                auditar("FO_CAIDO", f"El operario {op} no da señales de vida", nivel="AVISO", quien=op, ip=ip)
            vigilar_wm_w(ahora)
        except Exception as e:
            # Si Kafka está caído, enviar() da error. Con el try el hilo sigue
            # vivo y lo vuelve a intentar en la siguiente vuelta
            print(f"[CENTRAL-RIEGO] Error vigilando timeouts (se reintenta): {e}")
            auditar_error("vigilar_timeouts", e)


# Al arrancar Central nos saltamos las peticiones que se quedaron en Kafka
# mientras estaba apagada (los operarios ya las habrán dado por perdidas).
# No miramos la hora de los mensajes porque la pone el ordenador que los
# envía, y en el laboratorio había PCs con el reloj desfasado una hora.
# La telemetría NO se salta: si un riego terminó con Central caída, su FIN
# está ahí y hay que procesarlo para mandarle el resumen al operario
def saltar_mensajes_antiguos(consumer):
    telemetria_previa = []
    limite = time.time() + 30
    # Esperamos a que Kafka nos asigne los topics
    while not consumer.assignment() and time.time() < limite:
        lotes = consumer.poll(timeout_ms=200)
        for registros in lotes.values():
            telemetria_previa += [r for r in registros if r.topic == TOPIC_TELEMETRIA]
    # Solo el topic de peticiones lo movemos al final
    solicitudes = [tp for tp in consumer.assignment() if tp.topic == TOPIC_SOLICITUDES]
    if solicitudes:
        consumer.seek_to_end(*solicitudes)
        for tp in solicitudes:
            consumer.position(tp)
    return telemetria_previa


# Hilo que lee de Kafka. Usamos un solo consumidor para peticiones y
# telemetría: así todo se procesa en orden y en un único hilo, y dos
# peticiones a la misma estación nunca se cruzan
def bucle_kafka(broker):
    consumer = KafkaConsumer(
        bootstrap_servers=[broker],
        group_id="wm_central",
        auto_offset_reset="latest",
        metadata_max_age_ms=3000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    consumer.subscribe([TOPIC_SOLICITUDES, TOPIC_TELEMETRIA])
    for msg in saltar_mensajes_antiguos(consumer):
        try:
            m = abrir_sobre(msg.topic, msg.value)
            if m:
                procesar_evento_ws(m)
        except Exception as e:
            print(f"[CENTRAL-RIEGO] Error procesando {msg.value}: {e}")
            auditar_error("bucle_kafka", e, datos={"mensaje": msg.value})
    print(f"[CENTRAL-RIEGO] Escuchando '{TOPIC_SOLICITUDES}' y '{TOPIC_TELEMETRIA}' en {broker}")
    while True:
        try:
            lotes = consumer.poll(timeout_ms=500)
        except Exception as e:   # si Kafka se cae, esperamos y volvemos a intentar
            print(f"[CENTRAL-RIEGO] Error leyendo de Kafka (se reintenta): {e}")
            auditar_error("bucle_kafka (leer de Kafka)", e)
            time.sleep(2)
            continue
        for registros in lotes.values():
            for msg in registros:
                m = msg.value
                try:
                    m = abrir_sobre(msg.topic, m)   #descifra lo que viene de los Engines
                    if m is None:
                        continue
                    if msg.topic == TOPIC_SOLICITUDES:
                        if m.get("tipo") == "SOLICITUD":
                            procesar_solicitud(m)
                        elif m.get("tipo") == "LISTAR":
                            procesar_listado(m)
                        elif m.get("tipo") == "MIS_RIEGOS":
                            procesar_mis_riegos(m)
                        elif m.get("tipo") == "LATIDO_FO":
                            latido_operario(m)
                    else:
                        procesar_evento_ws(m)
                except Exception as e:   # un mensaje mal formado no puede tirar Central
                    print(f"[CENTRAL-RIEGO] Error procesando {m}: {e}")
                    auditar_error("bucle_kafka", e, datos={"mensaje": m})


# Crea los topics si no existen. Si falla no pasa nada: Kafka los crea solo
def crear_topics(broker):
    try:
        from kafka.admin import KafkaAdminClient, NewTopic, NewPartitions
        admin = KafkaAdminClient(bootstrap_servers=[broker])
        topics = (TOPIC_SOLICITUDES, TOPIC_RESPUESTAS, TOPIC_ORDENES, TOPIC_TELEMETRIA)
        existentes = set(admin.list_topics())
        nuevos = [NewTopic(name=t, num_partitions=NUM_PARTICIONES, replication_factor=1)
                  for t in topics if t not in existentes]
        if nuevos:
            admin.create_topics(nuevos)
        #Los que ya existían (por ejemplo en Railway, creados con 1 partición) se amplían
        for t in topics:
            if t in existentes:
                try:
                    admin.create_partitions({t: NewPartitions(total_count=NUM_PARTICIONES)})
                    print(f"[CENTRAL-RIEGO] Topic {t} ampliado a {NUM_PARTICIONES} particiones.")
                except Exception:
                    pass   #ya tenía esas particiones (o más)
        admin.close()
    except Exception as e:
        print(f"[CENTRAL-RIEGO] Aviso: no se pudieron crear los topics ({e})")
        auditar_error("crear_topics", e)


# Hilo que publica un LATIDO cada 2 s. Los operarios y los engines lo usan
# para saber si Central sigue viva
def latido():
    while True:
        try:
            producer.send(TOPIC_RESPUESTAS, key="CENTRAL", value={"tipo": "LATIDO", "ts": time.time()})
        except Exception as e:
            auditar_error("latido", e)
        time.sleep(2)


# Conecta con Kafka y arranca los tres hilos de los riegos
def iniciar_kafka(broker):
    global producer
    try:
        producer = KafkaProducer(
            bootstrap_servers=[broker],
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=5,
        )
    except Exception as e:
        # Normalmente es NoBrokersAvailable (Kafka apagado o dirección mal), pero
        # según la versión de Python y de kafka-python puede salir otro error
        # (en Python 3.15: "ValueError: Invalid file object: None"). Sea cual sea,
        # la Central sigue funcionando con sockets y el panel
        print(f"[CENTRAL-RIEGO] AVISO: no se pudo conectar con Kafka en {broker} ({type(e).__name__}). "
              "Central funcionará solo con sockets.")
        auditar_error("iniciar_kafka", e, datos={"broker": broker})
        return
    crear_topics(broker)
    threading.Thread(target=bucle_kafka, args=(broker,), daemon=True).start()
    threading.Thread(target=vigilar_timeouts, daemon=True).start()
    threading.Thread(target=latido, daemon=True).start()


# ============================================================
#  ÓRDENES DE ADMINISTRACIÓN (punto 11 del enunciado)
#  Se usan igual desde la consola y desde el panel web.
#  ws_id puede ser una estación o "ALL" para todas
# ============================================================

# Iniciar un riego desde Central: se manda una SOLICITUD como si fuéramos un
# operario (con op_id "CENTRAL"), así pasa por las mismas comprobaciones
def admin_forzar_riego(ws_id: str, duracion: int = 20, publicar_mensaje=None):
    estaciones = get_estaciones()
    destinos = [e[0] for e in estaciones] if ws_id.lower() == "all" else [ws_id]

    for target in destinos:
        estado = get_estado_estacion(target)
        if estado != "DISPONIBLE":
            mensaje = (
                f"[ADMIN] Rechazado: {target} no está DISPONIBLE "
                f"(Estado actual: {estado})"
            )
            if publicar_mensaje:
                publicar_mensaje(mensaje)
            else:
                print(mensaje)
            continue

        sol = {
            "tipo": "SOLICITUD",
            "req_id": f"CEN-{uuid.uuid4().hex[:8]}",
            "op_id": "CENTRAL",
            "ws_id": target,
            "duracion": duracion
        }
        enviar(TOPIC_SOLICITUDES, sol, clave="CENTRAL")
        mensaje = f"[ADMIN] Orden de riego enviada para {target} ({duracion}s)"
        if publicar_mensaje:
            publicar_mensaje(mensaje)
        else:
            print(mensaje)


# Bloquear: pasa a FUERA DE SERVICIO (naranja) y corta el riego si lo hay.
#  - DISPONIBLE o REGANDO -> se bloquea
#  - AVERIADA -> sigue en rojo, pero cuando se arregle quedará en naranja
#  - DESCONECTADA o no existe -> no se toca
# Devuelve un texto con lo que ha pasado para enseñarlo en pantalla
def admin_bloquear_estacion(ws_id: str):
    estaciones = get_estaciones()
    destinos = [e[0] for e in estaciones] if ws_id.lower() == "all" else [ws_id]

    bloqueadas, en_averia, rechazadas = [], [], []
    for target in destinos:
        estado = get_estado_estacion(target)

        if estado in ("DISPONIBLE", "REGANDO"):
            with lock_riegos:
                riego_activo = target in activos
            if estado == "REGANDO" or riego_activo:
                ordenar_cierre(target, motivo="BLOQUEO_ADMIN_CENTRAL")
            actualizar_estado_estacion(target, "FUERA DE SERVICIO")
            notificar_monitor(target, "ORDEN#BLOQUEAR")
            bloqueadas.append(target)
            auditar("BLOQUEO", f"{target} bloqueada por la Central", nivel="AVISO", quien="CENTRAL",
                    datos={"ws_id": target, "estado_anterior": estado, "estado_nuevo": "FUERA DE SERVICIO",
                           "riego_cortado": estado == "REGANDO" or riego_activo})

        elif estado == "AVERIADA":
            bloqueadas_con_averia.add(target)
            notificar_monitor(target, "ORDEN#BLOQUEAR")
            en_averia.append(target)
            auditar("BLOQUEO", f"{target} bloqueada por la Central (sigue averiada; quedará FUERA DE SERVICIO al repararse)",
                    nivel="AVISO", quien="CENTRAL",
                    datos={"ws_id": target, "estado_anterior": estado, "estado_nuevo": "AVERIADA"})

        else:
            rechazadas.append(f"{target} ({estado or 'no existe'})")

    resultado = []
    if bloqueadas:
        resultado.append(f"Bloqueadas: {', '.join(bloqueadas)}.")
    if en_averia:
        resultado.append(f"Siguen en ROJO por avería; quedarán bloqueadas al repararse: {', '.join(en_averia)}.")
    if rechazadas:
        resultado.append(f"No se bloquean: {', '.join(rechazadas)}.")
    return "[ADMIN] " + " ".join(resultado)


# Activar: solo para las que están en FUERA DE SERVICIO, que vuelven a DISPONIBLE.
# Las demás (averiadas, desconectadas...) no se tocan
def admin_activar_estacion(ws_id: str):
    estaciones = get_estaciones()
    destinos = [e[0] for e in estaciones] if ws_id.lower() == "all" else [ws_id]

    activadas, rechazadas = [], []
    for target in destinos:
        estado = get_estado_estacion(target)
        if estado != "FUERA DE SERVICIO":
            rechazadas.append(f"{target} ({estado or 'no existe'})")
            continue
        if target in alertas_clima:   #con alerta de clima no se puede activar
            rechazadas.append(f"{target} (alerta de clima)")
            continue
        if target in estaciones_clave_mala:   #con la clave mala tampoco: no entendemos lo que manda
            rechazadas.append(f"{target} (clave incorrecta)")
            continue

        bloqueadas_con_averia.discard(target)
        actualizar_estado_estacion(target, "DISPONIBLE")
        notificar_monitor(target, "ORDEN#ACTIVAR")
        activadas.append(target)
        auditar("ACTIVACION", f"{target} activada por la Central", quien="CENTRAL",
                datos={"ws_id": target, "estado_anterior": estado, "estado_nuevo": "DISPONIBLE"})

    resultado = []
    if activadas:
        resultado.append(f"Activadas: {', '.join(activadas)}.")
    if rechazadas:
        resultado.append(f"No se activan: {', '.join(rechazadas)}.")
    return "[ADMIN] " + " ".join(resultado)


# Le dice al engine que cierre la válvula (por ejemplo, al bloquear la estación)
ESPERA_FIN_AL_REVOCAR = 5   # segundos máximos esperando el FIN del riego antes de borrar la clave


# Revocar la clave de una estación (ante una supuesta vulnerabilidad).
#  1. Si está regando: CERRAR primero y esperar a que llegue el FIN. El FIN llega
#     cifrado con su clave: si la borráramos antes, no lo podríamos leer
#  2. Se le avisa al monitor (todavía con su clave) de que se la vamos a quitar
#  3. Se borra la clave de la base de datos y queda FUERA DE SERVICIO
# Para volver a funcionar, su Monitor tiene que autenticarse otra vez y recibirá
# una clave nueva. La usan la consola, el panel y API_Central (DELETE /estaciones/{id}/clave)
def revocar_clave(ws_id: str):
    ws_id = ws_id.upper()
    estado = get_estado_estacion(ws_id)
    if estado is None:
        return f"[ADMIN] La estación {ws_id} no existe."
    if not obtener_clave_ws(ws_id):
        return f"[ADMIN] {ws_id} no tiene clave que revocar."

    with lock_riegos:
        regando = ws_id in activos or ws_id in pendientes
    if regando:
        ordenar_cierre(ws_id, "CLAVE_REVOCADA")
        limite = time.time() + ESPERA_FIN_AL_REVOCAR
        while time.time() < limite:
            with lock_riegos:
                if ws_id not in activos and ws_id not in pendientes:
                    break
            time.sleep(0.1)

    notificar_monitor(ws_id, "ORDEN#CLAVE_REVOCADA")
    claves_revocadas.add(ws_id)
    estaciones_clave_mala.pop(ws_id, None)
    borrar_clave_ws(ws_id)
    actualizar_estado_estacion(ws_id, "FUERA DE SERVICIO")
    print(f"[CENTRAL] Clave de {ws_id} revocada -> FUERA DE SERVICIO hasta que se vuelva a autenticar")
    auditar("CLAVE_REVOCADA", f"Clave de {ws_id} revocada por la Central. Tiene que volver a autenticarse",
            nivel="AVISO", quien="CENTRAL",
            datos={"ws_id": ws_id, "estado_anterior": estado, "riego_cortado": regando})
    return f"[ADMIN] Clave de {ws_id} revocada" + (" (se ha cortado su riego)" if regando else "") + \
           ". Queda FUERA DE SERVICIO hasta que su Monitor se vuelva a autenticar."


def ordenar_cierre(ws_id, motivo="ORDEN_CENTRAL"):
    enviar_cifrado(TOPIC_ORDENES, ws_id, {"tipo": "CERRAR", "motivo": motivo})


# Parar: corta el riego de una estación (o de todas con "all").
# Solo manda CERRAR al engine; NO cambia el estado. El engine cierra la
# válvula y manda FIN con motivo PARADA_MANUAL, y la rama FIN de
# procesar_evento_ws pone la estación en DISPONIBLE y manda el resumen
# al operario, igual que en un fin normal.
# Devuelve un texto con lo que ha pasado para enseñarlo en pantalla
def admin_parar_riego(ws_id: str):
    # Con "all" paramos las que tienen un riego en marcha (las de activos).
    # Copiamos las claves dentro del lock porque otro hilo puede cambiar activos
    with lock_riegos:
        destinos = list(activos) if ws_id.lower() == "all" else [ws_id]

    paradas, rechazadas = [], []
    for target in destinos:
        with lock_riegos:
            regando = target in activos
        if not regando:
            rechazadas.append(f"{target} ({get_estado_estacion(target) or 'no existe'})")
            continue
        ordenar_cierre(target, "PARADA_MANUAL")
        paradas.append(target)
        auditar("PARADA_MANUAL", f"Riego de {target} parado por la Central", quien="CENTRAL",
                datos={"ws_id": target})

    if ws_id.lower() == "all" and not destinos:
        return "[ADMIN] No hay ningún riego en marcha."
    resultado = []
    if paradas:
        resultado.append(f"Orden de parada enviada a: {', '.join(paradas)}.")
    if rechazadas:
        resultado.append(f"No se paran (no están regando): {', '.join(rechazadas)}.")
    return "[ADMIN] " + " ".join(resultado)


# ============================================================
#  CLIMA (WM_W avisa por API_Central, o el admin pone la temperatura a mano)
#  Con alerta (helada o lluvia) la estación no puede regar. Si estaba
#  regando, el riego acaba con normalidad y después pasa a FUERA DE SERVICIO
# ============================================================

def poner_alerta_clima(ws_id, datos, quien="WM_W", ip="-"):
    with lock_clima:
        nueva = alertas_clima.get(ws_id) != {"motivo": datos.get("motivo"), "temperatura": datos.get("temperatura"),
                                             "ciudad": datos.get("ciudad")}
        ya_tenia = ws_id in alertas_clima
        alertas_clima[ws_id] = {"motivo": datos.get("motivo"), "temperatura": datos.get("temperatura"),
                                "ciudad": datos.get("ciudad")}
    if ya_tenia:
        return f"[CLIMA] {ws_id} ya tenía alerta de clima." if not nueva else f"[CLIMA] Alerta de {ws_id} actualizada."
    auditar("ALERTA_CLIMA", f"Alerta de clima en {ws_id} ({datos.get('ciudad')}): {datos.get('motivo')}, "
            f"{datos.get('temperatura')} grados", nivel="AVISO", quien=quien, ip=ip, datos=datos)
    with lock_riegos:
        regando = ws_id in activos or ws_id in pendientes
    if regando:
        return f"[CLIMA] {ws_id} está regando: pasará a FUERA DE SERVICIO al terminar."
    if get_estado_estacion(ws_id) == "DISPONIBLE":
        fuera_por_clima.add(ws_id)
        actualizar_estado_estacion(ws_id, "FUERA DE SERVICIO")
        notificar_monitor(ws_id, "ORDEN#BLOQUEAR")
    return f"[CLIMA] {ws_id} pasa a FUERA DE SERVICIO por el clima."


def quitar_alerta_clima(ws_id, quien="WM_W", ip="-"):
    with lock_clima:
        alerta = alertas_clima.pop(ws_id, None)
    if alerta is None:
        return f"[CLIMA] {ws_id} no tenía alerta de clima."
    auditar("ALERTA_CLIMA_FIN", f"Fin de la alerta de clima en {ws_id}. Se restaura la estación",
            quien=quien, ip=ip)
    #Solo se restaura si la pusimos fuera de servicio por el clima, no si la bloqueó el admin
    if ws_id in fuera_por_clima:
        fuera_por_clima.discard(ws_id)
        if get_estado_estacion(ws_id) == "FUERA DE SERVICIO":
            actualizar_estado_estacion(ws_id, "DISPONIBLE")
            notificar_monitor(ws_id, "ORDEN#ACTIVAR")
    return f"[CLIMA] Alerta de {ws_id} quitada."


#WM_W manda en cada vuelta el clima de cada estación (o su error)
def guardar_clima(ws_id, datos, ip="-"):
    global ultimo_clima_wm_w, wm_w_caido
    ultimo_clima_wm_w = time.time()
    if wm_w_caido:   # WM_W vuelve: se avisa una vez
        wm_w_caido = False
        auditar("WM_W_DISPONIBLE", "WM_W vuelve a estar disponible. Clima actualizado.", quien="WM_W", ip=ip)
    with lock_clima:
        anterior = clima.get(ws_id, {})
        clima[ws_id] = dict(datos, hora=time.strftime("%H:%M:%S"), ts=time.time())   # ts: el Front la pasa a hora de Madrid
    error = datos.get("error")
    if error and error != anterior.get("error"):
        auditar("ERROR", f"WM_W no puede consultar el clima de {ws_id}: {error}", nivel="ERROR",
                quien="WM_W", ip=ip, datos={"ws_id": ws_id})


#Temperatura puesta a mano desde el Front. Mientras esté puesta, lo que
#mande WM_W de esa estación se ignora
def poner_clima_manual(ws_id, temperatura, ip="-"):
    with lock_clima:
        clima_manual[ws_id] = temperatura
    auditar("CLIMA_MANUAL", f"Temperatura de {ws_id} puesta a mano: {temperatura} grados",
            quien="ADMIN", ip=ip, datos={"ws_id": ws_id, "temperatura": temperatura})
    if temperatura < 0:
        return poner_alerta_clima(ws_id, {"motivo": "HELADA", "temperatura": temperatura, "ciudad": "(manual)"},
                                  quien="ADMIN", ip=ip)
    return quitar_alerta_clima(ws_id, quien="ADMIN", ip=ip)


#Se quita la temperatura manual: se vuelve a hacer caso a WM_W, que en su
#siguiente vuelta (4 s) vuelve a mandar el clima real
def quitar_clima_manual(ws_id, ip="-"):
    with lock_clima:
        temperatura = clima_manual.pop(ws_id, None)
        alerta = alertas_clima.get(ws_id)
    if temperatura is None:
        return f"[CLIMA] {ws_id} no tenía temperatura manual."
    auditar("CLIMA_MANUAL", f"Temperatura manual de {ws_id} quitada: vuelve el clima real",
            quien="ADMIN", ip=ip, datos={"ws_id": ws_id})
    if alerta and alerta.get("ciudad") == "(manual)":
        quitar_alerta_clima(ws_id, quien="ADMIN", ip=ip)
    return f"[CLIMA] {ws_id} vuelve al clima real de WM_W."


# Datos de los riegos en marcha para pintarlos en los paneles
def obtener_telemetria():
    with lock_riegos:
        return {ws: {k: v for k, v in d.items() if k not in ("sol", "ultimo")}
                for ws, d in activos.items()}


# ============================================================
#  PANEL DE LA TERMINAL Y CONSOLA DE ADMINISTRACIÓN
# ============================================================

# Construye el texto del panel. Se vuelve a pintar cada segundo
def construir_panel():
    estaciones_bd = get_estaciones()
    telemetria_viva = obtener_telemetria()

    lineas = []
    lineas.append("=================================================================================================================")
    lineas.append(f" {BOLD}WM_CENTRAL - PANEL DE CONTROL Y MONITORIZACIÓN EN TIEMPO REAL{RESET}")
    lineas.append(f" Última actualización: {time.strftime('%Y-%m-%d %H:%M:%S')}")
    lineas.append("=================================================================================================================")
    lineas.append(f"{'ID':<10} | {'UBICACIÓN':<22} | {'ESTADO':<30} | {'CAUDAL (l/min)':<14} | {'VOLUMEN (l)':<12} | {'OPERARIO':<15}")
    lineas.append("-----------------------------------------------------------------------------------------------------------------")

    if not estaciones_bd:
        lineas.append("  No hay estaciones registradas en la base de datos.")
    else:
        for est in estaciones_bd:
            ws_id, ubicacion, estado = est[0], est[1], est[2]

            # El caudal, el volumen y el operario solo se enseñan mientras riega
            tele = telemetria_viva.get(ws_id, {})
            caudal = tele.get("caudal", 0.0) if estado == "REGANDO" else 0.0
            volumen = tele.get("volumen", 0.0) if estado == "REGANDO" else 0.0
            operario = tele.get("op_id", "-") if (estado == "REGANDO" and tele) else "-"

            estado_fmt = colorear_estado(estado)
            lineas.append(f"{ws_id:<10} | {ubicacion:<22} | {estado_fmt:<40} | {caudal:>10.2f}     | {volumen:>8.2f}     | {operario:<15}")

    lineas.append("=================================================================================================================")
    lineas.append(f" LEYENDA: {COLOR_VERDE}● Disponible{RESET}  {COLOR_VERDE}● Regando{RESET}  {COLOR_ROJO}● Averiada/Fuga{RESET}  {COLOR_NARANJA}● Fuera de Servicio{RESET}  {COLOR_GRIS}● Desconectada{RESET}")
    lineas.append("=================================================================================================================")
    lineas.append(" COMANDOS: regar <ID|all> <seg>  |  parar <ID|all>  |  bloquear <ID|all>  |  activar <ID|all>  |  revocar <ID>")
    lineas.append("           alta-ws <ID> <ubicación>  |  alta-fo <ID> <nombre>")
    return "\n".join(lineas)


# Formato válido de un ID: letras mayúsculas, números, guion y guion bajo (máx. 20)
ID_VALIDO = re.compile(r"^[A-Z0-9_-]{1,20}$")


# Alta de una estación. La ubicación tiene que ser exactamente la misma que
# luego se le pase al monitor, si no Central lo rechazará. No puede llevar
# '#' porque es el separador de la trama REG#id#ubicacion
def admin_alta_estacion(ws_id: str, ubicacion: str) -> str:
    ws_id = ws_id.strip().upper()
    ubicacion = ubicacion.strip().strip('"').strip("'").strip()
    if not ID_VALIDO.match(ws_id) or ws_id == "ALL":
        return "[ADMIN] ID de estación no válido (letras, números, - o _; máx. 20)."
    if not ubicacion or len(ubicacion) > 50 or "#" in ubicacion:
        return "[ADMIN] Ubicación no válida (1-50 caracteres y sin '#')."
    resultado = alta_estacion(ws_id, ubicacion)
    return f"[ADMIN] Estación {ws_id} ({ubicacion}) {resultado}. Arranca su Monitor con esa misma ubicación."


# Alta de un operario. CENTRAL y MANUAL-... no se permiten porque son los
# op_id que usamos para los riegos de Central y los manuales de la estación
def admin_alta_operario(op_id: str, nombre: str) -> str:
    op_id = op_id.strip().upper()
    nombre = nombre.strip().strip('"').strip("'").strip()
    if not ID_VALIDO.match(op_id) or op_id == "CENTRAL" or op_id.startswith("MANUAL-"):
        return "[ADMIN] ID de operario no válido (letras, números, - o _; máx. 20)."
    if not nombre or len(nombre) > 50:
        return "[ADMIN] Nombre no válido (1-50 caracteres)."
    resultado = alta_operario(op_id, nombre)
    return f"[ADMIN] Operario {op_id} ({nombre}) {resultado}."


# Interpreta un comando escrito en la consola (o enviado desde la web) y
# llama a la función que toque. El resultado se pasa a publicar_mensaje
def ejecutar_comando_admin(command: str, publicar_mensaje):
    try:
        partes = command.split()
        if not partes:
            return

        accion = partes[0].lower()
        if accion == "regar":
            if len(partes) != 3:
                publicar_mensaje("[ADMIN] Uso: regar <WS_ID|all> <segundos>")
                return
            admin_forzar_riego(partes[1].upper(), int(partes[2]), publicar_mensaje)
        elif accion == "bloquear" and len(partes) == 2:
            publicar_mensaje(admin_bloquear_estacion(partes[1].upper()))
        elif accion == "activar" and len(partes) == 2:
            publicar_mensaje(admin_activar_estacion(partes[1].upper()))
        elif accion == "revocar" and len(partes) == 2:
            publicar_mensaje(revocar_clave(partes[1].upper()))
        elif accion == "parar" and len(partes) == 2:
            publicar_mensaje(admin_parar_riego(partes[1].upper()))
        elif accion == "alta-ws" and len(partes) >= 3:
            # La ubicación puede tener espacios ("Parque Norte"), por eso juntamos el resto
            publicar_mensaje(admin_alta_estacion(partes[1], " ".join(partes[2:])))
        elif accion == "alta-fo" and len(partes) >= 3:
            publicar_mensaje(admin_alta_operario(partes[1], " ".join(partes[2:])))
        else:
            publicar_mensaje(
                "[ADMIN] Uso: regar <WS_ID|all> <segundos>, "
                "bloquear <WS_ID|all>, activar <WS_ID|all>, parar <WS_ID|all>, revocar <WS_ID>, "
                "alta-ws <WS_ID> <ubicación>, alta-fo <FO_ID> <nombre>"
            )
    except Exception as exc:
        publicar_mensaje(f"[ADMIN ERROR] {exc}")
        auditar_error("ejecutar_comando_admin", exc, datos={"comando": command})


# Panel de la terminal (solo cuando Central se lanza en una terminal, en local).
# Está hecho con prompt_toolkit: arriba el panel, que se repinta cada segundo,
# una línea con la respuesta al último comando y abajo donde se escribe
def ejecutar_consola_admin():
    # El panel tiene que dibujarse directamente en la terminal. Si no, todo
    # lo que dibuja acabaría también en los mensajes del panel web
    terminal_real = sys.stdout.destino if isinstance(sys.stdout, SalidaConRegistro) else sys.stdout
    sys.stdout = terminal_real
    entrada = TextArea(height=1, prompt="> ", multiline=False)
    atajos = KeyBindings()
    mensaje_admin = [" "]           # respuesta al último comando
    lock_mensaje = threading.Lock()
    app_ref = [None]

    def publicar_mensaje(mensaje):
        with lock_mensaje:
            mensaje_admin[0] = mensaje
        if app_ref[0] is not None:
            app_ref[0].invalidate()   # repintar ya, sin esperar al siguiente segundo

    def leer_mensaje():
        with lock_mensaje:
            return mensaje_admin[0]

    @atajos.add("c-c")
    def salir(event):
        event.app.exit()

    # Al pulsar Enter, el comando se ejecuta en otro hilo para que el panel no se congele
    @atajos.add("enter")
    def enviar_comando(_event):
        command = entrada.text.strip()
        entrada.text = ""
        if command:
            publicar_mensaje("[ADMIN] Procesando comando...")
            threading.Thread(
                target=ejecutar_comando_admin,
                args=(command, publicar_mensaje),
                daemon=True,
            ).start()

    panel = Window(
        content=FormattedTextControl(lambda: ANSI(construir_panel())),
        height=Dimension(weight=1),
        wrap_lines=False,
    )
    estado_admin = Window(
        content=FormattedTextControl(leer_mensaje),
        height=1,
        wrap_lines=False,
    )
    app = Application(
        layout=Layout(HSplit([panel, estado_admin, entrada]), focused_element=entrada),
        key_bindings=atajos,
        full_screen=True,
        refresh_interval=1.0,
    )
    app_ref[0] = app

    try:
        with patch_stdout():
            # patch_stdout cambia sys.stdout. Lo envolvemos otra vez para que los
            # mensajes sigan llegando al panel web mientras la consola está abierta
            sys.stdout = SalidaConRegistro(sys.stdout)
            app.run()
    finally:
        sys.stdout = SalidaConRegistro(terminal_real)


# ============================================================
#  PANEL WEB
#  En Railway no hay terminal, así que Central también sirve una página web.
#  La página pide el estado cada segundo a /api/estado y manda los botones
#  a /api/comando, que usa las mismas funciones que la consola.
#  Si existe la variable WM_PANEL_PASSWORD, la página pide contraseña.
# ============================================================

# Últimos mensajes de la aplicación, para enseñarlos en la web
lock_log = threading.Lock()
log_mensajes = collections.deque(maxlen=60)   # deque con maxlen: al llegar a 60 se van borrando los más viejos


# Sustituye a sys.stdout. Cada print de cualquier hilo se sigue escribiendo
# donde iba (terminal o logs de Railway) y además se guarda en log_mensajes
# para que la web lo pueda enseñar
class SalidaConRegistro:
    def __init__(self, destino):
        self.destino = destino
        self.pendiente = ""   # trozo de línea que todavía no ha terminado en "\n"

    def write(self, texto):
        try:
            self.destino.write(texto)
        except Exception:
            pass
        self.pendiente += texto
        while "\n" in self.pendiente:
            linea, self.pendiente = self.pendiente.split("\n", 1)
            linea = linea.strip()
            if linea and not linea.startswith(("=====", "-----")):   # las líneas de adorno no
                with lock_log:
                    log_mensajes.append(f"[{time.strftime('%H:%M:%S')}] {linea}")
        return len(texto)

    def flush(self):
        try:
            self.destino.flush()
        except Exception:
            pass

    def isatty(self):
        try:
            return self.destino.isatty()
        except Exception:
            return False

    # Cualquier otra cosa que se le pida (encoding, fileno...) la da el stdout real
    def __getattr__(self, nombre):
        return getattr(self.destino, nombre)


# Lo que devuelve /api/estado: estaciones con su telemetría y los últimos mensajes
def estado_para_web():
    telemetria = obtener_telemetria()
    litros_totales = get_litros_totales()
    registradas = get_registradas()
    estaciones = []
    for ws_id, ubicacion, estado in get_estaciones():
        tele = telemetria.get(ws_id, {}) if estado == "REGANDO" else {}
        estaciones.append({
            "id": ws_id, "ubicacion": ubicacion, "estado": estado,
            "caudal": round(float(tele.get("caudal") or 0.0), 2),
            "volumen": round(float(tele.get("volumen") or 0.0), 2),
            "operario": tele.get("op_id") or "-",
            "litros_totales": round(float(litros_totales.get(ws_id) or 0.0), 2),
            "registrada": ws_id in registradas,
            "clave": estado_clave(ws_id),
        })
    with lock_log:
        mensajes = list(log_mensajes)[-25:]
    return {"hora": time.strftime("%Y-%m-%d %H:%M:%S"),
            "kafka": producer is not None,
            "estaciones": estaciones, "mensajes": mensajes}


# Convierte el botón que se ha pulsado en la web en un comando de la consola
# y devuelve la respuesta para enseñarla en la página
def ejecutar_comando_web(datos):
    accion = str(datos.get("accion", "")).lower()
    if accion == "alta-ws":
        respuesta = admin_alta_estacion(str(datos.get("id", "")), str(datos.get("texto", "")))
        print(f"[WEB] {respuesta}")
        return [respuesta]
    if accion == "alta-fo":
        respuesta = admin_alta_operario(str(datos.get("id", "")), str(datos.get("texto", "")))
        print(f"[WEB] {respuesta}")
        return [respuesta]
    ws_id = str(datos.get("ws_id", "")).strip().upper() or "ALL"
    if accion not in ("regar", "bloquear", "activar", "parar", "revocar"):
        return ["[ADMIN] Acción no válida."]
    if ws_id != "ALL" and get_estado_estacion(ws_id) is None:
        return [f"[ADMIN] La estación {ws_id} no existe."]
    comando = f"{accion} {ws_id}"
    if accion == "regar":
        try:
            segundos = int(datos.get("segundos", 20))
        except (TypeError, ValueError):
            return ["[ADMIN] Los segundos deben ser un número."]
        if not 1 <= segundos <= 3600:
            return ["[ADMIN] Los segundos deben estar entre 1 y 3600."]
        comando += f" {segundos}"
    respuestas = []
    ejecutar_comando_admin(comando, respuestas.append)
    for r in respuestas:
        print(f"[WEB] {r}")
    return respuestas or [f"[ADMIN] Comando '{comando}' ejecutado."]


# Página del panel web (HTML, CSS y JavaScript). Es un texto que el servidor
# le manda al navegador tal cual
PAGINA_PANEL = r"""<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>WaterManagement · Central</title>
<style>
  :root { --fondo:#0b1418; --panel:#11202a; --borde:#1f3542; --texto:#d7e6ec; --suave:#7f99a6;
          --verde:#34c77b; --rojo:#ef5350; --naranja:#f39c35; --gris:#7d8b93; --acento:#4fb3d9; }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--fondo); color:var(--texto);
         font-family:"Segoe UI",system-ui,-apple-system,sans-serif; }
  header { display:flex; flex-wrap:wrap; gap:12px; align-items:center; justify-content:space-between;
           padding:16px 22px; border-bottom:1px solid var(--borde); }
  .marca small { display:block; color:var(--suave); font-size:11px; letter-spacing:2px; }
  .marca b { font-size:20px; } .marca span { color:var(--suave); font-weight:400; }
  .resumen { display:flex; flex-wrap:wrap; gap:8px; }
  .chip { padding:4px 11px; border-radius:999px; border:1px solid var(--borde); font-size:13px; }
  .chip i { display:inline-block; width:9px; height:9px; border-radius:50%; margin-right:6px; }
  main { display:grid; grid-template-columns:minmax(0,1fr) 360px; gap:18px; padding:18px 22px; }
  @media (max-width:900px){ main { grid-template-columns:1fr; } }
  .caja { background:var(--panel); border:1px solid var(--borde); border-radius:12px; padding:14px; }
  .caja h2 { margin:0 0 12px; font-size:12px; letter-spacing:2px; color:var(--suave); font-weight:600; }
  .estaciones { display:grid; grid-template-columns:repeat(auto-fill,minmax(250px,1fr)); gap:12px; }
  .ws { border:1px solid var(--borde); border-left:6px solid var(--gris); border-radius:10px;
        padding:12px; background:#0e1b23; }
  .ws .cab { display:flex; justify-content:space-between; align-items:baseline; }
  .ws .id { font-weight:700; font-size:16px; } .ws .ubi { color:var(--suave); font-size:13px; }
  .estado { display:inline-block; margin:8px 0; padding:3px 10px; border-radius:6px; font-weight:700;
            font-size:12px; letter-spacing:1px; color:#0b1418; background:var(--gris); }
  .datos { display:grid; grid-template-columns:repeat(2,1fr); gap:6px; font-size:12px; color:var(--suave); }
  .datos b { display:block; color:var(--texto); font-size:15px; }
  .acciones { display:flex; flex-wrap:wrap; gap:6px; margin-top:10px; align-items:center; }
  button { cursor:pointer; border:1px solid var(--borde); background:#16303d; color:var(--texto);
           border-radius:7px; padding:6px 10px; font-size:13px; }
  button:hover { border-color:var(--acento); } button:disabled { opacity:.4; cursor:not-allowed; }
  button.regar { border-color:#246b48; } button.bloquear { border-color:#7a4d1d; } button.activar { border-color:#246b48; } button.parar { border-color:#2b5d7a; } button.revocar { border-color:#7a2b4f; }
  input[type=text] { background:#0b1418; color:var(--texto); border:1px solid var(--borde);
                     border-radius:7px; padding:6px; font-size:13px; max-width:100%; }
  input[type=number] { width:62px; background:#0b1418; color:var(--texto); border:1px solid var(--borde);
                       border-radius:7px; padding:6px; font-size:13px; }
  .DISPONIBLE { border-left-color:var(--verde); } .DISPONIBLE .estado { background:var(--verde); }
  .REGANDO { border-left-color:var(--verde); } .REGANDO .estado { background:var(--verde); animation:parpadeo 1s steps(2,start) infinite; }
  .REGANDO { box-shadow:0 0 0 1px rgba(52,199,123,.35); }
  .AVERIADA { border-left-color:var(--rojo); } .AVERIADA .estado { background:var(--rojo); }
  .FUERA { border-left-color:var(--naranja); } .FUERA .estado { background:var(--naranja); }
  .DESCONECTADA .estado { background:var(--gris); }
  @keyframes parpadeo { to { opacity:.25; } }
  .todas { display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin-bottom:12px; }
  #mensajes { font-family:ui-monospace,Menlo,Consolas,monospace; font-size:12px; line-height:1.5;
              max-height:60vh; overflow-y:auto; white-space:pre-wrap; word-break:break-word; }
  #mensajes div { border-bottom:1px solid #15262f; padding:2px 0; }
  .alerta { color:#ff8a80; } .ok { color:#8ee0b0; } .admin { color:#9fd3ea; }
  #respuesta { min-height:20px; font-size:13px; color:#9fd3ea; margin-bottom:10px; }
  footer { padding:0 22px 18px; color:var(--suave); font-size:12px; }
  .desconexion { color:var(--rojo) !important; font-weight:700; }

  /* ---- Registro de eventos (auditoría) ---- */
  #caja-eventos { margin:0 22px 18px; }
  .filtros { display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin-bottom:10px; font-size:13px; }
  .filtros select, .filtros input { background:#0b1418; color:var(--texto); border:1px solid var(--borde);
                                    border-radius:7px; padding:6px; font-size:13px; }
  .filtros .hueco { flex:1; }
  .contador { color:var(--suave); font-size:13px; }
  .contador b { color:var(--texto); }
  button.pausado { border-color:var(--naranja); color:var(--naranja); }
  .tabla-eventos { max-height:420px; overflow-y:auto; border:1px solid var(--borde); border-radius:8px; }
  .tabla-eventos table { width:100%; border-collapse:collapse; font-size:13px; }
  .tabla-eventos th { position:sticky; top:0; background:#0e1b23; color:var(--suave); font-weight:600;
                      text-align:left; padding:7px 8px; font-size:11px; letter-spacing:1px; z-index:1; }
  .tabla-eventos td { padding:6px 8px; border-top:1px solid #15262f; vertical-align:top; }
  .tabla-eventos tr.fila { cursor:pointer; } .tabla-eventos tr.fila:hover { background:#14262f; }
  .tabla-eventos .seq, .tabla-eventos .hora, .tabla-eventos .ip { font-family:ui-monospace,Menlo,Consolas,monospace;
                                                                   color:var(--suave); white-space:nowrap; }
  .tabla-eventos .quien { font-weight:600; white-space:nowrap; }
  .nivel { display:inline-block; padding:1px 8px; border-radius:5px; font-size:11px; font-weight:700;
           letter-spacing:1px; color:#0b1418; }
  .n-INFO { background:var(--acento); } .n-AVISO { background:var(--naranja); } .n-ERROR { background:var(--rojo); }
  tr.e-AVISO { background:rgba(243,156,53,.06); } tr.e-ERROR { background:rgba(239,83,80,.10); }
  .tipo { font-family:ui-monospace,Menlo,Consolas,monospace; font-size:12px; white-space:nowrap; }
  tr.detalle td { background:#0b1418; color:var(--suave); font-family:ui-monospace,Menlo,Consolas,monospace;
                  font-size:12px; white-space:pre-wrap; }
  tr.nuevo { animation:resalta 2.5s ease-out; }
  @keyframes resalta { from { background:rgba(79,179,217,.35); } to { background:transparent; } }
  .vacio { padding:18px; text-align:center; color:var(--suave); }
  .noreg { margin-top:6px; font-size:11px; letter-spacing:1px; color:var(--naranja); font-weight:700; }
</style>
</head>
<body>
<header>
  <div class="marca"><small>SAMPLE CITY · PARKS &amp; GARDENS NETWORK</small>
    <b>WaterManagement <span>· Panel de control de Central</span></b></div>
  <div class="resumen" id="resumen"></div>
</header>
<main>
  <section class="caja">
    <h2>ESTACIONES DE RIEGO</h2>
    <div class="todas">
      <span>Todas las estaciones:</span>
      <input type="number" id="seg-all" min="1" max="3600" value="20" title="segundos">
      <button class="regar" onclick="orden('regar','ALL','seg-all')">💧 Regar todas</button>
      <button class="bloquear" onclick="orden('bloquear','ALL')">⛔ Bloquear todas</button>
      <button class="activar" onclick="orden('activar','ALL')">✅ Activar todas</button>
      <button class="parar" onclick="orden('parar','ALL')">⏹ Parar todas</button>
    </div>
    <div id="respuesta"></div>
    <div class="estaciones" id="estaciones"></div>
    <h2 style="margin-top:18px">DAR DE ALTA</h2>
    <div class="todas">
      <span>Estación:</span>
      <input type="text" id="alta-ws-id" placeholder="WS-05" size="8">
      <input type="text" id="alta-ws-texto" placeholder="Ubicación (ej. Parque Norte)" size="24">
      <button onclick="alta('alta-ws','alta-ws-id','alta-ws-texto')">➕ Alta estación</button>
    </div>
    <div class="todas">
      <span>Operario:</span>
      <input type="text" id="alta-fo-id" placeholder="FO-03" size="8">
      <input type="text" id="alta-fo-texto" placeholder="Nombre" size="24">
      <button onclick="alta('alta-fo','alta-fo-id','alta-fo-texto')">➕ Alta operario</button>
    </div>
  </section>
  <aside class="caja">
    <h2>MENSAJES DE LA APLICACIÓN</h2>
    <div id="mensajes"></div>
  </aside>
</main>
<section class="caja" id="caja-eventos">
  <h2>REGISTRO DE EVENTOS (AUDITORÍA)</h2>
  <div class="filtros">
    <select id="f-nivel" onchange="pintarEventos()">
      <option value="">Todos los niveles</option><option>INFO</option><option>AVISO</option><option>ERROR</option>
    </select>
    <select id="f-quien" onchange="pintarEventos()"><option value="">Todos (quién)</option></select>
    <select id="f-tipo" onchange="pintarEventos()"><option value="">Todos los tipos</option></select>
    <input type="text" id="f-texto" placeholder="Buscar en el texto…" oninput="pintarEventos()" size="22">
    <span class="hueco"></span>
    <span class="contador" id="contador-eventos"></span>
    <button id="btn-pausa" onclick="alternarPausa()">⏸ Pausar</button>
  </div>
  <div class="tabla-eventos">
    <table>
      <thead><tr><th>#</th><th>HORA</th><th>NIVEL</th><th>TIPO</th><th>QUIÉN</th><th>IP</th><th>QUÉ HA PASADO</th></tr></thead>
      <tbody id="eventos"></tbody>
    </table>
  </div>
</section>
<footer id="pie">Conectando con Central…</footer>
<script>
const COLORES = {DISPONIBLE:"var(--verde)", REGANDO:"var(--verde)", AVERIADA:"var(--rojo)",
                 "FUERA DE SERVICIO":"var(--naranja)", DESCONECTADA:"var(--gris)"};
const TEXTO = {DISPONIBLE:"DISPONIBLE", REGANDO:"REGANDO", AVERIADA:"AVERIADA / FUGA",
               "FUERA DE SERVICIO":"FUERA DE SERVICIO", DESCONECTADA:"DESCONECTADA"};
const segundos = {};   // conserva lo que el usuario escribe en cada estación entre refrescos

function clase(estado){ return estado === "FUERA DE SERVICIO" ? "FUERA" : estado; }

// Fecha y hora de Madrid (en Railway el servidor está en UTC)
const FORMATO_MADRID = new Intl.DateTimeFormat("es-ES", { timeZone: "Europe/Madrid",
  day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
const horaMadrid = f => { const d = new Date(f); return (!f || isNaN(d)) ? (f || "—") : FORMATO_MADRID.format(d); };

function el(tag, attrs = {}, hijos = []) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "text") e.textContent = v; else if (k.startsWith("on")) e[k] = v; else e.setAttribute(k, v);
  }
  hijos.forEach(h => e.appendChild(h));
  return e;
}

function pintar(datos) {
  // Resumen por estado
  const cuenta = {};
  datos.estaciones.forEach(s => cuenta[s.estado] = (cuenta[s.estado] || 0) + 1);
  const resumen = document.getElementById("resumen"); resumen.replaceChildren();
  Object.keys(TEXTO).forEach(est => {
    const chip = el("span", {class:"chip"}, [el("i", {style:`background:${COLORES[est]}`})]);
    chip.appendChild(document.createTextNode(`${cuenta[est] || 0} ${TEXTO[est].toLowerCase()}`));
    resumen.appendChild(chip);
  });

  // Tarjetas de estaciones
  const cont = document.getElementById("estaciones");
  const enfocado = document.activeElement && document.activeElement.id;
  cont.replaceChildren();
  datos.estaciones.forEach(s => {
    const idSeg = "seg-" + s.id;
    const regando = s.estado === "REGANDO";
    const input = el("input", {type:"number", id:idSeg, min:"1", max:"3600", title:"segundos"});
    input.value = segundos[s.id] || 20;
    input.oninput = () => segundos[s.id] = input.value;
    const tarjeta = el("div", {class:"ws " + clase(s.estado)}, [
      el("div", {class:"cab"}, [el("span", {class:"id", text:s.id}), el("span", {class:"ubi", text:s.ubicacion})]),
      s.registrada ? el("span") : el("div", {class:"noreg", text:"NO REGISTRADA (dada de baja en el Registry)"}),
      s.clave === "REVOCADA" ? el("div", {class:"noreg", text:"CLAVE REVOCADA: el Monitor tiene que volver a autenticarse"})
        : s.clave === "INCORRECTA" ? el("div", {class:"noreg", text:"CLAVE INCORRECTA: no se entiende lo que manda"}) : el("span"),
      el("span", {class:"estado", text:TEXTO[s.estado] || s.estado}),
      el("div", {class:"datos"}, [
        el("div", {}, [document.createTextNode("Caudal"), el("b", {text: s.caudal.toFixed(2) + " l/min"})]),
        el("div", {}, [document.createTextNode("Volumen"), el("b", {text: s.volumen.toFixed(2) + " l"})]),
        el("div", {}, [document.createTextNode("Operario"), el("b", {text: s.operario})]),
        el("div", {}, [document.createTextNode("Total regado"), el("b", {text: s.litros_totales.toFixed(2) + " l"})]),
      ]),
      el("div", {class:"acciones"}, [
        input,
        el("button", {class:"regar", onclick: () => orden("regar", s.id, idSeg)}, [document.createTextNode("💧 Regar")]),
        el("button", {class:"bloquear", onclick: () => orden("bloquear", s.id)}, [document.createTextNode("⛔ Bloquear")]),
        el("button", {class:"activar", onclick: () => orden("activar", s.id)}, [document.createTextNode("✅ Activar")]),
        el("button", {class:"parar", onclick: () => orden("parar", s.id)}, [document.createTextNode("⏹ Parar")]),
        el("button", {class:"revocar", onclick: () => orden("revocar", s.id)}, [document.createTextNode("🔑 Revocar clave")]),
      ]),
    ]);
    cont.appendChild(tarjeta);
  });
  if (enfocado && document.getElementById(enfocado)) document.getElementById(enfocado).focus();

  // Mensajes (los más recientes arriba)
  const caja = document.getElementById("mensajes"); caja.replaceChildren();
  datos.mensajes.slice().reverse().forEach(m => {
    let c = "";
    if (/ALERTA|DENEGADO|desconectad|Error|✖/i.test(m)) c = "alerta";
    else if (/autenticada|resuelta|AUTORIZADO|REGANDO/i.test(m)) c = "ok";
    else if (/ADMIN|WEB/.test(m)) c = "admin";
    caja.appendChild(el("div", {class:c, text:m}));
  });

  document.getElementById("pie").className = "";
  document.getElementById("pie").textContent =
    `Última actualización: ${datos.hora} · Kafka: ${datos.kafka ? "conectado" : "NO disponible"} · se refresca cada segundo`;
}

async function refrescar() {
  try {
    const r = await fetch("/api/estado", {cache:"no-store"});
    if (!r.ok) throw new Error(r.status);
    pintar(await r.json());
  } catch (e) {
    const pie = document.getElementById("pie");
    pie.className = "desconexion";
    pie.textContent = "✖ Sin conexión con WM_Central. Reintentando…";
  }
}

async function orden(accion, ws_id, idSegundos) {
  const cuerpo = {accion, ws_id};
  if (idSegundos) cuerpo.segundos = Number(document.getElementById(idSegundos).value || 20);
  const resp = document.getElementById("respuesta");
  resp.textContent = `Enviando '${accion}' a ${ws_id === "ALL" ? "todas" : ws_id}…`;
  try {
    const r = await fetch("/api/comando", {method:"POST", headers:{"Content-Type":"application/json"},
                                           body: JSON.stringify(cuerpo)});
    const datos = await r.json();
    resp.textContent = (datos.mensajes || []).join("  ·  ");
  } catch (e) {
    resp.textContent = "✖ No se pudo enviar la orden a Central.";
  }
  refrescar();
}

async function alta(accion, idCampo, idTexto) {
  const cuerpo = {accion, id: document.getElementById(idCampo).value,
                  texto: document.getElementById(idTexto).value};
  const resp = document.getElementById("respuesta");
  try {
    const r = await fetch("/api/comando", {method:"POST", headers:{"Content-Type":"application/json"},
                                           body: JSON.stringify(cuerpo)});
    const datos = await r.json();
    resp.textContent = (datos.mensajes || []).join("  ·  ");
    if (/creada|creado|actualizada|actualizado/.test(resp.textContent)) {
      document.getElementById(idCampo).value = ""; document.getElementById(idTexto).value = "";
    }
  } catch (e) {
    resp.textContent = "✖ No se pudo enviar el alta a Central.";
  }
  refrescar();
}

// ------------------------------------------------------------
//  REGISTRO DE EVENTOS
//  Cada segundo pide a /api/eventos solo los eventos nuevos (los que
//  tienen seq mayor que el último que tenemos) y los guarda aquí.
//  Con "Pausar" se siguen recibiendo pero no se pinta la tabla, para
//  poder leer tranquilamente; al reanudar aparecen todos de golpe.
// ------------------------------------------------------------
const eventos = [];            // todos los recibidos, del más viejo al más nuevo (máximo 500)
let ultimoSeq = 0;             // seq del último evento recibido
let pausado = false;
let sinVer = 0;                // eventos que han llegado mientras estaba en pausa
const recienLlegados = new Set();   // seq de los que hay que resaltar al pintarlos
const abiertos = new Set();         // seq de las filas con el detalle desplegado

async function refrescarEventos() {
  try {
    const r = await fetch(`/api/eventos?desde=${ultimoSeq}`, {cache:"no-store"});
    if (!r.ok) return;
    const datos = await r.json();
    // Si el último seq de la Central es menor que el nuestro, es que se ha
    // borrado el log: empezamos de cero
    if (datos.ultimo < ultimoSeq) { eventos.length = 0; ultimoSeq = 0; return; }
    if (!datos.eventos.length) return;
    datos.eventos.forEach(e => { eventos.push(e); recienLlegados.add(e.seq); });
    ultimoSeq = datos.eventos[datos.eventos.length - 1].seq;
    while (eventos.length > 500) eventos.shift();
    if (pausado) { sinVer += datos.eventos.length; botonPausa(); }
    else pintarEventos();
  } catch (e) { /* sin conexión: ya lo avisa el pie de página */ }
}

function alternarPausa() {
  pausado = !pausado;
  sinVer = 0;
  botonPausa();
  if (!pausado) pintarEventos();
}

function botonPausa() {
  const b = document.getElementById("btn-pausa");
  b.className = pausado ? "pausado" : "";
  b.textContent = pausado ? `▶ Reanudar${sinVer ? ` (${sinVer} nuevos)` : ""}` : "⏸ Pausar";
}

// Rellena un desplegable con los valores que van apareciendo, sin perder lo elegido
function rellenarFiltro(id, valores, textoTodos) {
  const sel = document.getElementById(id);
  const elegido = sel.value;
  const lista = [...new Set(valores)].sort();
  if (sel.options.length - 1 === lista.length) return;   // no ha cambiado nada
  sel.replaceChildren(el("option", {value:"", text:textoTodos}));
  lista.forEach(v => sel.appendChild(el("option", {value:v, text:v})));
  sel.value = elegido;
}

function pintarEventos() {
  rellenarFiltro("f-quien", eventos.map(e => e.quien), "Todos (quién)");
  rellenarFiltro("f-tipo", eventos.map(e => e.tipo), "Todos los tipos");
  const nivel = document.getElementById("f-nivel").value;
  const quien = document.getElementById("f-quien").value;
  const tipo = document.getElementById("f-tipo").value;
  const texto = document.getElementById("f-texto").value.toLowerCase();

  const visibles = eventos.filter(e =>
    (!nivel || e.nivel === nivel) && (!quien || e.quien === quien) && (!tipo || e.tipo === tipo) &&
    (!texto || e.texto.toLowerCase().includes(texto)));

  const avisos = eventos.filter(e => e.nivel === "AVISO").length;
  const errores = eventos.filter(e => e.nivel === "ERROR").length;
  document.getElementById("contador-eventos").replaceChildren(
    el("b", {text: visibles.length}), document.createTextNode(` de ${eventos.length} eventos · `),
    el("b", {text: avisos}), document.createTextNode(" avisos · "),
    el("b", {text: errores}), document.createTextNode(" errores"));

  const cuerpo = document.getElementById("eventos");
  cuerpo.replaceChildren();
  if (!visibles.length) {
    cuerpo.appendChild(el("tr", {}, [el("td", {colspan:"7", class:"vacio",
      text: eventos.length ? "Ningún evento coincide con los filtros." : "Todavía no hay eventos."})]));
  }
  // Los más recientes arriba
  visibles.slice().reverse().forEach(e => {
    const fila = el("tr", {class:`fila e-${e.nivel}` + (recienLlegados.has(e.seq) ? " nuevo" : ""),
                           title:"Pulsa para ver los detalles"}, [
      el("td", {class:"seq", text:e.seq}),
      el("td", {class:"hora", text:horaMadrid(e.fecha), title:e.fecha}),
      el("td", {}, [el("span", {class:`nivel n-${e.nivel}`, text:e.nivel})]),
      el("td", {class:"tipo", text:e.tipo}),
      el("td", {class:"quien", text:e.quien}),
      el("td", {class:"ip", text:e.ip}),
      el("td", {text:e.texto}),
    ]);
    fila.onclick = () => { abiertos.has(e.seq) ? abiertos.delete(e.seq) : abiertos.add(e.seq); pintarEventos(); };
    cuerpo.appendChild(fila);
    if (abiertos.has(e.seq)) {
      cuerpo.appendChild(el("tr", {class:"detalle"}, [el("td", {colspan:"7",
        text:`Fecha: ${e.fecha}\nDatos: ${JSON.stringify(e.datos, null, 2)}`})]));
    }
  });
  recienLlegados.clear();
}

refrescar();
refrescarEventos();
setInterval(refrescar, 1000);
setInterval(refrescarEventos, 1000);
</script>
</body>
</html>
"""


# ============================================================
#  API_CENTRAL
#  API REST para el Front y para WM_W. Va en el mismo servidor web que el
#  panel (mismo hilo y mismo puerto), así en Railway no hace falta otro puerto.
#    GET    /estaciones          todas las estaciones
#    GET    /estaciones/{id}     una estación (404 si no existe)
#    GET    /operarios           operarios, si están conectados, su IP y sus riegos
#    GET    /riegos              riegos en curso
#    GET    /eventos?desde=N     eventos de la auditoría con seq mayor que N
#    GET    /clima               clima, alertas, temperaturas manuales y wm_w_disponible
#    POST   /estaciones/{id}/riego    body {"segundos": 20} (id ALL = todas)
#    DELETE /estaciones/{id}/riego    parada manual (id ALL = todas)
#    PUT    /estaciones/{id}/estado   body {"accion": "bloquear" o "activar"}
#    DELETE /estaciones/{id}/clave    revocar la clave de la estación
#    PUT    /alertas/{id}             WM_W: body {"motivo": "HELADA" o "LLUVIA", "temperatura", "ciudad"}
#    DELETE /alertas/{id}             WM_W: el clima vuelve a ser bueno
#    PUT    /clima/{id}               WM_W: body {"ciudad", "temperatura", "descripcion"} o {"error"}
#    PUT    /clima/{id}/manual        Front: body {"temperatura": -2}
#    DELETE /clima/{id}/manual        Front: vuelve el clima real de WM_W
# ============================================================

def api_estaciones():
    telemetria = obtener_telemetria()
    litros_totales = get_litros_totales()
    registradas = get_registradas()
    with lock_monitores:
        conectadas = set(monitores_conectados)
    with lock_clima:
        alertas, clima_ws, manual = dict(alertas_clima), dict(clima), dict(clima_manual)
    return [{"id": ws_id, "ubicacion": ubicacion, "estado": estado,
             "registrada": ws_id in registradas, "autenticada": ws_id in conectadas,
             "clave": estado_clave(ws_id),
             "litros_totales": round(float(litros_totales.get(ws_id) or 0.0), 2),
             "riego": telemetria.get(ws_id),
             "alerta": alertas.get(ws_id), "clima": clima_ws.get(ws_id),
             "temperatura_manual": manual.get(ws_id)}
            for ws_id, ubicacion, estado in get_estaciones()]


#ACTIVA, INCORRECTA (llegan mensajes que no se pueden descifrar) o SIN_CLAVE
def estado_clave(ws_id):
    if ws_id in claves_revocadas:
        return "REVOCADA"
    if ws_id in estaciones_clave_mala:
        return "INCORRECTA"
    return "ACTIVA" if obtener_clave_ws(ws_id) else "SIN_CLAVE"


def api_operarios():
    ahora = time.time()
    with lock_riegos:
        riegos_de = {}
        for ws, a in activos.items():
            riegos_de.setdefault(a["op_id"], []).append(ws)
    with lock_operarios:
        vivos = dict(operarios_vivos)
    resultado = []
    for op_id, nombre in get_operarios():
        o = vivos.get(op_id)
        resultado.append({"id": op_id, "nombre": nombre,
                          "conectado": bool(o) and ahora - o["ultimo"] <= TIMEOUT_FO,
                          "ip": o["ip"] if o else None,
                          "riegos": riegos_de.get(op_id, [])})
    return resultado


def api_riegos():
    with lock_riegos:
        return [{"ws_id": ws, "op_id": a["op_id"], "req_id": a["req_id"], "caudal": a["caudal"],
                 "volumen": a["volumen"], "transcurrido": a["transcurrido"]}
                for ws, a in activos.items()]


# Atiende las peticiones del navegador:
#   GET  /             -> la página
#   GET  /api/estado   -> el estado en JSON
#   GET  /api/eventos?desde=N -> los eventos de la auditoría con seq mayor que N
#   /estaciones, /operarios, /riegos, /eventos, /alertas, /clima -> API_Central (ver arriba)
#   POST /api/comando  -> ejecutar un botón
#   POST /eventos      -> eventos del Registry (con X-Token, sin la contraseña del panel)
#   GET /monitores/{id} -> si una estación tiene Monitor conectado (Registry, con X-Token)
class ManejadorPanelWeb(http.server.BaseHTTPRequestHandler):
    def log_message(self, formato, *args):
        pass   # sin esto, cada petición (una por segundo) llenaría los logs

    # Si hay contraseña, el navegador la manda en la cabecera Authorization
    # (codificada en base64). Si no coincide, devolvemos 401 y el navegador la pide
    def _autorizado(self):
        clave = os.environ.get("WM_PANEL_PASSWORD")
        if not clave:
            return True
        cabecera = self.headers.get("Authorization", "")
        if cabecera.startswith("Basic "):
            try:
                _, _, enviada = base64.b64decode(cabecera[6:]).decode("utf-8").partition(":")
                if hmac.compare_digest(enviada, clave):
                    return True
            except Exception:
                pass
        self.send_response(401)
        self.send_header("WWW-Authenticate", 'Basic realm="WM_Central"')
        self.end_headers()
        return False

    def _responder(self, codigo, tipo, cuerpo):
        datos = cuerpo.encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(datos)))
        self.send_header("Cache-Control", "no-store")
        #CORS: el Front está en otra dirección y sin esto el navegador bloquea sus peticiones
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(datos)

    def _json(self, codigo, datos):
        self._responder(codigo, "application/json", json.dumps(datos, ensure_ascii=False, default=str))

    #Antes de un POST, PUT o DELETE desde otra web, el navegador pregunta con
    #OPTIONS si puede. Se contesta sin pedir contraseña
    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.end_headers()

    #Las rutas internas (las usa el Registry, no las personas) llevan la cabecera
    #X-Token = WM_BD_TOKEN en vez de la contraseña del panel
    def _token_interno_ok(self):
        esperado = os.environ.get("WM_BD_TOKEN", "")
        if esperado and hmac.compare_digest(self.headers.get("X-Token", "").encode(), esperado.encode()):
            return True
        self._json(401, {"mensajes": ["X-Token incorrecto"]})
        return False

    #GET /monitores/{id}: ¿tiene esa estación un Monitor conectado? (para el Registry)
    def _get_monitor(self, ws_id):
        if not self._token_interno_ok():
            return
        with lock_monitores:
            conectada = ws_id.upper() in monitores_conectados
        self._json(200, {"id": ws_id.upper(), "conectada": conectada})

    def do_GET(self):
        ruta = urllib.parse.urlparse(self.path).path.rstrip("/")
        if ruta.startswith("/monitores/"):
            return self._get_monitor(ruta[len("/monitores/"):])
        if not self._autorizado():
            return
        if self.path in ("/", "/index.html"):
            self._responder(200, "text/html; charset=utf-8", PAGINA_PANEL)
        elif self.path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
        elif self.path.startswith("/api/estado"):
            self._responder(200, "application/json", json.dumps(estado_para_web()))
        elif self.path.startswith("/api/eventos"):
            # urlparse separa la ruta de lo que va detrás de "?" y parse_qs lo
            # convierte en diccionario: "desde=12" -> {"desde": ["12"]}
            consulta = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                desde = int(consulta.get("desde", ["0"])[0])
            except ValueError:
                desde = 0
            lista = obtener_eventos(desde)
            # "ultimo" sirve a la página para darse cuenta si se ha borrado el log
            ultimo = lista[-1]["seq"] if lista else ultimo_seq_auditoria()
            self._responder(200, "application/json", json.dumps({"eventos": lista, "ultimo": ultimo},
                                                                 ensure_ascii=False, default=str))
        else:
            self._api_get()

    #Rutas GET de API_Central. "/estaciones/WS-01?x=1" -> partes ["estaciones", "WS-01"]
    def _api_get(self):
        url = urllib.parse.urlparse(self.path)
        partes = [p for p in url.path.split("/") if p]
        if partes == ["estaciones"]:
            self._json(200, api_estaciones())
        elif len(partes) == 2 and partes[0] == "estaciones":
            una = [e for e in api_estaciones() if e["id"] == partes[1].upper()]
            if una:
                self._json(200, una[0])
            else:
                self._json(404, {"error": f"La estación {partes[1]} no existe"})
        elif partes == ["operarios"]:
            self._json(200, api_operarios())
        elif partes == ["riegos"]:
            self._json(200, api_riegos())
        elif partes == ["eventos"]:
            try:
                desde = int(urllib.parse.parse_qs(url.query).get("desde", ["0"])[0])
            except ValueError:
                desde = 0
            self._json(200, obtener_eventos(desde))
        elif partes == ["clima"]:
            with lock_clima:
                self._json(200, {"clima": dict(clima), "alertas": dict(alertas_clima),
                                 "manual": dict(clima_manual), "wm_w_disponible": not wm_w_caido})
        else:
            self._responder(404, "text/plain; charset=utf-8", "No encontrado")

    #Lee el body JSON. Si está mal contesta 400 y devuelve None
    def _leer_body(self):
        try:
            longitud = min(int(self.headers.get("Content-Length", 0)), 10_000)   # como mucho leemos 10 KB
            datos = json.loads(self.rfile.read(longitud) or b"{}")
            if isinstance(datos, dict):
                return datos
        except (ValueError, UnicodeDecodeError):
            pass
        self._json(400, {"mensajes": ["El body tiene que ser un objeto JSON"]})
        return None

    #Trocea la ruta y comprueba la estación. Devuelve (partes, ws_id) o
    #(partes, None) si ya ha contestado 404
    def _ruta_api(self, permitir_all=False):
        partes = [p for p in urllib.parse.urlparse(self.path).path.split("/") if p]
        ws_id = partes[1].upper() if len(partes) >= 2 else None
        if ws_id and not (permitir_all and ws_id == "ALL") and get_estado_estacion(ws_id) is None:
            self._json(404, {"mensajes": [f"La estación {ws_id} no existe"]})
            return partes, None
        return partes, ws_id

    #Rutas POST de API_Central: regar
    def _api_post(self):
        partes, ws_id = self._ruta_api(permitir_all=True)
        if not (len(partes) == 3 and partes[0] == "estaciones" and partes[2] == "riego"):
            return self._responder(404, "text/plain; charset=utf-8", "No encontrado")
        if ws_id is None:
            return
        datos = self._leer_body()
        if datos is None:
            return
        try:
            segundos = int(datos.get("segundos", 20))
        except (TypeError, ValueError):
            return self._json(400, {"mensajes": ["segundos tiene que ser un número"]})
        mensajes = []
        admin_forzar_riego(ws_id, segundos, publicar_mensaje=mensajes.append)
        self._json(200, {"mensajes": mensajes})

    #Rutas PUT de API_Central: estado, alertas y clima
    def do_PUT(self):
        if not self._autorizado():
            return
        partes, ws_id = self._ruta_api(permitir_all=True)
        ip = self.client_address[0]
        es = lambda *r: len(partes) == len(r) and all(a == b or b is None for a, b in zip(partes, r))
        if not (es("estaciones", None, "estado") or es("alertas", None) or es("clima", None)
                or es("clima", None, "manual")):
            return self._responder(404, "text/plain; charset=utf-8", "No encontrado")
        if ws_id is None:
            return
        if ws_id == "ALL" and not es("estaciones", None, "estado"):
            return self._json(404, {"mensajes": ["La estación ALL no existe"]})
        datos = self._leer_body()
        if datos is None:
            return
        if es("estaciones", None, "estado"):
            accion = str(datos.get("accion", "")).lower()
            if accion == "bloquear":
                return self._json(200, {"mensajes": [admin_bloquear_estacion(ws_id)]})
            if accion == "activar":
                return self._json(200, {"mensajes": [admin_activar_estacion(ws_id)]})
            return self._json(400, {"mensajes": ["accion tiene que ser bloquear o activar"]})
        if es("clima", None, "manual"):
            try:
                temperatura = float(datos.get("temperatura"))
            except (TypeError, ValueError):
                return self._json(400, {"mensajes": ["temperatura tiene que ser un número"]})
            return self._json(200, {"mensajes": [poner_clima_manual(ws_id, temperatura, ip)]})
        #Lo que manda WM_W se ignora si la estación tiene la temperatura puesta a mano
        if ws_id in clima_manual:
            return self._json(200, {"mensajes": [f"{ws_id} tiene la temperatura puesta a mano: se ignora WM_W"]})
        if es("alertas", None):
            if datos.get("motivo") not in ("HELADA", "LLUVIA"):
                return self._json(400, {"mensajes": ["motivo tiene que ser HELADA o LLUVIA"]})
            return self._json(200, {"mensajes": [poner_alerta_clima(ws_id, datos, ip=ip)]})
        guardar_clima(ws_id, datos, ip)
        self._json(200, {"mensajes": ["ok"]})

    #Rutas DELETE de API_Central: parar riego, quitar alerta, quitar
    #temperatura manual y revocar la clave
    def _api_delete(self):
        partes, ws_id = self._ruta_api(permitir_all=True)
        ip = self.client_address[0]
        rutas = (len(partes) == 3 and partes[0] == "estaciones" and partes[2] in ("riego", "clave")) or \
                (len(partes) == 2 and partes[0] == "alertas") or \
                (len(partes) == 3 and partes[0] == "clima" and partes[2] == "manual")
        if not rutas:
            return self._responder(404, "text/plain; charset=utf-8", "No encontrado")
        if ws_id is None:
            return
        if partes[-1] == "riego":
            return self._json(200, {"mensajes": [admin_parar_riego(ws_id)]})
        if ws_id == "ALL":
            return self._json(404, {"mensajes": ["La estación ALL no existe"]})
        if partes[0] == "alertas":
            if ws_id in clima_manual:
                return self._json(200, {"mensajes": [f"{ws_id} tiene la temperatura puesta a mano: se ignora WM_W"]})
            return self._json(200, {"mensajes": [quitar_alerta_clima(ws_id, ip=ip)]})
        if partes[0] == "clima":
            return self._json(200, {"mensajes": [quitar_clima_manual(ws_id, ip)]})
        self._json(200, {"mensajes": [revocar_clave(ws_id)]})

    #POST /eventos: el Registry (otro programa) manda aquí sus eventos para que
    #salgan en las noticias. Lleva la cabecera X-Token = WM_BD_TOKEN
    def _post_evento(self):
        if not self._token_interno_ok():
            return
        datos = self._leer_body()
        if datos is None:
            return
        nivel = str(datos.get("nivel", "INFO")).upper()
        evento = auditar(str(datos.get("tipo", "EVENTO")), str(datos.get("texto", "")),
                         nivel=nivel if nivel in ("INFO", "AVISO", "ERROR") else "INFO",
                         quien=str(datos.get("quien", "REGISTRY")), ip=str(datos.get("ip", "-")),
                         datos=datos.get("datos") if isinstance(datos.get("datos"), dict) else None)
        #al dar de baja una estación, se echa a su monitor si está conectado
        if evento["tipo"] == "REGISTRO_BAJA":
            expulsar_monitor(evento["quien"].upper())
        self._json(200, {"seq": evento["seq"]})

    def do_POST(self):
        if urllib.parse.urlparse(self.path).path.rstrip("/") == "/eventos":
            return self._post_evento()
        if not self._autorizado():
            return
        if self.path != "/api/comando":
            return self._api_post()
        try:
            longitud = min(int(self.headers.get("Content-Length", 0)), 10_000)   # como mucho leemos 10 KB
            datos = json.loads(self.rfile.read(longitud) or b"{}")
            mensajes = ejecutar_comando_web(datos)
            self._responder(200, "application/json", json.dumps({"mensajes": mensajes}))
        except Exception as e:
            auditar_error("panel web /api/comando", e, quien="WEB", ip=self.client_address[0])
            self._responder(400, "application/json", json.dumps({"mensajes": [f"[ADMIN ERROR] {e}"]}))


    #Rutas DELETE de API_Central
    def do_DELETE(self):
        if not self._autorizado():
            return
        self._api_delete()


# Servidor web. ThreadingHTTPServer atiende cada petición en un hilo distinto
def iniciar_panel_web(puerto):
    servidor = http.server.ThreadingHTTPServer(("0.0.0.0", puerto), ManejadorPanelWeb)
    servidor.daemon_threads = True
    proteccion = "con contraseña" if os.environ.get("WM_PANEL_PASSWORD") else "SIN contraseña"
    print(f"[CENTRAL-WEB] Panel web en http://0.0.0.0:{puerto} ({proteccion})")
    servidor.serve_forever()


# ============================================================
#  PROGRAMA PRINCIPAL
# ============================================================
if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Uso: python3 WM_Central.py <puerto_sockets> <ip_kafka:puerto> [puerto_web]")
        print("Ejemplo: python3 WM_Central.py 8000 localhost:9092 8080")
        sys.exit(1)

    socket_port = int(sys.argv[1])
    kafka_server = sys.argv[2]
    # Puerto web: el tercer argumento, o la variable WM_WEB_PORT, o 8080
    web_port = int(sys.argv[3]) if len(sys.argv) > 3 else int(os.environ.get("WM_WEB_PORT", 8080))

    # A partir de aquí todo lo que se imprima llega también al panel web
    sys.stdout = SalidaConRegistro(sys.stdout)

    print("=" * 50)
    print("      INICIANDO SISTEMA WM_CENTRAL")
    print("=" * 50)

    # Base de datos: todas las estaciones empiezan DESCONECTADAS
    init_db()
    # Par RSA de la Central (central_privada.pem y central_publica.pem en DATA_DIR)
    if claves_central.asegurar_par_central():
        print("[CENTRAL] Par de claves RSA de la Central creado.")
    # La pública se guarda en la base de datos (en WM_BD: PUT /central/publica) para
    # que el Registry la pueda dar en el alta. Se hace en cada arranque: si el par
    # se ha regenerado, la base de datos queda con la nueva. La privada no sale de aquí
    guardar_clave_publica_central(claves_central.leer_publica_pem())
    auditar("ARRANQUE", "Central arrancada",
            datos={"puerto_sockets": socket_port, "kafka": kafka_server, "puerto_web": web_port})
    print("\n--- Estado inicial de estaciones (BD) ---")
    for est in get_estaciones():
        print(f"[{est[2]}] ID: {est[0]} | Zona: {est[1]}")
    print("-" * 40)

    # Kafka y sus hilos (riegos, timeouts y latido)
    iniciar_kafka(kafka_server)

    # Servidor de sockets para los monitores
    threading.Thread(target=start_socket_server, args=(socket_port,), daemon=True).start()

    # Panel web
    threading.Thread(target=iniciar_panel_web, args=(web_port,), daemon=True).start()

    # Si hay terminal (en local) abrimos el panel de consola. En Railway no hay
    # terminal: entonces Central se queda funcionando solo como servidor
    try:
        if sys.stdin and sys.stdin.isatty():
            ejecutar_consola_admin()
        else:
            raise io.UnsupportedOperation("Entorno headless sin consola interactiva")
    except Exception as e:
        print(f"[CENTRAL] Consola interactiva omitida ({e}). Modo servidor continuo activo.")
        print("[CENTRAL] A la escucha de sockets TCP y Kafka...")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            print("[CENTRAL] Servidor detenido.")