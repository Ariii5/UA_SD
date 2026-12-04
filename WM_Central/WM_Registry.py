# ============================================================
#  WM_Registry.py - Registro de estaciones (API REST)
#
#  Las estaciones se dan de alta y de baja aquí. Solo las registradas
#  pueden autenticarse después en la Central por socket.
#
#  Rutas (JSON):
#    POST   /registry/estaciones       Alta. Body {"id": "WS-05", "ubicacion": "Parque Norte"}
#                                      201 {"id", "token", "clave_publica_central"}
#                                      Si ya existe, token nuevo (el anterior deja de valer).
#                                      409 si la estación está conectada · 400 datos mal
#  El token caduca a los 30 s y es de un solo uso (lo comprueba la Central)
#    GET    /registry/estaciones/{id}  ¿Está registrada?   200 · 404 no existe
#    DELETE /registry/estaciones/{id}  Baja.               200 · 404 no estaba registrada
#
#  Dónde se ejecuta: dentro del proceso de la Central, en el mismo servidor web
#  que el panel (por eso todas las rutas empiezan por /registry). Motivos:
#   - En Railway un servicio solo tiene un dominio público y un TCP Proxy: no
#     se puede publicar un tercer puerto para el Registry.
#   - Usa la misma base de datos que la Central (el volumen solo se puede
#     montar en un servicio).
#   - Escribe en la misma auditoría. Si fuera otro proceso, los dos llevarían
#     su propio contador seq y se repetirían números.
#
#  HTTPS (canal seguro entre el Monitor y el Registry), dos formas:
#   - En Railway: el dominio https://...up.railway.app ya es HTTPS. Railway
#     pone el certificado y nos pasa la petición en HTTP normal.
#   - En local / laboratorio: si existen registry.crt y registry.key (los crea
#     generar_certificado.py), la Central abre ADEMÁS un servidor HTTPS solo
#     para el Registry en el puerto WM_REGISTRY_HTTPS_PORT (8443 por defecto).
#     El Monitor lo llama con verify="registry.crt".
#   El certificado propio no se puede poner en el servidor web principal:
#   Railway espera HTTP del contenedor y el panel dejaría de verse.
# ============================================================
import json
import os
import re
import ssl
import hmac
import hashlib
import secrets
import http.server
from db_manager import DATA_DIR
from db_manager import registrar_estacion, get_registro_estacion, baja_estacion, obtener_clave_publica_central
from auditoria import auditar
import claves_central

ITERACIONES_PBKDF2 = 100_000   # cuántas veces se repite el hash: hace muy lento probar tokens a lo bruto

PREFIJO = "/registry"
RUTA_LISTA = PREFIJO + "/estaciones"
# /registry/estaciones/WS-05 -> el grupo ( ) se queda con "WS-05"
RUTA_UNA = re.compile(r"^/registry/estaciones/([^/]+)$")
# Un id válido: letras, números, guion y guion bajo, hasta 20 caracteres
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")
MAX_UBICACION = 60
MAX_CUERPO = 10_000   # bytes: no leemos peticiones más grandes

# La Central pone aquí una función que se llama al dar de baja una estación,
# para echar a su monitor si está conectado. Así no hace falta que este
# fichero importe WM_Central (se importarían el uno al otro)
al_dar_de_baja = None
# Y aquí una que dice si una estación tiene ahora un Monitor conectado
esta_conectada = lambda ws_id: False


# True si la ruta es del Registry (la Central lo mira antes que nada)
def es_ruta_registry(ruta):
    return ruta == PREFIJO or ruta.startswith(PREFIJO + "/")


# IP de quien hace la petición. En Railway las peticiones llegan a través de su
# proxy, que pone la IP real del cliente en la cabecera X-Forwarded-For
# ("ip_cliente, ip_proxy1, ..."); si no está, usamos la de la conexión.
# En el servidor HTTPS propio no hay proxy delante: ahí no hacemos caso de esa
# cabecera, porque cualquiera podría escribirla para falsear su IP
def ip_cliente(handler):
    if not getattr(handler, "detras_de_proxy", True):
        return handler.client_address[0]
    reenviada = handler.headers.get("X-Forwarded-For", "")
    if reenviada:
        return reenviada.split(",")[0].strip()
    return handler.client_address[0]


def responder(handler, codigo, datos):
    handler._responder(codigo, "application/json; charset=utf-8", json.dumps(datos, ensure_ascii=False))


def error(handler, codigo, mensaje):
    responder(handler, codigo, {"error": mensaje})


# Punto de entrada: la Central llama aquí con la petición y el método
def atender(handler, metodo):
    ruta = handler.path.split("?")[0].rstrip("/")   # sin "?..." y sin "/" final
    try:
        if ruta == RUTA_LISTA and metodo == "POST":
            return alta(handler)
        coincide = RUTA_UNA.match(ruta)
        if coincide and metodo == "GET":
            return consultar(handler, coincide.group(1).upper())
        if coincide and metodo == "DELETE":
            return baja(handler, coincide.group(1).upper())
        if ruta == RUTA_LISTA or coincide:
            return error(handler, 405, f"Método {metodo} no permitido en {ruta}")
        return error(handler, 404, "Ruta no encontrada en el Registry")
    except Exception as e:
        # Cualquier fallo inesperado: 500 y a la auditoría, sin tirar la Central
        auditar("ERROR", f"Error en el Registry: {e}", nivel="ERROR", quien="REGISTRY",
                ip=ip_cliente(handler), datos={"funcion": "WM_Registry.atender", "metodo": metodo,
                                               "ruta": ruta, "error": str(e)})
        return error(handler, 500, "Error interno del Registry")


# ------------------------------------------------------------
#  Token y hash irreversible
# ------------------------------------------------------------

# Hash del token con su sal: PBKDF2 con SHA-256 repetido 100 000 veces.
# Es de un solo sentido: con el hash no se puede sacar el token. La sal (16
# bytes aleatorios, distinta en cada estación) hace que dos tokens iguales
# den hashes distintos y que no sirvan tablas de hashes precalculadas
def calcular_hash(token, sal):
    return hashlib.pbkdf2_hmac("sha256", token.encode("utf-8"), sal, ITERACIONES_PBKDF2)


# Crea un token nuevo. Devuelve (token, sal_hex, hash_hex): el token se le da
# a la estación UNA vez; en la base de datos solo se guardan la sal y el hash
def crear_token():
    token = secrets.token_hex(16)   # 32 caracteres hex aleatorios (secrets: aleatoriedad para seguridad)
    sal = os.urandom(16)
    return token, sal.hex(), calcular_hash(token, sal).hex()


# True si el token corresponde a esa sal y ese hash (lo usa la autenticación por
# socket). Se recalcula el hash con la sal guardada y se compara con
# hmac.compare_digest, que tarda lo mismo acierte o falle: así no se puede
# adivinar comparando tiempos
def token_coincide(token, sal_hex, hash_hex):
    if not token:
        return False
    calculado = calcular_hash(token, bytes.fromhex(sal_hex))
    return hmac.compare_digest(calculado, bytes.fromhex(hash_hex))


# La clave pública de la Central se lee de la base de datos (cuando el Registry
# vaya en su propio servicio, de WM_BD con GET /central/publica). Si todavía no
# está guardada, del fichero central_publica.pem
def clave_publica_central():
    return obtener_clave_publica_central() or claves_central.leer_publica_pem()


# POST /registry/estaciones
def alta(handler):
    ip = ip_cliente(handler)

    # 1. Leer el cuerpo y convertirlo de JSON a diccionario
    try:
        longitud = int(handler.headers.get("Content-Length", 0))
    except ValueError:
        return error(handler, 400, "Content-Length no válido")
    if longitud > MAX_CUERPO:
        return error(handler, 413, "Petición demasiado grande")
    try:
        datos = json.loads(handler.rfile.read(longitud) or b"{}")
    except (ValueError, UnicodeDecodeError):
        return error(handler, 400, "El cuerpo tiene que ser JSON: {\"id\": \"WS-05\", \"ubicacion\": \"...\"}")
    if not isinstance(datos, dict):
        return error(handler, 400, "El cuerpo tiene que ser un objeto JSON")

    # 2. Comprobar los campos
    ws_id = str(datos.get("id", "")).strip().upper()
    ubicacion = str(datos.get("ubicacion", "")).strip()
    if not ID_VALIDO.match(ws_id):
        return error(handler, 400, "id no válido (letras, números, - y _, hasta 20 caracteres)")
    if not ubicacion or len(ubicacion) > MAX_UBICACION:
        return error(handler, 400, f"ubicacion obligatoria (hasta {MAX_UBICACION} caracteres)")
    if "#" in ubicacion:
        # El monitor manda REG#id#ubicacion: un # dentro de la ubicación rompería ese mensaje
        return error(handler, 400, "La ubicación no puede contener '#'")

    # 3. Si la estación está conectada ahora mismo, no se le da otro token: si no,
    #    cualquiera que sepa su id podría pedir uno y suplantarla. Solo se puede
    #    volver a empezar con una estación que no está conectada
    if esta_conectada(ws_id):
        auditar("REGISTRO_ALTA", f"Token rechazado para {ws_id}: la estación está conectada", nivel="AVISO",
                quien=ws_id, ip=ip, datos={"ubicacion": ubicacion})
        return error(handler, 409, "Estación conectada")

    # 4. Alta, o token nuevo si ya existía (solo guardamos su sal y su hash)
    token, sal_hex, hash_hex = crear_token()
    resultado = registrar_estacion(ws_id, ubicacion, sal_hex, hash_hex)
    que = "token nuevo para" if resultado == "token_nuevo" else "alta nueva de"
    auditar("REGISTRO_ALTA", f"Registry: {que} {ws_id} ({ubicacion})",
            quien=ws_id, ip=ip, datos={"ubicacion": ubicacion, "resultado": resultado})
    print(f"[REGISTRY] Alta de {ws_id} ({ubicacion}) desde {ip}: {resultado}")
    # El token solo viaja aquí, una vez y por HTTPS. Caduca a los 30 s y es de
    # un solo uso: si caduca o se pierde, se pide otro con otro POST
    return responder(handler, 201, {"id": ws_id, "token": token,
                                    "clave_publica_central": clave_publica_central()})


# GET /registry/estaciones/{id}
def consultar(handler, ws_id):
    registro = get_registro_estacion(ws_id)
    if registro is None:
        return error(handler, 404, f"La estación {ws_id} no existe")
    _, ubicacion, registrada = registro
    return responder(handler, 200, {"id": ws_id, "ubicacion": ubicacion, "registrada": registrada})


# DELETE /registry/estaciones/{id}
def baja(handler, ws_id):
    ip = ip_cliente(handler)
    if not baja_estacion(ws_id):
        return error(handler, 404, f"La estación {ws_id} no está registrada")
    auditar("REGISTRO_BAJA", f"{ws_id} dada de baja en el Registry", nivel="AVISO", quien=ws_id, ip=ip)
    print(f"[REGISTRY] Baja de {ws_id} desde {ip}")
    # Si su monitor está conectado, la Central lo desconecta: ya no puede seguir dando servicio
    if al_dar_de_baja:
        al_dar_de_baja(ws_id)
    return responder(handler, 200, {"id": ws_id, "registrada": False})


# ------------------------------------------------------------
#  Servidor HTTPS propio (certificado autofirmado)
# ------------------------------------------------------------

# Rutas del certificado y la clave: las variables de entorno WM_REGISTRY_CERT y
# WM_REGISTRY_KEY, o registry.crt y registry.key en DATA_DIR. (None, None) si no están
def rutas_certificado():
    cert = os.environ.get("WM_REGISTRY_CERT") or os.path.join(DATA_DIR, "registry.crt")
    clave = os.environ.get("WM_REGISTRY_KEY") or os.path.join(DATA_DIR, "registry.key")
    if os.path.exists(cert) and os.path.exists(clave):
        return cert, clave
    return None, None


# Manejador del servidor HTTPS: solo atiende las rutas del Registry
class ManejadorRegistryHTTPS(http.server.BaseHTTPRequestHandler):
    detras_de_proxy = False   # aquí la IP es la de la conexión (ver ip_cliente)

    def log_message(self, formato, *args):
        pass

    def _responder(self, codigo, tipo, cuerpo):
        datos = cuerpo.encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(datos)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(datos)

    def _atender(self, metodo):
        if es_ruta_registry(self.path):
            atender(self, metodo)
        else:
            error(self, 404, "Aquí solo está el Registry: /registry/estaciones")

    def do_GET(self):
        self._atender("GET")

    def do_POST(self):
        self._atender("POST")

    def do_DELETE(self):
        self._atender("DELETE")


# Arranca el servidor HTTPS (la Central lo lanza en un hilo).
# Es un servidor HTTP normal al que se le "envuelve" el socket con TLS:
# todo lo que pasa por él va cifrado y el cliente puede comprobar el certificado
def iniciar_https(puerto, cert, clave):
    servidor = http.server.ThreadingHTTPServer(("0.0.0.0", puerto), ManejadorRegistryHTTPS)
    servidor.daemon_threads = True
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2   # nada de versiones viejas e inseguras
    contexto.load_cert_chain(cert, clave)
    servidor.socket = contexto.wrap_socket(servidor.socket, server_side=True)
    print(f"[REGISTRY] Registry con HTTPS propio en https://0.0.0.0:{puerto}{RUTA_LISTA}")
    servidor.serve_forever()
