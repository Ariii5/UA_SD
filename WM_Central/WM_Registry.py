# ============================================================
#  WM_Registry.py - Registro de estaciones (API REST)
#
#  Las estaciones se dan de alta y de baja aquí. Solo las registradas
#  pueden autenticarse después en la Central por socket.
#
#  Rutas (JSON):
#    POST   /registry/estaciones       Alta o token nuevo. Body {"id": "WS-05", "ubicacion": "Parque Norte"}
#                                      201 {"id", "token", "clave_publica_central", "resultado"}
#                                      409 está conectada · 400 datos mal · 503 sin base de datos
#    GET    /registry/estaciones/{id}  ¿Está registrada?   200 · 404 no existe
#    DELETE /registry/estaciones/{id}  Baja.               200 · 404 no estaba registrada
#
#  Dónde se ejecuta: es un programa aparte (su propio servicio en Railway),
#  así se puede parar sin parar la Central. No toca SQLite: usa db_manager.py,
#  que pide los datos a WM_BD. La clave pública de la Central también la saca
#  de WM_BD (la Central la guarda allí al arrancar).
#  Sus eventos (altas y bajas) se los manda a la Central con POST /eventos de
#  API_Central, para que salgan en las mismas noticias. Al recibir una baja, la
#  Central echa al monitor de esa estación si está conectado.
#
#  Variables de entorno: WM_BD_URL, WM_BD_TOKEN, WM_CENTRAL_URL (API_Central)
#  y PORT (Railway) o WM_REGISTRY_PORT (en local, 8443 por defecto).
#
#  Uso: python WM_Registry.py
#
#  HTTPS (canal seguro entre el Monitor y el Registry), dos formas:
#   - En Railway: el dominio https://...up.railway.app ya es HTTPS. Railway
#     pone el certificado y nos pasa la petición en HTTP normal.
#   - En local / laboratorio: si existen registry.crt y registry.key (los crea
#     generar_certificado.py), el Registry va por HTTPS con ese certificado.
#     El Monitor lo llama con verify="registry.crt".
#     Si no existen, va por HTTP (es lo que espera Railway).
# ============================================================
import json
import os
import re
import ssl
import http.server
import requests
from db_manager import DATA_DIR, BDNoDisponible
from db_manager import registrar_estacion, get_registro_estacion, baja_estacion, obtener_clave_publica_central
from tokens import crear_token

PREFIJO = "/registry"
RUTA_LISTA = PREFIJO + "/estaciones"
# /registry/estaciones/WS-05 -> el grupo ( ) se queda con "WS-05"
RUTA_UNA = re.compile(r"^/registry/estaciones/([^/]+)$")
# Un id válido: letras, números, guion y guion bajo, hasta 20 caracteres
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")
MAX_UBICACION = 60
MAX_CUERPO = 10_000   # bytes: no leemos peticiones más grandes

CENTRAL_URL = os.environ.get("WM_CENTRAL_URL", "http://localhost:8080").rstrip("/")


#¿Tiene la estación un Monitor conectado a la Central ahora mismo? Se pregunta a
#la Central (GET /monitores/{id}), que es la única que lo sabe. Si la Central no
#contesta, no hay nadie conectado a ella: False
def esta_conectada(ws_id):
    try:
        r = requests.get(f"{CENTRAL_URL}/monitores/{ws_id}", timeout=2,
                         headers={"X-Token": os.environ.get("WM_BD_TOKEN", "")})
        return bool(r.json().get("conectada"))
    except (requests.RequestException, ValueError):
        return False


#Manda el evento a la Central (POST /eventos de API_Central) para que salga en
#las noticias. Si la Central no contesta, se imprime y se sigue: el Registry
#tiene que funcionar aunque la Central esté caída
def auditar(tipo, texto, nivel="INFO", quien="REGISTRY", ip="-", datos=None):
    print(f"[REGISTRY] {nivel} {tipo}: {texto}")
    evento = {"tipo": tipo, "texto": texto, "nivel": nivel, "quien": quien, "ip": ip, "datos": datos or {}}
    try:
        requests.post(f"{CENTRAL_URL}/eventos", json=evento, timeout=2,
                      headers={"X-Token": os.environ.get("WM_BD_TOKEN", "")})
    except requests.RequestException:
        print(f"[REGISTRY] La Central no contesta ({CENTRAL_URL}): el evento no sale en las noticias.")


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
    except BDNoDisponible:
        return error(handler, 503, "Base de datos no disponible. Prueba dentro de un momento")
    except Exception as e:
        # Cualquier fallo inesperado: 500 y a la auditoría, sin tirar el Registry
        auditar("ERROR", f"Error en el Registry: {e}", nivel="ERROR", quien="REGISTRY",
                ip=ip_cliente(handler), datos={"funcion": "WM_Registry.atender", "metodo": metodo,
                                               "ruta": ruta, "error": str(e)})
        return error(handler, 500, "Error interno del Registry")


# El token y su hash están en tokens.py (los usa también la Central)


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

    # 3. La clave pública de la Central (la guarda ella en WM_BD al arrancar)
    publica = obtener_clave_publica_central()
    if not publica:
        return error(handler, 503, "La Central todavía no ha arrancado nunca: no hay clave pública")

    # 4. Si la estación está conectada ahora mismo, no se le da otro token: si no,
    #    cualquiera que sepa su id podría pedir uno y suplantarla
    if esta_conectada(ws_id):
        auditar("REGISTRO_ALTA", f"Token rechazado: {ws_id} está conectada", nivel="AVISO",
                quien=ws_id, ip=ip, datos={"ubicacion": ubicacion})
        return error(handler, 409, f"La estación {ws_id} está conectada: desconéctala antes de pedir otro token")

    # 5. Alta, o token nuevo si ya estaba (el suyo caducó o ya lo usó). Solo
    #    guardamos su sal y su hash
    token, sal_hex, hash_hex = crear_token()
    resultado = registrar_estacion(ws_id, ubicacion, sal_hex, hash_hex)

    texto = f"{ws_id} con token nuevo" if resultado == "token_nuevo" else f"{ws_id} dada de alta en el Registry"
    auditar("REGISTRO_ALTA", f"{texto} ({ubicacion})", quien=ws_id, ip=ip,
            datos={"ubicacion": ubicacion, "resultado": resultado})
    # El token solo viaja aquí, una vez y por HTTPS. Caduca a los pocos segundos
    # y es de un solo uso: para volver a autenticarse hay que pedir otro
    return responder(handler, 201, {"id": ws_id, "token": token, "clave_publica_central": publica,
                                    "resultado": resultado})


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
    # La Central, al recibir este evento, echa a su monitor si está conectado
    auditar("REGISTRO_BAJA", f"{ws_id} dada de baja en el Registry", nivel="AVISO", quien=ws_id, ip=ip)
    return responder(handler, 200, {"id": ws_id, "registrada": False})


# ------------------------------------------------------------
#  Servidor
# ------------------------------------------------------------

# Rutas del certificado y la clave: las variables de entorno WM_REGISTRY_CERT y
# WM_REGISTRY_KEY, o registry.crt y registry.key en DATA_DIR. (None, None) si no están
def rutas_certificado():
    cert = os.environ.get("WM_REGISTRY_CERT") or os.path.join(DATA_DIR, "registry.crt")
    clave = os.environ.get("WM_REGISTRY_KEY") or os.path.join(DATA_DIR, "registry.key")
    if os.path.exists(cert) and os.path.exists(clave):
        return cert, clave
    return None, None


class ManejadorRegistry(http.server.BaseHTTPRequestHandler):
    detras_de_proxy = True   # con HTTPS propio se pone a False (ver ip_cliente)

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


# Con certificado: el socket del servidor se "envuelve" con TLS y todo lo que
# pasa por él va cifrado. Sin certificado: HTTP normal (Railway pone el HTTPS)
if __name__ == "__main__":
    puerto = int(os.environ.get("PORT") or os.environ.get("WM_REGISTRY_PORT", 8443))
    servidor = http.server.ThreadingHTTPServer(("0.0.0.0", puerto), ManejadorRegistry)
    servidor.daemon_threads = True
    cert, clave = rutas_certificado()
    if cert:
        ManejadorRegistry.detras_de_proxy = False
        contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        contexto.minimum_version = ssl.TLSVersion.TLSv1_2   # nada de versiones viejas e inseguras
        contexto.load_cert_chain(cert, clave)
        servidor.socket = contexto.wrap_socket(servidor.socket, server_side=True)
        print(f"[REGISTRY] Registry con HTTPS propio en https://0.0.0.0:{puerto}{RUTA_LISTA}")
    else:
        print(f"[REGISTRY] Registry en http://0.0.0.0:{puerto}{RUTA_LISTA} (sin registry.crt: en Railway ya es HTTPS)")
    print(f"[REGISTRY] Base de datos: {os.environ.get('WM_BD_URL', 'http://localhost:8090')} | Central: {CENTRAL_URL}")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        print("\n[REGISTRY] Saliendo.")