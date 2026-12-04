# ============================================================
#  db_manager.py (Central y Registry)
#  Las mismas funciones que antes, pero ya no abren SQLite: piden los datos a
#  WM_BD (la API de la base de datos) por HTTP. Así WM_Central.py y
#  WM_Registry.py no cambian: siguen llamando a get_estaciones(), etc.
#
#  Variables de entorno:
#    WM_BD_URL    dirección de WM_BD (en Railway, http://<servicio>.railway.internal:<puerto>)
#    WM_BD_TOKEN  la misma que en WM_BD. Va en la cabecera X-Token
#
#  Si WM_BD se cae, la Central tiene que seguir regando:
#   - Lecturas: se devuelve lo último que se leyó (caché). Sobre todo las
#     claves de las estaciones: sin ellas no se puede cifrar ni descifrar nada.
#   - Escrituras (estado, litros, clave): se guardan en una lista y se mandan
#     en orden cuando WM_BD vuelve.
#   - Lo que no puede esperar (registrar, dar de baja, comprobar un token)
#     lanza BDNoDisponible.
#   Después de un fallo no se vuelve a intentar hasta pasados 3 s: si no, cada
#   llamada esperaría los 2 s del timeout y la Central iría a cámara lenta.
# ============================================================
import os
import time
import threading
import requests

# Carpeta de los ficheros propios de la Central (claves RSA, auditoria.log).
# En Railway es su volumen /app/data. La base de datos ya no está aquí
DATA_DIR = "/app/data" if os.path.exists("/app/data") else os.path.dirname(os.path.abspath(__file__))
BD_URL = os.environ.get("WM_BD_URL", "http://localhost:8090").rstrip("/")
TIMEOUT = 2          #segundos esperando a WM_BD
ESPERA_CAIDA = 3     #segundos sin intentarlo después de un fallo


class BDNoDisponible(Exception):
    def __init__(self, texto="Base de datos no disponible"):
        super().__init__(texto)


class PeticionIncorrecta(Exception):
    pass


#La Central pone aquí una función que recibe True (WM_BD vuelve) o False (se cae),
#para registrarlo en la auditoría
al_cambiar_bd = None

lock = threading.Lock()
lock_pendientes = threading.Lock()   #para que dos hilos no manden la misma escritura dos veces
cache = {}           #{ruta: último resultado}
pendientes = []      #escrituras que no se pudieron hacer: [(método, ruta, body)]
bd_caida = False
reintentar_en = 0


def _avisar(disponible):
    if disponible:
        print(f"[BD] WM_BD vuelve a contestar ({BD_URL}).")
    else:
        print(f"[BD] WM_BD no contesta ({BD_URL}). Se sigue con lo último leído.")
    if al_cambiar_bd:
        try:
            al_cambiar_bd(disponible)
        except Exception:
            pass


#Una petición a WM_BD. Devuelve el resultado o lanza BDNoDisponible
def _llamar(metodo, ruta, datos=None):
    global bd_caida, reintentar_en
    with lock:
        if bd_caida and time.time() < reintentar_en:
            raise BDNoDisponible()
    try:
        r = requests.request(metodo, BD_URL + ruta, json=datos, timeout=TIMEOUT,
                             headers={"X-Token": os.environ.get("WM_BD_TOKEN", "")})
        respuesta = r.json()
        if r.status_code == 401:
            print("[BD] WM_BD rechaza el X-Token: WM_BD_TOKEN no es la misma que en WM_BD.")
        if "resultado" not in respuesta and r.status_code in (400, 404):
            #petición mal hecha (fallo nuestro, no de WM_BD): no se reintenta
            raise PeticionIncorrecta(f"WM_BD: {respuesta.get('error')}")
        if "resultado" not in respuesta:
            raise ValueError(respuesta.get("error"))
    except (requests.RequestException, ValueError):
        with lock:
            antes = bd_caida
            bd_caida, reintentar_en = True, time.time() + ESPERA_CAIDA
        if not antes:
            _avisar(False)
        raise BDNoDisponible()
    with lock:
        antes = bd_caida
        bd_caida = False
    if antes:
        _avisar(True)
    return respuesta["resultado"]


#Manda en orden las escrituras que quedaron pendientes
def _vaciar_pendientes():
    with lock_pendientes:
        while True:
            with lock:
                if not pendientes:
                    return
                metodo, ruta, datos = pendientes[0]
            try:
                _llamar(metodo, ruta, datos)   #si WM_BD falla, la excepción sale y sigue en la lista
            except PeticionIncorrecta as e:
                print(f"[BD] Se descarta {metodo} {ruta}: {e}")
            with lock:
                pendientes.pop(0)


#Lectura. Con WM_BD caída devuelve lo de la caché (o por_defecto si nunca se leyó).
#Con usar_cache=False lanza BDNoDisponible
def _leer(ruta, por_defecto=None, usar_cache=True):
    try:
        _vaciar_pendientes()
        valor = _llamar("GET", ruta)
        with lock:
            cache[ruta] = valor
        return valor
    except BDNoDisponible:
        if not usar_cache:
            raise
        with lock:
            return cache.get(ruta, por_defecto)


#Escritura. Con WM_BD caída se queda pendiente. Con pendiente=False lanza BDNoDisponible
def _escribir(metodo, ruta, datos=None, pendiente=True):
    try:
        _vaciar_pendientes()
        return _llamar(metodo, ruta, datos)
    except BDNoDisponible:
        if not pendiente:
            raise
        with lock:
            pendientes.append((metodo, ruta, datos))
        return None


#Hilo que, con WM_BD caída o escrituras pendientes, lo vuelve a intentar cada
#3 s aunque nadie esté pidiendo datos. Así lo pendiente se guarda en cuanto
#WM_BD vuelve, sin esperar a la siguiente consulta
def _vigilar_bd():
    while True:
        time.sleep(ESPERA_CAIDA)
        try:
            with lock:
                hay_algo = bd_caida or bool(pendientes)
            if hay_algo:
                _vaciar_pendientes()
                _llamar("GET", "/estaciones/registradas")
        except BDNoDisponible:
            pass


threading.Thread(target=_vigilar_bd, daemon=True).start()


# ------------------------------------------------------------
#  Las mismas funciones que había antes
# ------------------------------------------------------------

#Las tablas las crea WM_BD. La Central arranca sin monitores: todas DESCONECTADA
def init_db():
    _escribir("POST", "/estaciones/desconectar")
    with lock:
        cache.clear()
    print(f"[BD] Base de datos en WM_BD: {BD_URL}")


def get_estaciones():
    return [tuple(e) for e in _leer("/estaciones", [])]


def get_operarios():
    return [tuple(o) for o in _leer("/operarios", [])]


def autenticar_estacion(ws_id, ubicacion):
    try:
        return bool(_llamar("POST", f"/estaciones/{ws_id}/autenticar", {"ubicacion": ubicacion}))
    except BDNoDisponible:
        return False


#También cambia la caché: si WM_BD está caída, la Central tiene que seguir
#viendo el estado nuevo
def actualizar_estado_estacion(ws_id, nuevo_estado):
    with lock:
        cache[f"/estaciones/{ws_id}/estado"] = nuevo_estado
        if "/estaciones" in cache:
            cache["/estaciones"] = [[e[0], e[1], nuevo_estado] if e[0] == ws_id else e
                                    for e in cache["/estaciones"]]
    _escribir("PUT", f"/estaciones/{ws_id}/estado", {"estado": nuevo_estado})


def get_estado_estacion(ws_id):
    return _leer(f"/estaciones/{ws_id}/estado")


def sumar_litros(ws_id, litros):
    try:
        litros = float(litros)
    except (TypeError, ValueError):
        return False
    if litros <= 0:
        return False
    with lock:
        totales = cache.get("/litros")
        if totales is not None:
            totales[ws_id] = totales.get(ws_id, 0.0) + litros
    _escribir("POST", f"/estaciones/{ws_id}/litros", {"litros": litros})
    return True


def alta_estacion(ws_id, ubicacion):
    return _escribir("PUT", f"/estaciones/{ws_id}", {"ubicacion": ubicacion}, pendiente=False)


def alta_operario(op_id, nombre):
    return _escribir("POST", "/operarios", {"id": op_id, "nombre": nombre}, pendiente=False)


def get_litros_totales():
    return dict(_leer("/litros", {}))


# ------------------------------------------------------------
#  Registry y tokens
# ------------------------------------------------------------

#Devuelve "creada", "reactivada" o "token_nuevo"
def registrar_estacion(ws_id, ubicacion, sal_hex, hash_hex):
    return _escribir("POST", "/estaciones", {"id": ws_id, "ubicacion": ubicacion, "sal": sal_hex,
                                             "hash": hash_hex}, pendiente=False)


#(id, ubicacion, registrada) o None. Sin caché: se usa para autenticar
def get_registro_estacion(ws_id):
    fila = _leer(f"/estaciones/{ws_id}/registro", usar_cache=False)
    return tuple(fila) if fila else None


#{"sal", "hash", "segundos"} o None. "segundos": tiempo desde que se dio el token.
#Sin caché: un token es de un solo uso y no se puede comprobar con datos viejos
def get_token(ws_id):
    return _leer(f"/estaciones/{ws_id}/token", usar_cache=False)


#(sal_hex, hash_hex) o None, como antes
def get_hash_token(ws_id):
    token = get_token(ws_id)
    return (token["sal"], token["hash"]) if token else None


def borrar_token(ws_id):
    _escribir("DELETE", f"/estaciones/{ws_id}/token")


#Con clave None se borra
def guardar_clave_ws(ws_id, clave):
    with lock:
        cache[f"/estaciones/{ws_id}/clave"] = clave
    if clave is None:
        borrar_clave_ws(ws_id)
    else:
        _escribir("PUT", f"/estaciones/{ws_id}/clave", {"clave": clave})


#Revocar: borra la clave. True si tenía (con WM_BD caída se queda pendiente)
def borrar_clave_ws(ws_id):
    with lock:
        cache[f"/estaciones/{ws_id}/clave"] = None
    hecho = _escribir("DELETE", f"/estaciones/{ws_id}/clave")
    return hecho is not False


def obtener_clave_ws(ws_id):
    return _leer(f"/estaciones/{ws_id}/clave")


def baja_estacion(ws_id):
    hecho = _escribir("DELETE", f"/estaciones/{ws_id}", pendiente=False)
    if hecho:
        with lock:
            cache.pop(f"/estaciones/{ws_id}/clave", None)
    return bool(hecho)


def get_registradas():
    return set(_leer("/estaciones/registradas", []))


def existe_operario(op_id):
    return bool(_leer(f"/operarios/{op_id}", False))


def desconectar_todas():
    _escribir("POST", "/estaciones/desconectar")


# ------------------------------------------------------------
#  Clave pública de la Central
# ------------------------------------------------------------

def guardar_clave_publica_central(pem):
    _escribir("PUT", "/central/publica", {"pem": pem})


def obtener_clave_publica_central():
    return _leer("/central/publica")