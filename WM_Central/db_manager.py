# ============================================================
#  db_manager.py
#  Todo lo que tiene que ver con la base de datos SQLite de Central.
#  Hay dos tablas: estaciones (id, ubicacion, estado) y operarios (id, nombre).
#  Cada función abre la conexión, hace su consulta y la cierra.
# ============================================================
import sqlite3
import os
import time

# En Railway la BD va en /app/data, que es donde está montado el volumen
# (así no se borra al redesplegar). En local se guarda junto a este fichero.
DATA_DIR = "/app/data" if os.path.exists("/app/data") else os.path.dirname(__file__)
DB_PATH = os.path.join(DATA_DIR, "water_management.db")


# ------------------------------------------------------------
#  Crear las tablas y los datos de ejemplo
# ------------------------------------------------------------

# Se llama una vez al arrancar Central
def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    # Tabla de estaciones de riego
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS estaciones (
            id TEXT PRIMARY KEY,
            ubicacion TEXT NOT NULL,
            estado TEXT NOT NULL DEFAULT 'DESCONECTADA'
        )
    """)

    # Columna con los litros que ha regado cada estación en total (Release 2).
    # No va en el CREATE TABLE porque la tabla ya existe en las BD que tenemos
    # (en local y en el volumen de Railway), y CREATE TABLE IF NOT EXISTS no
    # cambia una tabla que ya existe. ALTER TABLE la añade; la segunda vez que
    # arranca Central la columna ya está y SQLite da "duplicate column name",
    # así que ese error lo ignoramos
    try:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN litros_totales REAL DEFAULT 0")
    except sqlite3.OperationalError:
        pass   # la columna ya existía

    # Columna registrada (Release 2): 1 si la estación está dada de alta en el
    # Registry, 0 si se ha dado de baja. Solo las registradas pueden autenticarse.
    # DEFAULT 1 para que las estaciones que ya teníamos sigan funcionando igual
    # mientras el Monitor no tenga todavía su opción de registrarse (semana 2)
    try:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN registrada INTEGER DEFAULT 1")
    except sqlite3.OperationalError:
        pass   # la columna ya existía

    # Columnas para el token de cada estación (Release 2). NUNCA se guarda el
    # token: solo una sal aleatoria y el hash del token con esa sal, en hex.
    # Con el hash se puede comprobar un token, pero no sacar el token
    # Columna clave: la clave simétrica (Fernet) que la Central da a la estación
    # cada vez que se autentica. Se usa para cifrar todos sus mensajes
    for columna in ("sal", "hash_token", "clave"):
        try:
            cursor.execute(f"ALTER TABLE estaciones ADD COLUMN {columna} TEXT")
        except sqlite3.OperationalError:
            pass   # la columna ya existía

    # Hora (time.time()) en que se dio el token: caduca a los 30 s
    try:
        cursor.execute("ALTER TABLE estaciones ADD COLUMN fecha_token REAL")
    except sqlite3.OperationalError:
        pass   # la columna ya existía

    # Tabla con la clave PÚBLICA de la Central (una sola fila, id = 1). Así el
    # Registry la puede leer de la base de datos aunque vaya en otro servicio.
    # La privada NUNCA va aquí: se queda en el volumen de la Central
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS central (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            clave_publica TEXT
        )
    """)

    # Tabla de operarios
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS operarios (
            id TEXT PRIMARY KEY,
            nombre TEXT NOT NULL
        )
    """)

    # Estaciones de ejemplo. Con INSERT OR IGNORE, si ya existen no da error
    estaciones_iniciales = [
        ("WS-01", "River Park", "DESCONECTADA"),
        ("WS-02", "Riverside Gardens", "DESCONECTADA"),
        ("WS-03", "Central Park", "DESCONECTADA"),
        ("WS-04", "North Roundabout", "DESCONECTADA")
    ]
    cursor.executemany(
        # registrada = 0: en la Release 2 las estaciones tienen que darse de alta
        # en el Registry para obtener su token; hasta entonces no pueden autenticarse
        "INSERT OR IGNORE INTO estaciones (id, ubicacion, estado, registrada) VALUES (?, ?, ?, 0)",
        estaciones_iniciales
    )

    # Operarios de ejemplo
    operarios_iniciales = [
        ("FO-01", "Sara Garcia"),
        ("FO-02", "Ariadna")
    ]
    cursor.executemany(
        "INSERT OR IGNORE INTO operarios (id, nombre) VALUES (?, ?)",
        operarios_iniciales
    )

    # Al arrancar, Central no sabe cómo está ninguna estación hasta que su
    # monitor se conecte, así que todas empiezan en DESCONECTADA (gris)
    cursor.execute("UPDATE estaciones SET estado = 'DESCONECTADA'")

    # (La migración que marcaba como no registradas las estaciones de antes de la
    # Release 2 ya no hace falta: ahora el token se borra al usarse, así que "sin
    # token" no significa "sin registrar". Las bases nuevas crean WS-01..04 sin registrar)

    conn.commit()
    conn.close()
    print("[BD] Base de datos inicializada correctamente.")


# ------------------------------------------------------------
#  Consultas
# ------------------------------------------------------------

# Lista de todas las estaciones: [(id, ubicacion, estado), ...]
def get_estaciones():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id, ubicacion, estado FROM estaciones")
    filas = cursor.fetchall()
    conn.close()
    return filas


# Lista de todos los operarios: [(id, nombre), ...]
def get_operarios():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id, nombre FROM operarios")
    filas = cursor.fetchall()
    conn.close()
    return filas


# Comprueba que existe una estación con ese id Y esa ubicación.
# Es lo que usa Central cuando un monitor manda REG#id#ubicacion
def autenticar_estacion(ws_id, ubicacion):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    # Además tiene que estar registrada: si se dio de baja en el Registry, no entra
    cursor.execute("SELECT id FROM estaciones WHERE id = ? AND ubicacion = ? AND registrada = 1",
                   (ws_id, ubicacion))
    fila = cursor.fetchone()
    conn.close()
    # Si no hay fila, o el id no existe, o la ubicación no coincide, o está dada de baja
    return fila is not None


# Cambia el estado de una estación (DISPONIBLE, REGANDO, AVERIADA...)
def actualizar_estado_estacion(ws_id, nuevo_estado):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("UPDATE estaciones SET estado = ? WHERE id = ?", (nuevo_estado, ws_id))
    conn.commit()
    conn.close()


# Devuelve el estado de una estación, o None si no existe
def get_estado_estacion(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT estado FROM estaciones WHERE id = ?", (ws_id,))
    fila = cursor.fetchone()
    conn.close()
    return fila[0] if fila else None


# Suma los litros de un riego terminado al total de la estación.
# La suma la hace SQLite en una sola sentencia (litros_totales = litros_totales + ?),
# así no hay que leer el valor, sumarlo en Python y volver a escribirlo: si dos
# hilos lo hicieran a la vez, uno podría pisar la suma del otro.
# Devuelve True si ha sumado algo y False si no (litros no válidos o estación que no existe)
def sumar_litros(ws_id, litros):
    try:
        litros = float(litros)
    except (TypeError, ValueError):
        return False   # el engine mandó None o algo que no es un número
    if litros <= 0:
        return False   # nada que sumar (y un negativo restaría)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("UPDATE estaciones SET litros_totales = litros_totales + ? WHERE id = ?",
                   (litros, ws_id))
    sumado = cursor.rowcount == 1   # filas cambiadas: 0 si la estación no existe
    conn.commit()
    conn.close()
    return sumado


# ------------------------------------------------------------
#  Altas de estaciones y operarios (desde la consola o la web)
# ------------------------------------------------------------

# Si la estación no existe la crea en DESCONECTADA; si ya existe le cambia
# la ubicación. Devuelve "creada" o "actualizada" para mostrarlo en pantalla
def alta_estacion(ws_id, ubicacion):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM estaciones WHERE id = ?", (ws_id,))
    if cursor.fetchone():
        cursor.execute("UPDATE estaciones SET ubicacion = ? WHERE id = ?", (ubicacion, ws_id))
        resultado = "actualizada"
    else:
        # Se crea sin registrar: para autenticarse tendrá que darse de alta en el Registry
        cursor.execute("INSERT INTO estaciones (id, ubicacion, estado, registrada) VALUES (?, ?, 'DESCONECTADA', 0)",
                       (ws_id, ubicacion))
        resultado = "creada"
    conn.commit()
    conn.close()
    return resultado


# Igual que la anterior pero para operarios. Devuelve "creado" o "actualizado"
def alta_operario(op_id, nombre):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM operarios WHERE id = ?", (op_id,))
    if cursor.fetchone():
        cursor.execute("UPDATE operarios SET nombre = ? WHERE id = ?", (nombre, op_id))
        resultado = "actualizado"
    else:
        cursor.execute("INSERT INTO operarios (id, nombre) VALUES (?, ?)", (op_id, nombre))
        resultado = "creado"
    conn.commit()
    conn.close()
    return resultado


# Litros regados en total por cada estación: {"WS-01": 23.5, ...}
# Va aparte de get_estaciones() para no cambiar sus 3 campos, que se usan en muchos sitios
def get_litros_totales():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id, litros_totales FROM estaciones")
    filas = cursor.fetchall()
    conn.close()
    return {ws_id: (litros or 0.0) for ws_id, litros in filas}


# ------------------------------------------------------------
#  Registry: alta, consulta y baja de estaciones
# ------------------------------------------------------------

# Alta de una estación en el Registry, o token nuevo si ya existía. Guarda la sal
# y el hash del token (en hex) y la hora en que se da (fecha_token). Devuelve:
#   "creada"      -> no existía y se ha creado (DESCONECTADA hasta que se conecte)
#   "reactivada"  -> existía pero estaba dada de baja; vuelve a estar registrada
#   "token_nuevo" -> ya estaba registrada: su token anterior se sustituye por este
# No se lee primero y luego se escribe, porque si llegan dos altas iguales a la
# vez las dos verían "no existe". Se intenta directamente y se mira el resultado
def registrar_estacion(ws_id, ubicacion, sal_hex, hash_hex):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    ahora = time.time()
    cursor.execute("SELECT registrada FROM estaciones WHERE id = ?", (ws_id,))
    fila = cursor.fetchone()
    if fila is None:
        cursor.execute("INSERT INTO estaciones (id, ubicacion, estado, registrada, sal, hash_token, fecha_token) "
                       "VALUES (?, ?, 'DESCONECTADA', 1, ?, ?, ?)", (ws_id, ubicacion, sal_hex, hash_hex, ahora))
        resultado = "creada"
    else:
        cursor.execute("UPDATE estaciones SET registrada = 1, ubicacion = ?, sal = ?, hash_token = ?, "
                       "fecha_token = ? WHERE id = ?", (ubicacion, sal_hex, hash_hex, ahora, ws_id))
        resultado = "token_nuevo" if fila[0] else "reactivada"
    conn.commit()
    conn.close()
    return resultado


# Datos de registro de una estación: (id, ubicacion, registrada) o None si no existe
def get_registro_estacion(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id, ubicacion, registrada FROM estaciones WHERE id = ?", (ws_id,))
    fila = cursor.fetchone()
    conn.close()
    if not fila:
        return None
    return (fila[0], fila[1], bool(fila[2]))


# Token de una estación registrada: {"sal", "hash", "segundos"} (los segundos que
# han pasado desde que se dio, con el reloj de la base de datos), o None si no
# tiene token (no se ha registrado, o ya lo usó o caducó). Con WM_BD será
# GET /estaciones/{id}/token
def get_token(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT sal, hash_token, fecha_token FROM estaciones WHERE id = ? AND registrada = 1", (ws_id,))
    fila = cursor.fetchone()
    conn.close()
    if not fila or not fila[0] or not fila[1]:
        return None
    segundos = time.time() - fila[2] if fila[2] is not None else float("inf")   # sin fecha: como caducado
    return {"sal": fila[0], "hash": fila[1], "segundos": segundos}


# Borra el token de una estación (al usarlo, porque es de un solo uso, o al
# caducar). Con WM_BD será DELETE /estaciones/{id}/token
def borrar_token(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("UPDATE estaciones SET sal = NULL, hash_token = NULL, fecha_token = NULL WHERE id = ?", (ws_id,))
    conn.commit()
    conn.close()


# Guarda la clave simétrica de una estación (o None para borrarla)
def guardar_clave_ws(ws_id, clave):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("UPDATE estaciones SET clave = ? WHERE id = ?", (clave, ws_id))
    conn.commit()
    conn.close()


# Guarda la clave pública de la Central (PEM). Con WM_BD será PUT /central/publica.
# INSERT OR REPLACE con id = 1: si ya había una, la sustituye
def guardar_clave_publica_central(pem):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("INSERT OR REPLACE INTO central (id, clave_publica) VALUES (1, ?)", (pem,))
    conn.commit()
    conn.close()


# La clave pública de la Central (PEM), o None si todavía no se ha guardado.
# Con WM_BD será GET /central/publica
def obtener_clave_publica_central():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT clave_publica FROM central WHERE id = 1")
    fila = cursor.fetchone()
    conn.close()
    return fila[0] if fila and fila[0] else None


# Borra la clave simétrica de una estación (revocar). Con WM_BD será
# DELETE /estaciones/{id}/clave. True si tenía clave
def borrar_clave_ws(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("UPDATE estaciones SET clave = NULL WHERE id = ? AND clave IS NOT NULL", (ws_id,))
    hecho = cursor.rowcount == 1
    conn.commit()
    conn.close()
    return hecho


# La clave simétrica de una estación (texto Fernet), o None si no tiene.
# La usa el resto de la Central para cifrar y descifrar sus mensajes
def obtener_clave_ws(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT clave FROM estaciones WHERE id = ? AND registrada = 1", (ws_id,))
    fila = cursor.fetchone()
    conn.close()
    return fila[0] if fila and fila[0] else None


# Baja en el Registry. No borra la fila (así se conservan sus litros y su
# historia): solo la marca como no registrada. True si se ha dado de baja,
# False si no existía o ya estaba de baja
def baja_estacion(ws_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    # Se borra también el hash: ese token ya no vale para nada aunque alguien lo tenga
    cursor.execute("UPDATE estaciones SET registrada = 0, sal = NULL, hash_token = NULL, fecha_token = NULL, "
                   "clave = NULL WHERE id = ? AND registrada = 1", (ws_id,))
    hecho = cursor.rowcount == 1
    conn.commit()
    conn.close()
    return hecho


# Ids de las estaciones registradas, para el panel
def get_registradas():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM estaciones WHERE registrada = 1")
    ids = {fila[0] for fila in cursor.fetchall()}
    conn.close()
    return ids


# True si el operario está dado de alta
def existe_operario(op_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM operarios WHERE id = ?", (op_id,))
    fila = cursor.fetchone()
    conn.close()
    return fila is not None


# ------------------------------------------------------------
#  Pruebas rápidas: python3 db_manager.py
# ------------------------------------------------------------
if __name__ == "__main__":
    init_db()

    print("\n--- PRUEBA 1: Autenticación ---")
    ok = autenticar_estacion("WS-01", "River Park")
    fail = autenticar_estacion("WS-01", "Ubicacion Falsa")
    print(f"Prueba WS-01 con 'River Park' (debe dar True): {ok}")
    print(f"Prueba WS-01 con 'Ubicacion Falsa' (debe dar False): {fail}")

    print("\n--- PRUEBA 2: Actualización de estado ---")
    print("Cambiando WS-01 a DISPONIBLE...")
    actualizar_estado_estacion("WS-01", "DISPONIBLE")

    for est in get_estaciones():
        if est[0] == "WS-01":
            print(f"Nuevo estado en BD para WS-01: {est[2]} (debe ser DISPONIBLE)")

    # La dejamos otra vez en DESCONECTADA
    actualizar_estado_estacion("WS-01", "DESCONECTADA")
    print("Estado restaurado a DESCONECTADA.")
