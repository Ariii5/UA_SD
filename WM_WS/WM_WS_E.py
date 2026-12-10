# WM_WS_E.py - Engine de la estación de riego
# Simula la electroválvula y el caudalímetro. Contesta OK/KO al Monitor y
# recibe órdenes de la Central por Kafka (cifradas).
# Teclas: k = avería | o = reparar | a <seg> = riego manual | p = parar
# Uso: py WM_WS_E.py <ip_broker:puerto> <ip_monitor> <puerto_monitor>
import sys
import socket
import threading
import time
import random
import json
import signal
import os
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
from cifrado import cifrar, descifrar
import logging
logging.getLogger("kafka").addHandler(logging.NullHandler())   # que Kafka no llene la pantalla

simular_fuga = False        # True al pulsar k: contestamos KO
monitor_conectado = False   # sin Monitor no se riega

# Topics de Kafka
TOPIC_TELEMETRIA = "wm_telemetria"   # Engine -> Central y operarios
TOPIC_ORDENES = "wm_ordenes"         # Central -> Engine (ABRIR, CERRAR)
TOPIC_SOLICITUDES = "wm_solicitudes" # Engine -> Central (riego manual) y LATIDO_FO de los operarios
TOPIC_RESPUESTAS = "wm_respuestas"   # Central -> quien pidió el riego (y el LATIDO)

MAX_ANTIGUEDAD_ORDEN = 4    # las órdenes con más de 4 s se ignoran
MAX_ANTIGUEDAD_KAFKA = 30   # mensajes más viejos se tiran sin avisar
TIMEOUT_FO = 6              # segundos sin latido del operario
latidos_fo = {}             # último latido de cada operario
aviso_sin_clave = False     # para no repetir el aviso de "sin clave"
desfase_central = 0.0       # diferencia entre nuestro reloj y el de la Central
producer = None             # productor de Kafka
ws_id = None                # nuestro ID (nos lo dice el Monitor)
ultimo_latido = time.time() # última vez que recibimos el LATIDO de Central
ESPERA_RESPUESTA = 5        # segundos esperando la respuesta a un riego manual
peticion_pendiente = None   # hora del último "a N" aún sin respuesta
aviso_no_comprensible = False  # ya se ha avisado en esta petición
comunicacion_rota = False      # hubo aviso y aún no ha llegado nada bueno de Central
MSG_NO_COMPRENSIBLE = "[ENGINE] Mensajes con WM_Central no comprensibles."


# Avisa (una vez por petición) de que no entendemos a la Central
def avisar_no_comprensible():
    global aviso_no_comprensible, comunicacion_rota
    comunicacion_rota = True
    if not aviso_no_comprensible:
        print("\n" + MSG_NO_COMPRENSIBLE)
        aviso_no_comprensible = True


# Llega algo bien descifrado: si habíamos avisado, lo decimos
def comunicacion_ok():
    global aviso_no_comprensible, comunicacion_rota
    if comunicacion_rota:
        print("\n[ENGINE] Comunicación con WM_Central restablecida.")
        comunicacion_rota = False
    aviso_no_comprensible = False

# Carpeta de datos (clave y riego en curso)
DIR_DATOS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "datos")


# Publica un mensaje cifrado en Kafka: {"ws_id", "cifrado"}. False si no se puede
def publicar(topic, mensaje):
    global aviso_sin_clave
    mensaje["ws_id"] = ws_id
    mensaje["ts"] = time.time()
    clave = leer_clave()
    if not clave:
        if not aviso_sin_clave:
            print("[ENGINE] Sin clave de cifrado (¿el Monitor se ha autenticado?): no se puede enviar nada a CENTRAL.")
            aviso_sin_clave = True
        return False
    aviso_sin_clave = False
    try:
        producer.send(topic, key=ws_id, value={"ws_id": ws_id, "cifrado": cifrar(clave, mensaje)})
        return True
    except Exception as e:
        print(f"[ENGINE] Error publicando en Kafka: {e}")
        return False


# Clave de la estación (se lee del fichero cada vez, o de WM_CLAVE_PRUEBA)
def leer_clave():
    try:
        with open(os.path.join(DIR_DATOS, f"clave_{ws_id}.key"), encoding="utf-8") as f:
            clave = f.read().strip()
        if clave:
            return clave
    except OSError:
        pass
    return os.environ.get("WM_CLAVE_PRUEBA")



# --- Fichero del riego en curso (para no perder lo regado) ---
def fichero_estado():
    return os.path.join(DIR_DATOS, f"riego_{ws_id}.json")


# Escribe en un .tmp y lo renombra (así nunca queda a medias)
def guardar_estado(datos):
    os.makedirs(DIR_DATOS, exist_ok=True)
    tmp = fichero_estado() + ".tmp"
    with open(tmp, "w") as f:
        json.dump(datos, f)
    os.replace(tmp, fichero_estado())


def borrar_estado():
    try:
        os.remove(fichero_estado())
    except FileNotFoundError:
        pass


# Al arrancar: si hay un riego a medias guardado, mandamos su FIN a Central
def recuperar_riego():
    try:
        with open(fichero_estado()) as f:
            datos = json.load(f)
    except (FileNotFoundError, ValueError):
        return
    print(f"[ENGINE] Riego interrumpido encontrado ({datos['litros']} l). Enviando estado final a CENTRAL...")
    if not publicar(TOPIC_TELEMETRIA, {"tipo": "FIN", "motivo": "RECUPERADO_TRAS_CAIDA",
                                       "duracion": datos["duracion"], "litros": datos["litros"],
                                       "op_id": datos["op_id"], "req_id": datos["req_id"]}):
        print("[ENGINE] No se pudo enviar el estado final; se reintentará en el próximo arranque.")
        return   # sin borrar el fichero, para no perder los litros
    try:
        producer.flush(timeout=5)
        borrar_estado()
    except Exception:
        print("[ENGINE] No se pudo enviar el estado final; se reintentará en el próximo arranque.")



# --- Electroválvula y caudalímetro ---
CAUDAL_NOMINAL = 12.0   # litros por minuto

# 'riego' lo usan varios hilos: siempre con el lock
lock = threading.Lock()
riego = {
    "valvula_abierta": False,
    "inicio": 0.0,        # momento en que se abrió
    "duracion_max": 0,    # segundos que tiene que durar
    "caudal": 0.0,        # litros/minuto ahora mismo
    "volumen": 0.0,       # litros acumulados
    "op_id": None,        # operario que pidió el riego
    "req_id": None,       # id de la petición
}


# Abre la válvula si se puede. Devuelve (True, "") o (False, motivo)
def abrir_valvula(duracion, op_id=None, req_id=None):
    with lock:
        if not monitor_conectado:
            return False, "La estación está averiada (sin monitor)"
        if simular_fuga:
            return False, "La estación tiene una fuga/avería"
        if riego["valvula_abierta"]:
            return False, f"La estación ya está regando (operario {riego['op_id']})"
        riego["valvula_abierta"] = True
        riego["inicio"] = time.time()
        riego["duracion_max"] = duracion
        riego["caudal"] = 0.0
        riego["volumen"] = 0.0
        riego["op_id"] = op_id
        riego["req_id"] = req_id
    print(f"\n[ENGINE] >>> ELECTROVÁLVULA ABIERTA (operario {op_id}, límite {duracion}s)")
    # Avisamos a la Central de que hemos abierto
    publicar(TOPIC_TELEMETRIA, {"tipo": "INICIO", "duracion_max": duracion,
                                "op_id": op_id, "req_id": req_id})
    threading.Thread(target=bucle_caudalimetro, daemon=True).start()
    return True, ""


# Cierra la válvula y publica el FIN
def cerrar_valvula(motivo):
    with lock:
        if not riego["valvula_abierta"]:
            return   # ya estaba cerrada: no mandamos otro FIN
        riego["valvula_abierta"] = False
        riego["caudal"] = 0.0
        duracion = round(time.time() - riego["inicio"], 1)
        litros = round(riego["volumen"], 2)
        op_id = riego["op_id"]
        req_id = riego["req_id"]
    print(f"\n[ENGINE] <<< ELECTROVÁLVULA CERRADA. Motivo: {motivo} | "
          f"Duración: {duracion}s | Litros: {litros}")
    publicar(TOPIC_TELEMETRIA, {"tipo": "FIN", "motivo": motivo,
                                "duracion": duracion, "litros": litros,
                                "op_id": op_id, "req_id": req_id})
    borrar_estado()
    try:
        producer.flush(timeout=3)   # que el FIN salga ya
    except Exception:
        # Si Kafka va lento, el FIN sale más tarde
        print("[ENGINE] Aviso: Kafka tarda en confirmar el FIN; se reintentará automáticamente.")


# Hilo: cada segundo mide el caudal, suma litros, lo guarda y lo publica
def bucle_caudalimetro():
    while True:
        time.sleep(1)
        with lock:
            if not riego["valvula_abierta"]:
                return
            # Caudal de unos 12 l/min con un poco de variación
            caudal = round(CAUDAL_NOMINAL + random.uniform(-1.5, 1.5), 2)
            riego["caudal"] = caudal
            riego["volumen"] += caudal / 60      # litros en 1 segundo
            volumen = riego["volumen"]
            transcurrido = time.time() - riego["inicio"]
            limite = riego["duracion_max"]
            op_id = riego["op_id"]
            req_id = riego["req_id"]
            guardar_estado({"op_id": op_id, "req_id": req_id, "litros": round(volumen, 2),
                            "duracion": round(transcurrido, 1)})
        publicar(TOPIC_TELEMETRIA, {"tipo": "TELEMETRIA", "caudal": caudal,
                                    "volumen": round(volumen, 2),
                                    "transcurrido": round(transcurrido, 1),
                                    "op_id": op_id, "req_id": req_id})
        print(f"[ENGINE] Regando | caudal {caudal:5.2f} l/min | "
              f"acumulado {volumen:7.2f} l | {transcurrido:4.1f}/{limite}s")
        if transcurrido >= limite:
            cerrar_valvula("TIEMPO_LIMITE")
            return



# --- Teclado (en su propio hilo) ---
def keyboard_listener():
    global simular_fuga, peticion_pendiente, aviso_no_comprensible
    while True:
        try:
            cmd = input().strip().lower()
        except EOFError:   # sin teclado
            return
        if cmd == 'k':
            # Avería: cortamos el riego y contestaremos KO
            simular_fuga = True
            print("\n[ENGINE] ¡FALLO FORZADO! En el próximo pulso de salud se enviará 'KO'...\n")
            cerrar_valvula("FUGA")
        elif cmd.startswith('a'):
            # Riego manual: se lo pedimos a la Central como un operario
            if not monitor_conectado:
                print("[ENGINE] ESTACIÓN AVERIADA: sin monitor. No se admiten riegos.")
                continue
            partes = cmd.split()
            duracion = 10
            if len(partes) > 1 and partes[1].isdigit():
                duracion = int(partes[1])
            publicar(TOPIC_SOLICITUDES, {"tipo": "SOLICITUD",
                                         "req_id": f"MAN-{ws_id}-{int(time.time())}",
                                         "op_id": f"MANUAL-{ws_id}",
                                         "duracion": duracion})
            print(f"[ENGINE] Petición de riego manual ({duracion}s) enviada a CENTRAL...")
            peticion_pendiente = time.time()   # si no contesta en 5 s, avisamos
            aviso_no_comprensible = False      # el aviso sale una vez por petición
        elif cmd == 'p':
            cerrar_valvula("PARADA_MANUAL")
        elif cmd == 'o':
            simular_fuga = False
            print("\n[ENGINE] Avería reparada. En el próximo pulso de salud se enviará 'OK'.\n")



# --- Órdenes de la Central por Kafka ---

# True si el mensaje es viejo (más de 30 s o anterior a nuestra clave actual)
def mensaje_viejo(msg):
    if msg.timestamp is None or msg.timestamp < 0:
        return False
    # Hora del mensaje pasada a nuestro reloj
    hora = msg.timestamp / 1000 + desfase_central
    if time.time() - hora > MAX_ANTIGUEDAD_KAFKA:
        return True
    try:
        hora_clave = os.path.getmtime(os.path.join(DIR_DATOS, f"clave_{ws_id}.key"))
        return hora < hora_clave - 1
    except OSError:
        return False


# Hilo: lee órdenes (ABRIR, CERRAR), respuestas y latidos de Kafka
def escuchar_ordenes(broker):
    global ultimo_latido, desfase_central, peticion_pendiente
    consumer = KafkaConsumer(
        bootstrap_servers=[broker],
        group_id=f"wm_engine_{ws_id}",   # un grupo para cada estación
        auto_offset_reset="latest",      # solo mensajes nuevos
        enable_auto_commit=False,        # sin offsets guardados: no relee lo viejo
        metadata_max_age_ms=3000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    consumer.subscribe([TOPIC_ORDENES, TOPIC_RESPUESTAS, TOPIC_SOLICITUDES])
    # Al arrancar saltamos al final: no queremos órdenes antiguas
    limite = time.time() + 30
    while not consumer.assignment() and time.time() < limite:
        consumer.poll(timeout_ms=200)
    if consumer.assignment():
        consumer.seek_to_end(*consumer.assignment())
        for tp in consumer.assignment():
            consumer.position(tp)
    while True:
        lotes = consumer.poll(timeout_ms=500)
        for registros in lotes.values():
            for msg in registros:
                orden = msg.value
                if mensaje_viejo(msg):
                    continue
                if msg.topic == TOPIC_SOLICITUDES:
                    # Aquí solo nos interesa el latido de los operarios
                    if orden.get("tipo") == "LATIDO_FO":
                        latidos_fo[orden.get("op_id")] = time.time()
                    continue
                if msg.topic == TOPIC_RESPUESTAS and orden.get("tipo") == "LATIDO":
                    ultimo_latido = time.time()
                    # Con la hora de la Central calculamos el desfase de relojes
                    desfase_central = time.time() - orden.get("ts", time.time())
                    continue
                if orden.get("ws_id") != ws_id or "cifrado" not in orden:
                    continue        # es para otra estación
                orden = descifrar(leer_clave(), orden["cifrado"])
                if orden is None:
                    peticion_pendiente = None   # ya hemos avisado
                    avisar_no_comprensible()
                    continue
                comunicacion_ok()
                if msg.topic == TOPIC_RESPUESTAS:
                    if orden.get("op_id") == f"MANUAL-{ws_id}":
                        peticion_pendiente = None   # respuesta a nuestro riego manual
                        print(f"[ENGINE] CENTRAL ({orden.get('tipo')}): {orden.get('mensaje')}")
                    continue
                # Antigüedad de la orden con la hora de la Central
                hora_central = time.time() - desfase_central
                antiguedad = hora_central - orden.get("ts", 0)
                if antiguedad > MAX_ANTIGUEDAD_ORDEN:
                    continue        # orden demasiado vieja
                procesar_orden(orden)


# Hilo: avisa si la Central deja de mandar su LATIDO más de 6 s
def vigilar_central():
    global peticion_pendiente
    caida = False
    while True:
        time.sleep(1)
        # Riego manual sin respuesta y Central viva: no nos ha entendido
        if peticion_pendiente:
            sin_respuesta = time.time() - peticion_pendiente > ESPERA_RESPUESTA
            central_viva = time.time() - ultimo_latido <= 6
            if sin_respuesta and central_viva:
                peticion_pendiente = None
                avisar_no_comprensible()
        if time.time() - ultimo_latido > 6:
            if not caida:
                print("\n[ENGINE] X Imposible conectar con WM_Central / gestor de colas.")
                caida = True
        elif caida:
            print("\n[ENGINE]  WM_Central vuelve a estar disponible.")
            caida = False


# Hilo: avisa si el operario del riego deja de mandar su latido (el riego sigue)
def vigilar_fo():
    avisado = None   # operario del que ya hemos avisado
    while True:
        time.sleep(1)
        with lock:
            if riego["valvula_abierta"]:
                op = riego["op_id"]
            else:
                op = None
            inicio = riego["inicio"]
        # Los riegos de Central y los manuales no tienen operario
        if not op or op == "CENTRAL" or op.startswith("MANUAL-"):
            avisado = None
            continue
        # Sin latidos todavía, contamos desde que se abrió la válvula
        ultimo = max(latidos_fo.get(op, 0), inicio)
        if time.time() - ultimo > TIMEOUT_FO:
            if avisado != op:
                print(f"\n[ENGINE] X El operario {op} no da señales de vida. El riego continúa.")
                avisado = op
        elif avisado == op:
            print(f"\n[ENGINE]  El operario {op} vuelve a estar disponible.")
            avisado = None


def procesar_orden(orden):
    tipo = orden.get("tipo")
    if tipo == "ABRIR":
        print(f"\n[ENGINE] Orden de CENTRAL: ABRIR (operario {orden.get('op_id')})")
        ok, motivo = abrir_valvula(int(orden.get("duracion", 10)),
                                   orden.get("op_id"), orden.get("req_id"))
        if not ok:
            # No hemos podido abrir: se lo decimos a la Central
            print(f"[ENGINE] Rechazada: {motivo}")
            publicar(TOPIC_TELEMETRIA, {"tipo": "RECHAZO", "motivo": motivo,
                                        "op_id": orden.get("op_id"),
                                        "req_id": orden.get("req_id")})
    elif tipo == "CERRAR":
        print(f"\n[ENGINE] Orden de CENTRAL: CERRAR")
        cerrar_valvula(orden.get("motivo", "ORDEN_CENTRAL"))


# Cierra la válvula si se cierra la ventana o se para el proceso
def instalar_cierre_ventana():
    if sys.platform == "win32":
        # Windows: hay que registrarse con SetConsoleCtrlHandler
        import ctypes
        CTRL_CLOSE_EVENT = 2       # código de la X de la ventana
        TipoManejador = ctypes.WINFUNCTYPE(ctypes.c_int, ctypes.c_uint)

        def manejador(evento):
            if evento == CTRL_CLOSE_EVENT:
                cerrar_valvula("CIERRE_VENTANA")
                return 1
            return 0               # lo demás lo gestiona Python

        # Global para que Python no lo borre
        global _manejador_windows
        _manejador_windows = TipoManejador(manejador)
        ctypes.windll.kernel32.SetConsoleCtrlHandler(_manejador_windows, True)
    else:
        # Linux / Mac / Docker: SIGHUP (cerrar ventana) y SIGTERM (docker stop)
        def manejador_senal(signum, frame):
            if signum == signal.SIGHUP:
                motivo = "CIERRE_VENTANA"
            else:
                motivo = "PROCESO_DETENIDO"
            cerrar_valvula(motivo)
            sys.exit(0)
        signal.signal(signal.SIGHUP, manejador_senal)
        signal.signal(signal.SIGTERM, manejador_senal)


# Si perdemos el Monitor, lo intentamos cada 3 s hasta que vuelva
def reconectar_monitor(ip, puerto):
    while True:
        time.sleep(3)
        try:
            s = socket.create_connection((ip, puerto), timeout=3)
            s.settimeout(5)
            if s.recv(1024).decode("utf-8").startswith("ID#"):   # saludo del Monitor
                s.settimeout(1.0)
                return s
            s.close()
        except OSError:   # el Monitor aún no está
            pass
        print(f"[ENGINE] Monitor no disponible en {ip}:{puerto}. Reintentando en 3 s...")



# --- Programa principal ---
if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Uso: py WM_WS_E.py <ip_broker:puerto> <ip_monitor> <puerto_monitor>")
        print("Ejemplo: py WM_WS_E.py localhost:9092 127.0.0.1 5001")
        sys.exit(1)

    broker = sys.argv[1]
    ip_monitor = sys.argv[2]
    puerto_monitor = int(sys.argv[3])

    print("=" * 50)
    print("      SIMULADOR DEL MOTOR (WM_WS_E)")
    print("=" * 50)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        # 1. Nos conectamos al Monitor y nos dice qué estación somos
        sock.connect((ip_monitor, puerto_monitor))
        print(f"[ENGINE] Conectado al Monitor en {ip_monitor}:{puerto_monitor}")
        primera = sock.recv(1024).decode("utf-8").strip()
        if not primera.startswith("ID#"):
            print(f"[ENGINE] Error: esperaba ID#<id> y llegó {primera!r}")
            sys.exit(1)
        ws_id = primera.split("#", 1)[1]
        print(f"[ENGINE] Estación asignada: {ws_id}")
        monitor_conectado = True

        # 2. Conexión con Kafka
        try:
            producer = KafkaProducer(
                bootstrap_servers=[broker],
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
                max_block_ms=3000,
            )
        except NoBrokersAvailable:
            print(f"[ENGINE] Error: no hay ningún Kafka escuchando en {broker}")
            sys.exit(1)
        print(f"[ENGINE] Conectado a Kafka en {broker}")
        recuperar_riego()   # por si nos caímos a mitad de un riego

        # 3. Hilos: órdenes de Central y vigilancia del latido
        threading.Thread(target=escuchar_ordenes, args=(broker,), daemon=True).start()
        ultimo_latido = time.time()
        threading.Thread(target=vigilar_central, daemon=True).start()
        threading.Thread(target=vigilar_fo, daemon=True).start()

        # Cerrar la ventana cierra la válvula de forma ordenada
        instalar_cierre_ventana()

        print("[ENGINE] Respondiendo 'OK' a los pulsos de salud.")
        print(f"[ENGINE] PID: {os.getpid()}")
        print("[ENGINE] Teclas: k = avería | o = reparar avería | a <seg> = pedir riego manual a CENTRAL | p = parar riego\n")

        threading.Thread(target=keyboard_listener, daemon=True).start()

        # 4. Bucle principal: contestar a los HEALTH? del Monitor
        sock.settimeout(1.0)   # así Ctrl+C funciona también en Windows
        while True:
            try:
                data = sock.recv(1024)
            except socket.timeout:
                continue
            except OSError:
                data = b""
            if not data:
                # Se ha caído el Monitor: cortamos el riego y esperamos a que vuelva
                monitor_conectado = False
                print("\n[ENGINE] ESTACIÓN AVERIADA: se ha perdido el Monitor.")
                cerrar_valvula("MONITOR_CAIDO")
                sock.close()
                sock = reconectar_monitor(ip_monitor, puerto_monitor)
                monitor_conectado = True
                print("[ENGINE] Monitor recuperado. Estación operativa.")
                continue

            if data == b"HEALTH?":
                try:
                    if simular_fuga:
                        sock.sendall(b"KO")
                        print("[ENGINE] Enviado: KO -> Avería reportada.")
                    else:
                        sock.sendall(b"OK")
                except OSError:
                    # El Monitor ya había cerrado: en la siguiente vuelta nos reconectamos
                    continue
    except ConnectionRefusedError:
        print(f"[ENGINE] Error: El Monitor no está escuchando en {ip_monitor}:{puerto_monitor}")
    except KeyboardInterrupt:
        print("\n[ENGINE] Detenido con Ctrl+C.")
    except Exception as e:
        print(f"[ENGINE] Desconexión: {e}")
    finally:
        # Pase lo que pase, nunca dejamos el agua abierta al salir
        if producer:
            cerrar_valvula("PROCESO_DETENIDO")
            try:
                producer.close(timeout=3)   # envía lo pendiente y suelta la conexión con Kafka
            except Exception:
                pass
        sock.close()