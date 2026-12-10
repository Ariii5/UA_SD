# ============================================================
#  WM_WS_E.py - Engine de la estación de riego
#
#  Simula la electroválvula y el caudalímetro de la estación:
#   - Contesta OK o KO a los HEALTH? del monitor (por socket)
#   - Cuando Central le manda ABRIR (por Kafka) abre la válvula y cada
#     segundo publica el caudal y los litros que lleva
#   - Cierra cuando se acaba el tiempo, cuando Central manda CERRAR,
#     al pulsar una tecla o si se cierra el programa
#   - Avisa por su terminal si el operario del riego en curso deja de dar señales
#   - Todo lo que se cruza con Central por Kafka va cifrado con la clave de
#     la estación (fichero datos/clave_WS-XX.key, que escribe el Monitor)
#
#  Teclas: k = avería | o = reparar | a <seg> = riego manual | p = parar
#
#  Uso: py WM_WS_E.py <ip_broker:puerto> <ip_monitor> <puerto_monitor>
#  Ej.: py WM_WS_E.py localhost:9092 127.0.0.1 5001
# ============================================================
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
logging.getLogger("kafka").addHandler(logging.NullHandler())   # para que kafka-python no llene la pantalla de avisos

simular_fuga = False        # True al pulsar k: contestamos KO al monitor
monitor_conectado = False   # sin monitor la estación está averiada y no riega

# Topics de Kafka
TOPIC_TELEMETRIA = "wm_telemetria"   # Engine -> Central y operarios
TOPIC_ORDENES = "wm_ordenes"         # Central -> Engine (ABRIR, CERRAR)
TOPIC_SOLICITUDES = "wm_solicitudes" # Engine -> Central (riego manual desde la estación). También llega el LATIDO_FO de los operarios
TOPIC_RESPUESTAS = "wm_respuestas"   # Central -> quien pidió el riego (y el LATIDO)

MAX_ANTIGUEDAD_ORDEN = 4    # las órdenes con más de 4 s se ignoran
MAX_ANTIGUEDAD_KAFKA = 30   # cualquier mensaje de Kafka más viejo se descarta sin avisar
TIMEOUT_FO = 6              #segundos sin latido del operario para avisar de que ha caído
latidos_fo = {}             #última vez que llegó el latido de cada operario: {"FO-01": hora}
aviso_sin_clave = False     #para no repetir el aviso de "sin clave" cada segundo
desfase_central = 0.0       # segundos que nuestro reloj va por delante del de Central (se calcula con su LATIDO)
producer = None             # productor de Kafka, se crea en el main
ws_id = None                # nuestro ID, nos lo dice el monitor al conectarnos
ultimo_latido = time.time() # última vez que recibimos el LATIDO de Central
ESPERA_RESPUESTA = 5        # segundos esperando la respuesta a un riego manual
peticion_pendiente = None   # hora del último "a N" aún sin respuesta
aviso_no_comprensible = False  # ya se ha avisado en esta petición
comunicacion_rota = False      # hubo aviso y aún no ha llegado nada bueno de Central
MSG_NO_COMPRENSIBLE = "[ENGINE] Mensajes con WM_Central no comprensibles."


# Avisa (una vez) de que no nos entendemos con Central (clave mala)
def avisar_no_comprensible():
    global aviso_no_comprensible, comunicacion_rota
    comunicacion_rota = True
    if not aviso_no_comprensible:
        print("\n" + MSG_NO_COMPRENSIBLE)
        aviso_no_comprensible = True


# Ha llegado algo de Central bien descifrado: si habíamos avisado, lo decimos
def comunicacion_ok():
    global aviso_no_comprensible, comunicacion_rota
    if comunicacion_rota:
        print("\n[ENGINE] Comunicación con WM_Central restablecida.")
        comunicacion_rota = False
    aviso_no_comprensible = False

# Carpeta donde guardamos lo que llevamos regado, por si el programa muere a mitad
DIR_DATOS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "datos")


#Publica un mensaje en Kafka añadiéndole nuestro ID y la hora
#Va cifrado dentro de un sobre {"ws_id", "cifrado"}: el ws_id va a la vista
#para que Central sepa con qué clave descifrarlo. Devuelve False si no se ha podido
def publicar(topic, mensaje): #se llama cada segundo, si esperan la confirmación con flush, el caudalimetro se retrasaria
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


#Clave de cifrado de la estación. Se lee del fichero cada vez que se usa,
#así si alguien la cambia se nota al momento sin reiniciar. Para probar sin
#Monitor autenticado, la variable de entorno WM_CLAVE_PRUEBA. Nunca va en el código
def leer_clave():
    try:
        with open(os.path.join(DIR_DATOS, f"clave_{ws_id}.key"), encoding="utf-8") as f:
            clave = f.read().strip()
        if clave:
            return clave
    except OSError:
        pass
    return os.environ.get("WM_CLAVE_PRUEBA")



#  Fichero del riego en curso (para no perder lo regado)
# Mientras riega, cada segundo guardamos en datos/riego_WS-XX.json lo que
# llevamos. Si el programa muere de golpe, al volver a arrancar lo leemos y
# mandamos a Central el final de ese riego
def fichero_estado():
    return os.path.join(DIR_DATOS, f"riego_{ws_id}.json")


# Primero se escribe en un .tmp y luego se renombra: así nunca queda un
# fichero a medias si el programa se corta justo mientras escribe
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
        return #sin borrar el fichero, para no perder los litros
    try:
        producer.flush(timeout=5) #es importante que llegue para borrar el estado
        borrar_estado()
    except Exception:
        print("[ENGINE] No se pudo enviar el estado final; se reintentará en el próximo arranque.")



#Electroválvula y caudalímetro
CAUDAL_NOMINAL = 12.0   # litros por minuto con la válvula abierta

# 'riego' lo tocan varios hilos (órdenes de Kafka, teclado, caudalímetro),
# así que siempre se usa con el lock
lock = threading.Lock()
riego = {
    "valvula_abierta": False,
    "inicio": 0.0,        # momento en que se abrió
    "duracion_max": 0,    # segundos que tiene que durar
    "caudal": 0.0,        # litros/minuto ahora mismo
    "volumen": 0.0,       # litros acumulados
    "op_id": None,        # operario que pidió el riego
    "req_id": None,       # id de la petición, para que Central sepa de qué riego hablamos
}


# Abre la válvula si se puede. Devuelve (True, "") o (False, motivo del rechazo)
def abrir_valvula(duracion, op_id=None, req_id=None):
    with lock: #permite operar sobre riego, cuando deja la función, libera la llave lock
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
    print(f"\n[ENGINE] >>> ELECTROVÁLVULA ABIERTA (operario {op_id}, límite {duracion}s)") #aqui se suelta la llave
    # Avisamos a Central de que hemos abierto (con esto autoriza al operario)
    publicar(TOPIC_TELEMETRIA, {"tipo": "INICIO", "duracion_max": duracion,
                                "op_id": op_id, "req_id": req_id})
    threading.Thread(target=bucle_caudalimetro, daemon=True).start()
    return True, ""


# Cierra la válvula y publica el FIN con el motivo, la duración y los litros
def cerrar_valvula(motivo):
    with lock:
        if not riego["valvula_abierta"]:
            return #si ya está cerrada no hace nada, para no enviar 2 FIN
        riego["valvula_abierta"] = False
        riego["caudal"] = 0.0
        duracion = round(time.time() - riego["inicio"], 1) #redondeo 1 decimal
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
        producer.flush(timeout=3)   # forzamos que el FIN salga ya, no se puede perder
    except Exception:
        # Si Kafka va lento el FIN se queda en la cola y se envía en cuanto
        # se pueda. No dejamos que el error pare el programa
        print("[ENGINE] Aviso: Kafka tarda en confirmar el FIN; se reintentará automáticamente.")


# Hilo que funciona mientras la válvula está abierta: cada segundo mide el
# caudal, suma los litros, lo guarda en el fichero y lo publica
def bucle_caudalimetro():
    while True:
        time.sleep(1) #cada vuelta espera 1 segundo para no petar la terminal
        with lock:
            if not riego["valvula_abierta"]:
                return #si esta cerrada sale
            # El caudal varía un poco alrededor de 12 l/min para que parezca real
            caudal = round(CAUDAL_NOMINAL + random.uniform(-1.5, 1.5), 2)
            riego["caudal"] = caudal
            riego["volumen"] += caudal / 60      # l/min -> litros en 1 segundo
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



#Teclado
# Va en su propio hilo para que esperar una tecla no pare lo demás
def keyboard_listener():
    global simular_fuga, peticion_pendiente, aviso_no_comprensible
    while True: #espera detectar teclas siempre
        try:
            cmd = input().strip().lower() #quita espacios y lo pasa a minusculas
        except EOFError: #si no hay teclado
            return
        if cmd == 'k':
            # Avería: cortamos el riego y en el próximo HEALTH? contestamos KO
            simular_fuga = True
            print("\n[ENGINE] ¡FALLO FORZADO! En el próximo pulso de salud se enviará 'KO'...\n")
            cerrar_valvula("FUGA")
        elif cmd.startswith('a'):
            # Riego manual: no abrimos directamente, se lo pedimos a Central
            # como si fuéramos un operario, para que lo valide y lo registre
            if not monitor_conectado:
                print("[ENGINE] ESTACIÓN AVERIADA: sin monitor. No se admiten riegos.")
                continue
            partes = cmd.split()
            duracion = int(partes[1]) if len(partes) > 1 and partes[1].isdigit() else 10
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



#Órdenes de Central por Kafka

# True si el mensaje es viejo: Kafka lo vuelve a entregar al reiniciarse o va
# cifrado con una clave anterior. Se tira sin avisar
def mensaje_viejo(msg):
    if msg.timestamp is None or msg.timestamp < 0:
        return False
    # Hora del mensaje (reloj de Central) pasada a nuestro reloj con el desfase
    hora = msg.timestamp / 1000 + desfase_central
    if time.time() - hora > MAX_ANTIGUEDAD_KAFKA:
        return True
    # Anterior a la clave actual: va cifrado con una clave que ya no tenemos
    try:
        return hora < os.path.getmtime(os.path.join(DIR_DATOS, f"clave_{ws_id}.key")) - 1
    except OSError:
        return False


# Hilo que lee las órdenes (ABRIR, CERRAR) y las respuestas de Central.
# También recoge el LATIDO de Central para saber si sigue viva
def escuchar_ordenes(broker):
    global ultimo_latido, desfase_central, peticion_pendiente
    consumer = KafkaConsumer(
        bootstrap_servers=[broker],
        group_id=f"wm_engine_{ws_id}",   # un grupo propio para cada estación
        auto_offset_reset="latest",      # solo órdenes nuevas
        enable_auto_commit=False,        # sin offsets guardados: si Kafka se reinicia, seguimos desde el final y no releemos lo viejo
        metadata_max_age_ms=3000,        # refresca la información de Kafka cada 3 s
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    consumer.subscribe([TOPIC_ORDENES, TOPIC_RESPUESTAS, TOPIC_SOLICITUDES]) #las ordenes de la central | el latido de central y la respuesta a los riegos manueales | el latido de los operarios
    # Al arrancar saltamos al final de los topics: no queremos abrir la
    # válvula por un ABRIR que se quedó en Kafka mientras estábamos apagados
    limite = time.time() + 30
    while not consumer.assignment() and time.time() < limite:
        consumer.poll(timeout_ms=200)
    if consumer.assignment():
        consumer.seek_to_end(*consumer.assignment()) #empieza a leer a partir de ahora, para no repetir los denegados de antes al no ejecutarse
                            #pasa TODOS los buzones asignados como parametros
        for tp in consumer.assignment():
            consumer.position(tp)
    while True:
        lotes = consumer.poll(timeout_ms=500)
        for registros in lotes.values():
            for msg in registros:
                orden = msg.value
                if mensaje_viejo(msg):
                    continue        # de antes de reiniciar Kafka o de una clave anterior: fuera sin error
                if msg.topic == TOPIC_SOLICITUDES:
                    #de aquí solo nos interesa el latido de los operarios
                    if orden.get("tipo") == "LATIDO_FO":
                        latidos_fo[orden.get("op_id")] = time.time()
                    continue
                if msg.topic == TOPIC_RESPUESTAS and orden.get("tipo") == "LATIDO":
                    ultimo_latido = time.time()
                    # El LATIDO lleva la hora de Central: comparándola con la
                    # nuestra sabemos cuánto se desvía nuestro reloj del suyo
                    desfase_central = time.time() - orden.get("ts", time.time())
                    continue
                if orden.get("ws_id") != ws_id or "cifrado" not in orden:
                    continue        # es para otra estación (o no viene cifrado)
                orden = descifrar(leer_clave(), orden["cifrado"])
                if orden is None:
                    peticion_pendiente = None   # ya hemos avisado: no repetir por timeout
                    avisar_no_comprensible()
                    continue
                comunicacion_ok()
                if msg.topic == TOPIC_RESPUESTAS:
                    if orden.get("op_id") == f"MANUAL-{ws_id}":
                        peticion_pendiente = None   # ya ha contestado
                        # Respuesta a un riego manual pedido desde esta estación
                        print(f"[ENGINE] CENTRAL ({orden.get('tipo')}): {orden.get('mensaje')}")
                    continue
                # La antigüedad se calcula con la hora de Central (nuestro reloj
                # corregido con el desfase). Así, aunque el PC tenga la hora mal,
                # no descartamos órdenes buenas
                if (time.time() - desfase_central) - orden.get("ts", 0) > MAX_ANTIGUEDAD_ORDEN:
                    continue        # orden demasiado vieja
                procesar_orden(orden)


# Hilo que avisa si Central deja de mandar su LATIDO durante más de 6 s
def vigilar_central():
    global peticion_pendiente
    caida = False
    while True:
        time.sleep(1)
        # Riego manual sin respuesta con Central viva: no ha entendido la petición (clave mala)
        if (peticion_pendiente and time.time() - peticion_pendiente > ESPERA_RESPUESTA
                and time.time() - ultimo_latido <= 6):
            peticion_pendiente = None
            avisar_no_comprensible()
        if time.time() - ultimo_latido > 6:
            if not caida:
                print("\n[ENGINE] X Imposible conectar con WM_Central / gestor de colas.")
                caida = True
        elif caida:
            print("\n[ENGINE]  WM_Central vuelve a estar disponible.")
            caida = False


#Hilo que avisa si el operario del riego en curso deja de mandar su latido.
#Solo lo enseña por pantalla: el riego sigue igual
def vigilar_fo():
    avisado = None   #operario del que ya hemos avisado
    while True:
        time.sleep(1)
        with lock:
            op = riego["op_id"] if riego["valvula_abierta"] else None
            inicio = riego["inicio"]
        #los riegos de Central y los manuales no tienen operario que vigilar
        if not op or op == "CENTRAL" or op.startswith("MANUAL-"):
            avisado = None
            continue
        #si todavía no ha llegado ningún latido contamos desde que se abrió la válvula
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
            # No hemos podido abrir: se lo decimos a Central para que deniegue
            print(f"[ENGINE] Rechazada: {motivo}")
            publicar(TOPIC_TELEMETRIA, {"tipo": "RECHAZO", "motivo": motivo,
                                        "op_id": orden.get("op_id"),
                                        "req_id": orden.get("req_id")})
    elif tipo == "CERRAR":
        print(f"\n[ENGINE] Orden de CENTRAL: CERRAR")
        cerrar_valvula(orden.get("motivo", "ORDEN_CENTRAL"))


#Cerrar la válvula si se cierra la ventana o se para el proceso
def instalar_cierre_ventana():
    if sys.platform == "win32":
        # En Windows, cerrar la ventana (la X) no le llega a Python como una
        # señal normal: hay que registrarse en la consola con SetConsoleCtrlHandler
        import ctypes
        CTRL_CLOSE_EVENT = 2       # código que manda Windows al pulsar la X
        TipoManejador = ctypes.WINFUNCTYPE(ctypes.c_int, ctypes.c_uint)

        def manejador(evento): #la llama windows al pulsar la X
            if evento == CTRL_CLOSE_EVENT:
                cerrar_valvula("CIERRE_VENTANA")
                return 1           # lo hemos gestionado nosotros
            return 0               # Ctrl+C y lo demás lo gestiona Python como siempre

        # Se guarda en una variable global: si Python la borrara, Windows
        # llamaría a una función que ya no existe y el programa se rompería
        global _manejador_windows
        _manejador_windows = TipoManejador(manejador)
        ctypes.windll.kernel32.SetConsoleCtrlHandler(_manejador_windows, True)
    else:
        # Linux / Mac / Docker: cerrar la ventana manda SIGHUP y docker stop manda SIGTERM
        def manejador_senal(signum, frame):
            motivo = "CIERRE_VENTANA" if signum == signal.SIGHUP else "PROCESO_DETENIDO"
            cerrar_valvula(motivo)
            sys.exit(0)
        signal.signal(signal.SIGHUP, manejador_senal) #en vez de morirse, ejecuta esa funcion
        signal.signal(signal.SIGTERM, manejador_senal)


# Si perdemos el monitor, lo volvemos a intentar cada 3 s hasta que vuelva
def reconectar_monitor(ip, puerto):
    while True:
        time.sleep(3) #sin esto, lo intentaria miles de veces hasta comerse el procesador
        try:
            s = socket.create_connection((ip, puerto), timeout=3)
            s.settimeout(5)
            if s.recv(1024).decode("utf-8").startswith("ID#"): #si ha conectado, espera el saludo del monitor
                                            #solo verifica que tenga id porque cada monitor tiene su puerto, asiq se conecta al mismo monitor
                s.settimeout(1.0)
                return s #devuelve la llamada nueva
            s.close()
        except OSError: #si el monitor aun no está encecndido
            pass
        print(f"[ENGINE] Monitor no disponible en {ip}:{puerto}. Reintentando en 3 s...")



#Programa principal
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

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM) #red y dir ip
    try:
        #1. Nos conectamos al monitor y él nos dice qué estación somos
        sock.connect((ip_monitor, puerto_monitor))
        print(f"[ENGINE] Conectado al Monitor en {ip_monitor}:{puerto_monitor}")
        primera = sock.recv(1024).decode("utf-8").strip()
        if not primera.startswith("ID#"):
            print(f"[ENGINE] Error: esperaba ID#<id> y llegó {primera!r}") #!r para ver qué llegó exactmanete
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

        # A partir de aquí, cerrar la ventana cierra la válvula de forma ordenada
        instalar_cierre_ventana()

        print("[ENGINE] Respondiendo 'OK' a los pulsos de salud.")
        print(f"[ENGINE] PID: {os.getpid()}")
        print("[ENGINE] Teclas: k = avería | o = reparar avería | a <seg> = pedir riego manual a CENTRAL | p = parar riego\n")

        threading.Thread(target=keyboard_listener, daemon=True).start()

        # 4. Bucle principal: contestar a los HEALTH? del monitor
        sock.settimeout(1.0)   # recv espera como mucho 1 s, así Ctrl+C funciona también en Windows
        while True:
            try:
                data = sock.recv(1024)
            except socket.timeout:
                continue
            except OSError:
                data = b""
            if not data:
                # Se ha caído el monitor: la estación queda averiada, cortamos el
                # riego y esperamos a que vuelva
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
                    # El monitor ya había cerrado el socket (por ejemplo, porque
                    # tardamos en contestar). En la siguiente vuelta recv()
                    # devolverá b"" y nos reconectaremos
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