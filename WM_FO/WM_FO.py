# WM_FO.py - Aplicación del operario de campo
# Habla con la Central solo por Kafka. Modo menú o modo fichero.
# Uso: py WM_FO.py --broker localhost:9092 --id FO-01 [--fichero solicitudes.txt]
# Fichero: una petición por línea, por ejemplo  WS-01,15
import os
import sys
import json
import time
import uuid
import queue
import socket
import argparse
import threading

from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
import logging
logging.getLogger("kafka").addHandler(logging.NullHandler())   # que Kafka no llene la pantalla

TOPIC_SOLICITUDES = "wm_solicitudes"   # FO -> Central
TOPIC_RESPUESTAS = "wm_respuestas"     # Central -> FO (respuestas, telemetría y LATIDO)

ESPERA_ENTRE_SERVICIOS = 4      # segundos entre peticiones en el modo fichero
TIMEOUT_RESPUESTA = 15          # segundos esperando a que la Central conteste
TIMEOUT_TELEMETRIA = 10         # segundos sin telemetría durante un riego
LATIDO_FO = 2                   # cada cuántos segundos mandamos nuestro latido

op_id = None        # nuestro ID (FO-01...)
producer = None     # productor de Kafka
mi_ip = None        # nuestra IP (va en los mensajes)
central_caida = False   # mientras sea True no se mandan peticiones

# Cola con los mensajes de la petición en curso (segura entre hilos)
bandeja = queue.Queue()

riego_activo = {"req_id": None, "ws_id": None}   # petición en curso
ultimo_latido = time.time()                        # última vez que recibimos el LATIDO de Central
broker_dir = None                                  # "ip:puerto" de Kafka
caido = "WM_Central"                               # quién falla cuando no llega el LATIDO


# ¿Responde Kafka? Prueba a conectarse (1 s máximo)
def kafka_disponible():
    try:
        host, puerto = broker_dir.rsplit(":", 1)
        socket.create_connection((host, int(puerto)), timeout=1).close()
        return True
    except (OSError, ValueError, AttributeError):
        return False


# Quién falla: Kafka o la Central
def quien_falla():
    if kafka_disponible():
        return "WM_Central"
    return "Gestor de colas (Kafka)"



# --- Kafka ---
# Crea el consumidor (un grupo propio para cada operario)
def crear_consumidor(broker):
    consumer = KafkaConsumer(
        bootstrap_servers=[broker],
        group_id=f"wm_fo_{op_id}",
        auto_offset_reset="latest",     # la primera vez, desde ahora
        enable_auto_commit=False,       # la posición la guardamos nosotros
        metadata_max_age_ms=3000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    consumer.subscribe([TOPIC_RESPUESTAS])
    # Esperamos a estar escuchando antes de mandar nada
    limite = time.time() + 30
    while not consumer.assignment() and time.time() < limite:
        lotes = consumer.poll(timeout_ms=200)
        procesar_lotes(consumer, lotes)
    for tp in consumer.assignment():
        consumer.position(tp)
    return consumer


# Hilo: lee de Kafka todo el rato
def hilo_consumidor(consumer):
    while True:
        lotes = consumer.poll(timeout_ms=500)
        procesar_lotes(consumer, lotes)


# Reparte los mensajes: LATIDO, o respuestas nuestras (a la bandeja o aparte)
def procesar_lotes(consumer, lotes):
    global ultimo_latido
    for registros in lotes.values():
        for r in registros:
            m = r.value
            if m.get("tipo") == "LATIDO":
                ultimo_latido = time.time()
            elif m.get("op_id") == op_id:
                if m.get("req_id") == riego_activo["req_id"]:
                    bandeja.put(m)
                else:
                    mostrar_pendiente(m)   # de una petición anterior
    # Guardamos en Kafka hasta dónde hemos leído
    if lotes:
        try:
            consumer.commit()   # si Kafka cae falla, y se recupera en el siguiente poll
        except Exception:
            print(f"[FO {op_id}] Reconectando con el gestor de colas...")


# Enseña un mensaje de una petición anterior (p. ej. tras cerrar el FO a mitad)
def mostrar_pendiente(m):
    if m.get("tipo") == "RESUMEN":
        print(f"\n[FO {op_id}] Resultado pendiente de un riego anterior ({m.get('req_id')}):")
        print(f"   Estación : {m.get('ws_id')}")
        print(f"   Motivo   : {m.get('motivo')}")
        print(f"   Duración : {m.get('duracion')} s")
        print(f"   Litros   : {m.get('litros')} l")
        print("   ================================")
    elif m.get("tipo") in ("AUTORIZADO", "DENEGADO"):
        print(f"\n[FO {op_id}] Mensaje pendiente de un riego anterior ({m.get('req_id')}):")
        print(f"   {m.get('tipo')} - {m.get('mensaje')}")


# Hilo: si en 6 s no llega el LATIDO de la Central, el FO se para hasta que vuelva
def vigilar_central():
    global central_caida, caido
    while True:
        time.sleep(1)
        if time.time() - ultimo_latido > 6:
            if not central_caida:
                caido = quien_falla()
                print(f"\n[FO {op_id}] X {caido} no disponible. FO parado hasta que vuelva.")
                central_caida = True
                if riego_activo["req_id"]:
                    bandeja.put({"tipo": "CENTRAL_CAIDA", "req_id": riego_activo["req_id"]})
        elif central_caida:
            print(f"\n[FO {op_id}]  {caido} vuelve a estar disponible.")
            central_caida = False


# IP de este operario (o la de FO_IP)
def obtener_ip():
    if os.environ.get("FO_IP"):
        return os.environ["FO_IP"]
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))   # no envía nada, solo elige la tarjeta de red
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return "127.0.0.1"


# Hilo: cada 2 s manda nuestro latido (lo usan la Central y el Engine)
def enviar_latidos():
    while True:
        try:
            producer.send(TOPIC_SOLICITUDES, key=op_id,
                          value={"tipo": "LATIDO_FO", "op_id": op_id, "ip": mi_ip, "ts": time.time()})
        except Exception:
            pass   # si Kafka está caído, se reintenta en 2 s
        time.sleep(LATIDO_FO)


# Manda una petición a la Central. False si Kafka no responde
def enviar(mensaje):
    mensaje["ts"] = time.time()
    mensaje["ip"] = mi_ip
    try:
        producer.send(TOPIC_SOLICITUDES, key=op_id, value=mensaje)
        producer.flush(timeout=5)   # espera a que Kafka confirme
        return True
    except Exception:
        print(f"[FO {op_id}] X {quien_falla()} no disponible.")
        return False


# Vacía la bandeja antes de una petición nueva
def vaciar_bandeja():
    while not bandeja.empty():
        bandeja.get_nowait()



# --- Servicios ---

# Pide un riego y espera a que termine. True si acabó bien
def solicitar_riego(ws_id, duracion):
    if central_caida:
        print(f"[FO {op_id}] X {caido} no disponible. No se envía la petición.")
        return False
    # Id único para reconocer sus mensajes
    req_id = f"{op_id}-{uuid.uuid4().hex[:8]}"
    vaciar_bandeja()
    riego_activo.update(req_id=req_id, ws_id=ws_id)
    print(f"\n[FO {op_id}] Solicitando riego en {ws_id} durante {duracion}s (petición {req_id})")
    if not enviar({"tipo": "SOLICITUD", "req_id": req_id, "op_id": op_id,
                   "ws_id": ws_id, "duracion": duracion}):
        riego_activo.update(req_id=None, ws_id=None)
        return False
    return esperar_riego(req_id, ws_id)


# Enseña los mensajes de un riego hasta el RESUMEN
def esperar_riego(req_id, ws_id, autorizado=False):
    riego_activo.update(req_id=req_id, ws_id=ws_id)
    try:
        while True:
            # Antes de autorizar esperamos 15 s; durante el riego, 10 s
            if autorizado:
                espera = TIMEOUT_TELEMETRIA
            else:
                espera = TIMEOUT_RESPUESTA
            try:
                m = bandeja.get(timeout=espera)
            except queue.Empty:
                if autorizado:
                    print(f"\n[FO {op_id}] X Se ha perdido la comunicación con {ws_id} durante el riego.")
                else:
                    print(f"[FO {op_id}] X {quien_falla()} no disponible. Petición abandonada.")
                return False
            if m.get("req_id") != req_id:   # no es de este riego
                continue
            tipo = m.get("tipo")
            if tipo == "CENTRAL_CAIDA":
                print(f"[FO {op_id}] X Se para el seguimiento del riego en {ws_id}: {caido} no disponible.")
                return False
            if tipo == "INFO":
                print(f"[FO {op_id}] · {m['mensaje']}")
            elif tipo == "DENEGADO":
                print(f"[FO {op_id}] X DENEGADO: {m['mensaje']}")
                return False
            elif tipo == "AUTORIZADO":
                autorizado = True
                print(f"[FO {op_id}]  {m['mensaje']}")
            elif tipo == "TELEMETRIA":
                print(f"[FO {op_id}]   {ws_id} regando | caudal {m['caudal']:5.2f} l/min | "
                      f"acumulado {m['volumen']:7.2f} l | {m.get('transcurrido', 0):5.1f}s")
            elif tipo == "RESUMEN":
                print(f"\n[FO {op_id}] ===== RESUMEN DEL SERVICIO =====")
                print(f"   Estación : {ws_id}")
                print(f"   Motivo   : {m.get('motivo')}")
                print(f"   Duración : {m.get('duracion')} s")
                print(f"   Litros   : {m.get('litros')} l")
                print("   ================================")
                # Por fuga o estación perdida cuenta como fallido
                return m.get("motivo") not in ("FUGA", "SIN_NOTICIAS_ESTACION", "MONITOR_CAIDO", "RECUPERADO_TRAS_CAIDA")
    finally:
        riego_activo.update(req_id=None, ws_id=None)


# Pide la lista de estaciones y la enseña (espera 5 s)
def listar_estaciones():
    if central_caida:
        print(f"[FO {op_id}] X {caido} no disponible.")
        return
    req_id = f"{op_id}-{uuid.uuid4().hex[:8]}"
    vaciar_bandeja()
    riego_activo.update(req_id=req_id, ws_id=None)

    try:
        if not enviar({"tipo": "LISTAR", "req_id": req_id, "op_id": op_id}):
            return
        limite = time.time() + 5
        while time.time() < limite:
            try:
                m = bandeja.get(timeout=limite - time.time())
            except queue.Empty:
                break
            if m.get("tipo") == "LISTADO" and m.get("req_id") == req_id:
                print("\n  ID      UBICACIÓN               ESTADO")
                for e in m["estaciones"]:
                    marca = ""
                    if e["estado"] == "DISPONIBLE":
                        marca = "  <- disponible"
                    print(f"  {e['ws_id']:<7} {e['ubicacion']:<23} {e['estado']}{marca}")   # columnas alineadas
                return
        print(f"[FO {op_id}] X {quien_falla()} no disponible.")
    finally:
        riego_activo.update(req_id=None, ws_id=None)


# Al arrancar: si tenemos un riego en marcha, volvemos a enseñar su telemetría
def recuperar_riegos():
    req_id = f"{op_id}-{uuid.uuid4().hex[:8]}"
    vaciar_bandeja()
    riego_activo.update(req_id=req_id, ws_id=None)
    respuesta = None
    try:
        if not enviar({"tipo": "MIS_RIEGOS", "req_id": req_id, "op_id": op_id}):
            return
        limite = time.time() + 5
        while time.time() < limite and respuesta is None:
            try:
                m = bandeja.get(timeout=limite - time.time())
            except queue.Empty:
                break
            if m.get("tipo") == "EN_CURSO" and m.get("req_id") == req_id:
                respuesta = m
    finally:
        riego_activo.update(req_id=None, ws_id=None)
    if respuesta is None:
        return
    for r in respuesta.get("riegos", []):
        print(f"\n[FO {op_id}] Tienes un riego en marcha en {r['ws_id']} ({r['req_id']}). Recuperando su telemetría...")
        ok = esperar_riego(r["req_id"], r["ws_id"], autorizado=True)
        if ok:
            resultado = "COMPLETADO"
        else:
            resultado = "FALLIDO"
        print(f"[FO {op_id}] Riego recuperado {resultado}.")


# Lee el fichero y devuelve [(ws_id, duracion), ...] o None si no se puede abrir
def leer_fichero(ruta):
    peticiones = []
    # Quitamos las comillas que añade Windows al copiar una ruta
    ruta = ruta.strip().strip('"').strip("'")
    try:
        with open(ruta, encoding="utf-8") as f:
            n = 0
            for linea in f:
                n = n + 1
                linea = linea.strip()
                if not linea or linea.startswith("#"):   # vacías y comentarios
                    continue
                try:
                    ws_id, duracion = linea.split(",")   # si no son 2 partes da ValueError
                    ws_id = ws_id.strip()
                    duracion = duracion.strip()
                    peticiones.append((ws_id.upper(), int(duracion)))
                except ValueError:
                    print(f"[FO {op_id}] Línea {n} ignorada (formato esperado WS-01,15): {linea!r}")
    except OSError as e:
        motivo = e.strerror
        if not motivo:
            motivo = e
        print(f"[FO {op_id}] X No se puede abrir el fichero '{ruta}': {motivo}")
        return None
    return peticiones


# Modo fichero: lanza las peticiones de una en una, con 4 s entre ellas
def modo_fichero(ruta):
    peticiones = leer_fichero(ruta)
    if peticiones is None:
        return
    ruta_limpia = ruta.strip().strip('"').strip("'")
    print(f"[FO {op_id}] {len(peticiones)} peticiones cargadas de {ruta_limpia}")
    i = 0
    for ws_id, duracion in peticiones:
        i = i + 1
        if central_caida:
            print(f"[FO {op_id}] Esperando a que vuelva {caido} para seguir con el fichero...")
            while central_caida:
                time.sleep(1)
        print(f"\n[FO {op_id}] ---- Servicio {i}/{len(peticiones)} ----")
        ok = solicitar_riego(ws_id, duracion)
        if ok:
            resultado = "COMPLETADO"
        else:
            resultado = "FALLIDO"
        print(f"[FO {op_id}] Servicio {i} {resultado}.")
        if i < len(peticiones):   # después del último no se espera
            print(f"[FO {op_id}] Esperando {ESPERA_ENTRE_SERVICIOS}s antes del siguiente...")
            time.sleep(ESPERA_ENTRE_SERVICIOS)
    print(f"\n[FO {op_id}] Fichero terminado.")


# Menú del operario
def modo_interactivo():
    while True:
        print("\n========== MENÚ OPERARIO", op_id, "==========")
        print(" 1. Solicitar riego")
        print(" 2. Ver estaciones")
        print(" 3. Ejecutar peticiones desde fichero")
        print(" 0. Salir")
        try:
            opcion = input("Opción: ").strip()
        except EOFError:
            return
        if opcion == "1":
            ws_id = input("  ID de la estación (ej. WS-01): ").strip().upper()
            dur = input("  Duración en segundos [10]: ").strip()
            duracion = 10   # si no se escribe un número
            if dur.isdigit():
                duracion = int(dur)
            solicitar_riego(ws_id, duracion)
        elif opcion == "2":
            listar_estaciones()
        elif opcion == "3":
            modo_fichero(input("  Ruta del fichero: ").strip())
        elif opcion == "0":
            return



# --- Programa principal ---

def iniciar_operario():
    global op_id, producer, ultimo_latido, mi_ip, broker_dir
    parser = argparse.ArgumentParser(description="Aplicación del Operario (WM_FO)")
    parser.add_argument("--broker", required=True, help="IP y puerto de Kafka (ej: localhost:9092)")
    parser.add_argument("--id", required=True, help="ID único del operario (ej: FO-01)")
    parser.add_argument("--fichero", help="Fichero con peticiones (modo automático)")
    args = parser.parse_args()
    op_id = args.id
    broker_dir = args.broker
    mi_ip = obtener_ip()

    print("=======================================")
    print(" INICIANDO TERMINAL DE OPERARIO")
    print(f" ID del Operario: {op_id}")
    print(f" Conectando al broker: {args.broker}")
    print("=======================================\n")

    try:
        producer = KafkaProducer(
            bootstrap_servers=[args.broker],
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",          # Kafka confirma que ha guardado el mensaje
            retries=5,
            max_block_ms=5000,   # con Kafka caído, espera 5 s como mucho
        )
        consumer = crear_consumidor(args.broker)
    except NoBrokersAvailable:
        print(f"X Gestor de colas (Kafka) no disponible en {args.broker}")
        sys.exit(1)

    # Hilos: leer Kafka, vigilar a la Central y mandar nuestro latido
    threading.Thread(target=hilo_consumidor, args=(consumer,), daemon=True).start()
    ultimo_latido = time.time()
    threading.Thread(target=vigilar_central, daemon=True).start()
    threading.Thread(target=enviar_latidos, daemon=True).start()
    time.sleep(2)

    try:
        recuperar_riegos()
        if args.fichero:
            modo_fichero(args.fichero)
        else:
            modo_interactivo()
    except KeyboardInterrupt:   # Ctrl+C
        pass
    print(f"\n[FO {op_id}] Saliendo.")


if __name__ == "__main__":
    iniciar_operario()