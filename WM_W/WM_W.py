# ============================================================
#  WM_W.py - Weather Control Office (oficina meteorológica)
#
#  Cada 4 s consulta en OpenWeather el clima de la ciudad de cada estación:
#   - Si hay HELADA (menos de 0 grados) o LLUVIA, se lo dice a Central con
#     PUT /alertas/{id} de API_Central; si el clima es bueno, DELETE /alertas/{id}.
#     Se manda en cada vuelta (si Central ya lo sabía no pasa nada; si se ha
#     reiniciado y lo ha perdido, en 4 s lo vuelve a tener)
#   - Además manda el clima (o el error) con PUT /clima/{id} para el Front
#
#  Las ciudades están en ciudades.json y se pueden cambiar sin reiniciar:
#  editando el fichero o desde el menú (escribiendo "WS-01 Teruel").
#
#  La API key de OpenWeather (nunca en el código) se lee del fichero
#  openweather.key, que no se sube a git, o de la variable OPENWEATHER_KEY.
#  Desde el menú se cambia sin reiniciar: "key XXXX".
#
#  Uso: py WM_W.py --api http://localhost:8080 [--ciudades ciudades.json]
# ============================================================
import os
import sys
import json
import time
import argparse
import threading
import requests

INTERVALO = 4    #segundos entre consultas (lo pide el enunciado)
URL_OPENWEATHER = os.environ.get("OPENWEATHER_URL", "https://api.openweathermap.org/data/2.5/weather")
LLUVIOSOS = ("Rain", "Drizzle", "Thunderstorm")

api = None              #URL de API_Central
fichero_ciudades = None
FICHERO_KEY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "openweather.key")
lock_ciudades = threading.Lock()
ultimo_clima = {}       #lo último consultado de cada estación: {"WS-01": {...}}


#Lee el fichero cada vez: si alguien lo edita a mano, el cambio se nota en la siguiente vuelta
def leer_ciudades():
    with lock_ciudades:
        try:
            with open(fichero_ciudades, encoding="utf-8") as f:
                return {ws.upper(): ciudad for ws, ciudad in json.load(f).items()}
        except (OSError, ValueError) as e:
            print(f"[WM_W] X No se puede leer {fichero_ciudades}: {e}")
            return {}


#La API key: del fichero openweather.key o, si no hay, de OPENWEATHER_KEY.
#Se lee en cada vuelta, así un cambio se nota sin reiniciar
def leer_key():
    try:
        with open(FICHERO_KEY, encoding="utf-8") as f:
            clave = f.read().strip()
        if clave:
            return clave
    except OSError:
        pass
    return os.environ.get("OPENWEATHER_KEY")


def guardar_key(clave):
    with open(FICHERO_KEY, "w", encoding="utf-8") as f:
        f.write(clave)


def guardar_ciudad(ws_id, ciudad):
    ciudades = leer_ciudades()
    ciudades[ws_id] = ciudad
    with lock_ciudades:
        with open(fichero_ciudades, "w", encoding="utf-8") as f:
            json.dump(ciudades, f, indent=2, ensure_ascii=False)


#Pide el clima de una ciudad. Devuelve un diccionario con temperatura,
#descripción y alerta (HELADA, LLUVIA o None), o con "error" si no se puede
def consultar_clima(ciudad, clave):
    try:
        r = requests.get(URL_OPENWEATHER, params={"q": ciudad, "appid": clave, "units": "metric"}, timeout=3)
    except requests.RequestException:
        return {"ciudad": ciudad, "error": "Imposible acceder al clima. Conexión con OpenWeather no disponible."}
    if r.status_code == 404:
        return {"ciudad": ciudad, "error": f"la ciudad {ciudad} no existe"}
    if r.status_code == 401:
        return {"ciudad": ciudad, "error": "API key de OpenWeather incorrecta (o todavía no activada)"}
    if r.status_code == 429:
        return {"ciudad": ciudad, "error": "demasiadas consultas (límite del plan gratis)"}
    if r.status_code != 200:
        return {"ciudad": ciudad, "error": f"OpenWeather contesta {r.status_code}"}
    j = r.json()
    temperatura = j["main"]["temp"]
    principal = j.get("weather", [{}])[0].get("main", "")
    descripcion = j.get("weather", [{}])[0].get("description", "")
    if temperatura < 0:
        alerta = "HELADA"
    elif "rain" in j or principal in LLUVIOSOS:
        alerta = "LLUVIA"
    else:
        alerta = None
    return {"ciudad": ciudad, "temperatura": temperatura, "descripcion": descripcion, "alerta": alerta}


#Llama a API_Central. Devuelve True si ha contestado bien
def llamar_api(metodo, ruta, datos=None):
    clave = os.environ.get("WM_PANEL_PASSWORD")   #si el panel tiene contraseña, la API también
    try:
        r = requests.request(metodo, f"{api}{ruta}", json=datos, timeout=3,
                             auth=("wm_w", clave) if clave else None)
        return r.status_code == 200
    except requests.RequestException:
        return False


#Texto corto de lo que dice el clima de una estación
def resumen(c):
    if "error" in c:
        return f"ERROR: {c['error']}"
    texto = f"{c['temperatura']} grados, {c['descripcion']}"
    return texto + (f"  <- {c['alerta']}" if c["alerta"] else "")


#Una vuelta: consulta cada ciudad una sola vez aunque la tengan varias
#estaciones (el plan gratis de OpenWeather deja 60 consultas por minuto),
#se lo manda a Central y enseña lo que ha cambiado
sin_key_avisado = False


def comprobar():
    global sin_key_avisado
    clave = leer_key()
    if not clave:
        if not sin_key_avisado:   #solo una vez, no cada 4 s
            print("[WM_W] X No hay API key de OpenWeather: escribe 'key XXXX' o crea el fichero openweather.key")
            sin_key_avisado = True
        return
    sin_key_avisado = False
    ciudades = leer_ciudades()
    consultas = {ciudad: consultar_clima(ciudad, clave) for ciudad in set(ciudades.values())}
    for ws_id, ciudad in ciudades.items():
        c = consultas[ciudad]
        anterior = ultimo_clima.get(ws_id)
        ultimo_clima[ws_id] = c
        llamar_api("PUT", f"/clima/{ws_id}", c)
        ok = True
        if "error" not in c:   #sin datos no se cambia la alerta
            if c["alerta"]:
                ok = llamar_api("PUT", f"/alertas/{ws_id}", {"motivo": c["alerta"], "temperatura": c["temperatura"],
                                                              "ciudad": ciudad})
            else:
                ok = llamar_api("DELETE", f"/alertas/{ws_id}")
        if not ok:
            c["sin_avisar"] = True   #así se vuelve a enseñar cuando por fin llegue
        #solo se imprime cuando cambia la alerta, la ciudad, el error o si Central no contesta
        if anterior and (anterior.get("ciudad"), anterior.get("alerta"), anterior.get("error"), anterior.get("sin_avisar")) == \
                (c.get("ciudad"), c.get("alerta"), c.get("error"), c.get("sin_avisar")):
            continue
        if "error" in c:
            print(f"[WM_W] X {ws_id} ({ciudad}): {c['error']}")
        elif not ok:
            print(f"[WM_W] X {ws_id} ({ciudad}, {c['temperatura']} grados): API_Central no contesta. Se reintenta en {INTERVALO}s.")
        elif c["alerta"]:
            print(f"[WM_W] ALERTA {c['alerta']} en {ws_id} ({ciudad}, {c['temperatura']} grados). Avisada CENTRAL.")
        else:
            print(f"[WM_W] Clima bueno en {ws_id} ({ciudad}, {c['temperatura']} grados). Avisada CENTRAL.")


def bucle_clima():
    while True:
        try:
            comprobar()
        except Exception as e:   #un error raro no puede parar la oficina
            print(f"[WM_W] Error en la consulta: {e}")
        time.sleep(INTERVALO)


def mostrar_estado():
    print("\n  ESTACIÓN  CIUDAD               CLIMA")
    for ws_id, ciudad in sorted(leer_ciudades().items()):
        c = ultimo_clima.get(ws_id)
        print(f"  {ws_id:<9} {ciudad:<20} {resumen(c) if c else 'sin consultar todavía'}")


def menu():
    print("Escribe '<ID> <ciudad>' para cambiar la ciudad (ej: WS-01 Teruel), 'key XXXX' para cambiar la API key,")
    print("'v' para ver el clima o 'q' para salir.")
    while True:
        try:
            linea = input().strip()
        except EOFError:
            return
        if not linea:
            continue
        if linea.lower() == "q":
            return
        if linea.lower() == "v":
            mostrar_estado()
            continue
        partes = linea.split(maxsplit=1)
        if partes[0].lower() == "key" and len(partes) == 2:
            guardar_key(partes[1].strip())
            print("[WM_W] API key guardada en openweather.key. Se usa desde la siguiente consulta.")
            continue
        if len(partes) != 2:
            print("[WM_W] Formato: <ID> <ciudad>, por ejemplo WS-01 Teruel")
            continue
        ws_id, ciudad = partes[0].upper(), partes[1].strip()
        guardar_ciudad(ws_id, ciudad)
        print(f"[WM_W] {ws_id} ahora está en {ciudad}. Se nota en la siguiente consulta.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Oficina meteorológica (WM_W)")
    parser.add_argument("--api", required=True, help="URL de API_Central (ej: http://localhost:8080)")
    parser.add_argument("--ciudades", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "ciudades.json"),
                        help="Fichero JSON con la ciudad de cada estación")
    args = parser.parse_args()
    fichero_ciudades = args.ciudades
    api = args.api.rstrip("/")

    if not leer_key():
        print("[WM_W] Falta la API key de OpenWeather. Escríbela así: key XXXX")
        print("       (o ponla en el fichero openweather.key o en la variable OPENWEATHER_KEY)")

    print("=" * 50)
    print("   OFICINA METEOROLÓGICA (WM_W)")
    print(f"   API_Central: {api}")
    print(f"   Ciudades: {fichero_ciudades}")
    print("=" * 50)
    threading.Thread(target=bucle_clima, daemon=True).start()
    try:
        menu()
    except KeyboardInterrupt:
        pass
    print("\n[WM_W] Saliendo.")