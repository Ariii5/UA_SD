# ============================================================
#  WM_BD.py - API de la base de datos (SQLite)
#
#  Es el único programa que abre la base de datos. La Central y el Registry
#  no tocan SQLite: piden y guardan los datos aquí por HTTP (con su
#  db_manager.py, que tiene las mismas funciones pero hace peticiones).
#  Así cada uno puede ir en su propio servicio de Railway y pararse por separado.
#
#  Seguridad:
#   - En Railway no tiene dominio público: solo se llega por la red privada
#     (http://<nombre-del-servicio>.railway.internal:<puerto>).
#   - Cada petición tiene que llevar la cabecera X-Token con el valor de la
#     variable de entorno WM_BD_TOKEN. Si no coincide, 401.
#
#  Respuestas en JSON: {"resultado": ...}. Si lo pedido no existe, 404 con
#  {"resultado": null}. Si la ruta no existe, 404 con {"error": ...}.
#
#  Uso: python WM_BD.py [puerto]   (o la variable PORT, que pone Railway)
# ============================================================
import os
import re
import sys
import json
import hmac
import socket
import http.server
import db_manager as bd

TOKEN = os.environ.get("WM_BD_TOKEN")
MAX_CUERPO = 100_000   #bytes


#Rutas: (método, ruta, función). La función recibe el id de la ruta (o None)
#y el body, y devuelve el resultado. Cada una llama a una función de db_manager.py
RUTAS = [
    ("GET", "/estaciones", lambda i, b: bd.get_estaciones()),
    ("GET", "/estaciones/registradas", lambda i, b: sorted(bd.get_registradas())),
    ("POST", "/estaciones", lambda i, b: bd.registrar_estacion(b["id"], b["ubicacion"], b["sal"], b["hash"])),
    ("POST", "/estaciones/desconectar", lambda i, b: bd.desconectar_todas()),
    ("PUT", "/estaciones/{id}", lambda i, b: bd.alta_estacion(i, b["ubicacion"])),
    ("DELETE", "/estaciones/{id}", lambda i, b: bd.baja_estacion(i)),
    ("GET", "/estaciones/{id}/registro", lambda i, b: bd.get_registro_estacion(i)),
    ("POST", "/estaciones/{id}/autenticar", lambda i, b: bd.autenticar_estacion(i, b["ubicacion"])),
    ("GET", "/estaciones/{id}/estado", lambda i, b: bd.get_estado_estacion(i)),
    ("PUT", "/estaciones/{id}/estado", lambda i, b: bd.actualizar_estado_estacion(i, b["estado"])),
    ("POST", "/estaciones/{id}/litros", lambda i, b: bd.sumar_litros(i, b["litros"])),
    ("GET", "/estaciones/{id}/token", lambda i, b: bd.get_token(i)),
    ("DELETE", "/estaciones/{id}/token", lambda i, b: bd.borrar_token(i)),
    ("GET", "/estaciones/{id}/clave", lambda i, b: bd.obtener_clave_ws(i)),
    ("PUT", "/estaciones/{id}/clave", lambda i, b: bd.guardar_clave_ws(i, b["clave"])),
    ("DELETE", "/estaciones/{id}/clave", lambda i, b: bd.borrar_clave_ws(i)),
    ("GET", "/litros", lambda i, b: bd.get_litros_totales()),
    ("GET", "/operarios", lambda i, b: bd.get_operarios()),
    ("POST", "/operarios", lambda i, b: bd.alta_operario(b["id"], b["nombre"])),
    ("GET", "/operarios/{id}", lambda i, b: bd.existe_operario(i) or None),
    ("GET", "/central/publica", lambda i, b: bd.obtener_clave_publica_central()),
    ("PUT", "/central/publica", lambda i, b: bd.guardar_clave_publica_central(b["pem"])),
]
#"/estaciones/{id}/estado" -> ^/estaciones/([^/]+)/estado$
RUTAS = [(m, re.compile("^" + r.replace("{id}", "([^/]+)") + "$"), f) for m, r, f in RUTAS]


class ManejadorBD(http.server.BaseHTTPRequestHandler):
    def log_message(self, formato, *args):
        pass

    def _json(self, codigo, datos):
        cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def _atender(self, metodo):
        if not hmac.compare_digest(self.headers.get("X-Token", ""), TOKEN):
            return self._json(401, {"error": "X-Token incorrecto"})
        try:
            longitud = min(int(self.headers.get("Content-Length", 0)), MAX_CUERPO)
            body = json.loads(self.rfile.read(longitud) or b"{}")
        except ValueError:
            return self._json(400, {"error": "El body tiene que ser JSON"})
        ruta = self.path.split("?")[0].rstrip("/")
        for m, patron, funcion in RUTAS:
            coincide = patron.match(ruta)
            if m == metodo and coincide:
                ws_id = coincide.group(1).upper() if patron.groups else None
                try:
                    resultado = funcion(ws_id, body)
                except (KeyError, TypeError) as e:
                    return self._json(400, {"error": f"Falta un campo en el body: {e}"})
                except Exception as e:
                    print(f"[WM_BD] Error en {metodo} {ruta}: {e}")
                    return self._json(500, {"error": str(e)})
                #los GET que no encuentran nada devuelven 404
                return self._json(404 if metodo == "GET" and resultado is None else 200, {"resultado": resultado})
        self._json(404, {"error": f"No existe la ruta {metodo} {ruta}"})

    def do_GET(self):
        self._atender("GET")

    def do_POST(self):
        self._atender("POST")

    def do_PUT(self):
        self._atender("PUT")

    def do_DELETE(self):
        self._atender("DELETE")


#Escucha en IPv6 y en IPv4 a la vez ("::" con IPV6_V6ONLY a 0). La red privada
#de Railway puede ir solo por IPv6, y en local se llama por IPv4 (localhost)
class ServidorDual(http.server.ThreadingHTTPServer):
    address_family = socket.AF_INET6
    daemon_threads = True

    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def crear_servidor(puerto):
    try:
        return ServidorDual(("::", puerto), ManejadorBD)
    except OSError:
        #el equipo no tiene IPv6 (pasa en algunos Docker): solo IPv4
        servidor = http.server.ThreadingHTTPServer(("0.0.0.0", puerto), ManejadorBD)
        servidor.daemon_threads = True
        return servidor


if __name__ == "__main__":
    if not TOKEN:
        print("[WM_BD] Falta la variable de entorno WM_BD_TOKEN (la misma en la Central y el Registry).")
        sys.exit(1)
    puerto = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT", 8090))
    bd.init_db()
    print(f"[WM_BD] Base de datos: {bd.DB_PATH}")
    print(f"[WM_BD] API de la base de datos en el puerto {puerto}")
    try:
        crear_servidor(puerto).serve_forever()
    except KeyboardInterrupt:
        print("\n[WM_BD] Saliendo.")