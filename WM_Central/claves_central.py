# ============================================================
#  claves_central.py - Par de claves RSA de la Central
#
#  La Central tiene un par RSA 2048 guardado en DATA_DIR (en Railway, el
#  volumen /app/data, así no cambia al redesplegar):
#    central_privada.pem -> solo la Central. Sirve para DESCIFRAR lo que los
#                           monitores le mandan cifrado (su token). Nunca sale
#                           del servidor ni se sube a git.
#    central_publica.pem -> se reparte: el Registry se la da a cada estación al
#                           darse de alta. Con ella las estaciones CIFRAN su token
#                           para que solo la Central lo pueda leer.
# ============================================================
import os
import threading
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from db_manager import DATA_DIR

RUTA_PRIVADA = os.path.join(DATA_DIR, "central_privada.pem")
RUTA_PUBLICA = os.path.join(DATA_DIR, "central_publica.pem")

lock_claves = threading.Lock()   # para que dos hilos no generen dos pares a la vez


# Si no existe el par, lo genera y lo guarda en PEM. Se llama al arrancar la Central.
# Devuelve True si lo ha creado ahora y False si ya existía
def asegurar_par_central():
    with lock_claves:
        if os.path.exists(RUTA_PRIVADA) and os.path.exists(RUTA_PUBLICA):
            return False
        # 65537 es el exponente público estándar; 2048 bits es el tamaño mínimo recomendado hoy
        privada = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        pem_privada = privada.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        pem_publica = privada.public_key().public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        # La privada se crea ya con permisos 600 (solo el dueño la puede leer)
        descriptor = os.open(RUTA_PRIVADA, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "wb") as f:
            f.write(pem_privada)
        with open(RUTA_PUBLICA, "wb") as f:
            f.write(pem_publica)
        return True


# La clave pública en texto PEM ("-----BEGIN PUBLIC KEY-----..."), para el Registry
def leer_publica_pem():
    asegurar_par_central()
    with open(RUTA_PUBLICA, "r", encoding="utf-8") as f:
        return f.read()


# La clave privada ya cargada como objeto, para descifrar (autenticación por socket)
def cargar_privada():
    asegurar_par_central()
    with open(RUTA_PRIVADA, "rb") as f:
        return serialization.load_pem_private_key(f.read(), password=None)
