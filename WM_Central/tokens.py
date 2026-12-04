# ============================================================
#  tokens.py - Token de las estaciones y su hash irreversible
#  Lo usan el Registry (crear el token) y la Central (comprobarlo al autenticar).
#  Antes estaba en WM_Registry.py; ahora el Registry es otro programa y la
#  Central no puede importarlo.
# ============================================================
import os
import hmac
import hashlib
import secrets

ITERACIONES_PBKDF2 = 100_000   # cuántas veces se repite el hash: hace muy lento probar tokens a lo bruto

def calcular_hash(token, sal):
    return hashlib.pbkdf2_hmac("sha256", token.encode("utf-8"), sal, ITERACIONES_PBKDF2)


# Crea un token nuevo. Devuelve (token, sal_hex, hash_hex): el token se le da
# a la estación UNA vez; en la base de datos solo se guardan la sal y el hash
def crear_token():
    token = secrets.token_hex(16)   # 32 caracteres hex aleatorios (secrets: aleatoriedad para seguridad)
    sal = os.urandom(16)
    return token, sal.hex(), calcular_hash(token, sal).hex()


# True si el token corresponde a esa sal y ese hash (lo usa la autenticación por
# socket de la Central). Se recalcula el hash con la sal guardada y se compara con
# hmac.compare_digest, que tarda lo mismo acierte o falle: así no se puede
# adivinar comparando tiempos
def token_coincide(token, sal_hex, hash_hex):
    if not token:
        return False
    calculado = calcular_hash(token, bytes.fromhex(sal_hex))
    return hmac.compare_digest(calculado, bytes.fromhex(hash_hex))