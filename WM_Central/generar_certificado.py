# ============================================================
#  generar_certificado.py - Certificado autofirmado del Registry
#
#  Crea registry.key (clave privada, NO se sube a git) y registry.crt
#  (certificado, se copia a los PCs de las estaciones para que el Monitor
#  pueda comprobar que habla con nuestro Registry).
#
#  Uso: python3 generar_certificado.py [nombres o IPs extra...] [--forzar]
#   Ej.: python3 generar_certificado.py 192.168.1.40 pc-central
#
#  Es lo mismo que el comando openssl de la guía, pero añade el campo
#  subjectAltName con los nombres e IPs por los que se llamará al Registry.
#  requests (y casi todos los clientes actuales) ya no miran el CN: si el
#  nombre no está en subjectAltName, la conexión falla con "hostname mismatch".
# ============================================================
import sys
import os
import socket
import ipaddress
import datetime
from cryptography import x509
from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from db_manager import DATA_DIR

RUTA_KEY = os.path.join(DATA_DIR, "registry.key")
RUTA_CRT = os.path.join(DATA_DIR, "registry.crt")


# IP de este equipo en la red local (la de la tarjeta por la que saldría a internet).
# connect en UDP no envía nada: solo hace que el sistema elija la tarjeta
def ip_local():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return None


def main():
    forzar = "--forzar" in sys.argv
    extras = [a for a in sys.argv[1:] if a != "--forzar"]
    if os.path.exists(RUTA_KEY) and not forzar:
        print(f"Ya existe {RUTA_KEY}. Usa --forzar para crear uno nuevo "
              "(habrá que volver a copiar registry.crt a las estaciones).")
        return

    # Nombres e IPs que tendrá el certificado
    nombres = ["localhost", "wm-registry", socket.gethostname()]
    ips = ["127.0.0.1"]
    if ip_local():
        ips.append(ip_local())
    for e in extras:
        try:
            ipaddress.ip_address(e)
            ips.append(e)
        except ValueError:
            nombres.append(e)
    nombres, ips = list(dict.fromkeys(nombres)), list(dict.fromkeys(ips))   # sin repetidos

    # Par de claves RSA 2048 (como -newkey rsa:2048)
    clave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    sujeto = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "wm-registry")])
    ahora = datetime.datetime.now(datetime.timezone.utc)
    publica = clave.public_key()

    # Autofirmado: el emisor (issuer) es él mismo (como -x509). Válido 365 días (-days 365)
    certificado = (
        x509.CertificateBuilder()
        .subject_name(sujeto)
        .issuer_name(sujeto)
        .public_key(publica)
        .serial_number(x509.random_serial_number())
        .not_valid_before(ahora - datetime.timedelta(minutes=5))
        .not_valid_after(ahora + datetime.timedelta(days=365))
        .add_extension(x509.SubjectAlternativeName(
            [x509.DNSName(n) for n in nombres] + [x509.IPAddress(ipaddress.ip_address(i)) for i in ips]),
            critical=False)
        # Como es autofirmado, el Monitor lo usa a la vez como certificado de confianza (CA)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.KeyUsage(digital_signature=True, key_encipherment=True, key_cert_sign=True,
                                     content_commitment=False, data_encipherment=False, key_agreement=False,
                                     crl_sign=False, encipher_only=False, decipher_only=False), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(publica), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(publica), critical=False)
        .sign(clave, hashes.SHA256())
    )

    # Clave privada sin contraseña (como -nodes) y solo legible por el dueño
    with open(RUTA_KEY, "wb") as f:
        f.write(clave.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                    serialization.NoEncryption()))
    os.chmod(RUTA_KEY, 0o600)
    with open(RUTA_CRT, "wb") as f:
        f.write(certificado.public_bytes(serialization.Encoding.PEM))

    print(f"Creados:\n  {RUTA_KEY}  (privada: no se sube a git)\n  {RUTA_CRT}  (cópialo a las estaciones)")
    print(f"Válido para: {', '.join(nombres + ips)}")


if __name__ == "__main__":
    main()
