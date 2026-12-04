FROM python:3.10-slim

# Evitar que Python almacene en búfer la salida de consola (logs inmediatos)
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Librerías necesarias: Kafka y Prompt Toolkit (panel interactivo sin parpadeo)
RUN pip install --no-cache-dir kafka-python==2.2.15 prompt_toolkit cryptography requests

# Copiar scripts del módulo central (el Registry va en su propia imagen: Dockerfile.registry)
COPY db_manager.py .
COPY WM_Central.py .
COPY cifrado.py .
COPY auditoria.py .
COPY tokens.py .
COPY claves_central.py .

# Puerto TCP de escucha para los monitores de estación
EXPOSE 8000

# Ejecución por defecto: puerto 8000 y broker local (sustituible en despliegue)
CMD ["python3", "WM_Central.py", "8000", "localhost:9092"]