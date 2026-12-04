# Imagen de WM_BD (API de la base de datos)
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY db_manager.py WM_BD.py ./
# En Railway: volumen montado en /app/data y variable WM_BD_TOKEN.
# El puerto lo pone Railway en PORT (en local, 8090)
CMD ["python", "WM_BD.py"]
