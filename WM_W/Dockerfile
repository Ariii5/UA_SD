# Imagen de la oficina meteorológica (WM_W)
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
RUN pip install --no-cache-dir requests
COPY WM_W.py ciudades.json ./
# La API key: con -e OPENWEATHER_KEY=... en "docker run", o escribiendo key XXXX en el menú (docker run -it)
ENTRYPOINT ["python", "WM_W.py"]
