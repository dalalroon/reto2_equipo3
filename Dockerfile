FROM python:3.11-alpine

WORKDIR /app

# Copia e instala dependencias primero para aprovechar la caché de capas de Docker
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Mantiene el contenedor activo
CMD ["tail", "-f", "/dev/null"]