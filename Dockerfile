FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y git && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY build_index.py .
# Référentiel téléchargé au build : les communes françaises changent rarement, pas besoin
# de le retélécharger à chaque démarrage du conteneur. Un rebuild de l'image suffit à le
# rafraîchir.
RUN mkdir -p /data && python build_index.py

COPY build_pois.py .
# Extrait OSM France (~5 Go) et base POI dans le volume /osm (voir docker-compose.yml) : au démarrage,
# build_pois.py ne télécharge l'extrait que s'il manque et ne construit la base que si elle manque.
# Un rebuild de l'image ne retélécharge donc plus rien.

COPY main.py .
COPY direct_http.py .

ENV PYTHONUNBUFFERED=1

CMD ["sh", "-c", "python build_pois.py && exec python main.py"]
