import os
import urllib.request

DOSSIER = os.path.join(os.path.dirname(__file__), "..", "donnees")
os.makedirs(DOSSIER, exist_ok=True)

FICHIERS = {
    "yellow_tripdata_2024-01.parquet": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
    "yellow_tripdata_2024-02.parquet": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-02.parquet",
    "yellow_tripdata_2024-03.parquet": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet",
    "taxi_zone_lookup.csv": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
}

for nom, url in FICHIERS.items():
    cible = os.path.join(DOSSIER, nom)
    if os.path.exists(cible):
        print(f"Déjà présent : {nom}")
        continue
    print(f"Téléchargement de {nom}...")
    urllib.request.urlretrieve(url, cible)
    taille_mo = os.path.getsize(cible) / (1024 * 1024)
    print(f"OK : {nom} ({taille_mo:.1f} Mo)")