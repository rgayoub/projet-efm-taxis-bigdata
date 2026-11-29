import time
import datetime as dt
import statistics
from pymongo import MongoClient
from pyspark.sql import SparkSession

URI = "mongodb://mongo-router:27017"

# 1. Connexion au routeur MongoDB et activation du sharding
client = MongoClient(URI)
db = client.projet
if "previsions_taxis" not in db.list_collection_names():
    client.admin.command("enableSharding", "projet")
    client.admin.command("shardCollection", "projet.previsions_taxis", key={"_id": "hashed"})

col = db.previsions_taxis
# S'assurer qu'il n'y a pas encore d'index secondaire pour le test "AVANT index"
for idx_name in list(col.index_information().keys()):
    if idx_name != "_id_":
        col.drop_index(idx_name)

# 2. Lecture depuis HDFS et écriture parallèle + idempotente depuis les workers Spark
spark = SparkSession.builder.appName("Sujet04-Vers-MongoDB").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df_pred = spark.read.parquet("/propre/predictions_test")

def ecrire_partition(lignes):
    from pymongo import MongoClient, ReplaceOne
    connexion = MongoClient(URI)
    collection = connexion.projet.previsions_taxis
    lot = []
    for r in lignes:
        h_iso = r.heure.strftime("%Y-%m-%dT%H:%M:%S")
        doc_id = f"{r.zone_id}_{h_iso}_{r.version_modele}"
        doc = {
            "_id": doc_id,
            "zone_id": int(r.zone_id),
            "heure": r.heure,
            "version_modele": r.version_modele,
            "observe": int(r.observe),
            "prevu": float(r.prevu),
        }
        lot.append(ReplaceOne({"_id": doc_id}, doc, upsert=True))
        if len(lot) == 1000:
            collection.bulk_write(lot, ordered=False)
            lot = []
    if lot:
        collection.bulk_write(lot, ordered=False)
    connexion.close()

df_pred.foreachPartition(ecrire_partition)
spark.stop()

# 3. Vérification des totaux et répartition entre les 2 shards
total_docs = col.count_documents({})
print(f"\nTotal documents dans projet.previsions_taxis : {total_docs:,}")
for s in col.aggregate([{"$collStats": {"count": {}}}]):
    print(f"  {s['shard']} : {s['count']:,} documents")

# 4. Test de latence p95 sur 100 requêtes (AVANT puis APRÈS index sur zone_id + heure)
zones_test = [79, 132, 148, 186, 234, 249, 114, 239, 142, 161]
t_debut = dt.datetime(2024, 3, 18, 0, 0)
t_fin   = dt.datetime(2024, 3, 19, 0, 0)

def bench_p95(label):
    latences_ms = []
    for i in range(100):
        z = zones_test[i % len(zones_test)]
        t0 = time.perf_counter()
        _ = list(col.find({"zone_id": z, "heure": {"$gte": t_debut, "$lt": t_fin}}).sort("heure", 1))
        latences_ms.append((time.perf_counter() - t0) * 1000.0)
    latences_ms.sort()
    p50 = statistics.median(latences_ms)
    p95 = latences_ms[94]  # 95e centile sur 100 mesures
    print(f"[MONGO] {label:<22} | p50: {p50:.2f} ms | p95: {p95:.2f} ms")
    return p95

def stage_plan():
    exp = col.find({"zone_id": 79, "heure": {"$gte": t_debut, "$lt": t_fin}}).sort("heure", 1).explain()
    txt = str(exp)
    if "IXSCAN" in txt:
        return "IXSCAN (index utilisé)"
    if "COLLSCAN" in txt:
        return "COLLSCAN (scan complet)"
    return "AUTRE"

print("\n--- BENCHMARK LATENCE MONGODB (100 requêtes : prochaines 24h d'une zone) ---")
print("Plan AVANT index :", stage_plan())
bench_p95("AVANT index")

col.create_index([("zone_id", 1), ("heure", 1)])
print("Plan APRÈS index :", stage_plan())
bench_p95("APRÈS index (zone,heure)")

# 5. Génération de la courbe Observé vs Prévu depuis MongoDB
try:
    import matplotlib.pyplot as plt

    t1 = dt.datetime(2024, 3, 18, 0, 0)
    t2 = dt.datetime(2024, 3, 20, 0, 0)

    fig, axes = plt.subplots(2, 1, figsize=(11, 7), sharex=True)
    for ax, (zid, nom) in zip(axes, [(79, "Zone 79 - East Village (modèle meilleur)"), (132, "Zone 132 - JFK Airport (vols externes absents)")]):
        docs = list(col.find({"zone_id": zid, "heure": {"$gte": t1, "$lt": t2}}).sort("heure", 1))
        heures = [d["heure"] for d in docs]
        obs = [d["observe"] for d in docs]
        prev = [d["prevu"] for d in docs]
        ax.plot(heures, obs, label="Observé (réel)", linewidth=2)
        ax.plot(heures, prev, label="Prévu (RandomForest MLlib)", linestyle="--", linewidth=2)
        ax.set_title(nom)
        ax.set_ylabel("Départs / heure")
        ax.legend()
        ax.grid(True, alpha=0.3)

    plt.xlabel("Date / Heure (48h de test : 18–19 mars 2024)")
    plt.tight_layout()
    plt.savefig("/home/jovyan/work/courbe_previsions.png", dpi=150)
    print("\nGraphique enregistré : travail/courbe_previsions.png")
except Exception as e:
    print(f"Note graphique : {e}")

client.close()