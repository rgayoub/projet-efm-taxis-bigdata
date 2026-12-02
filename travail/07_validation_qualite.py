
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pymongo import MongoClient

spark = (
    SparkSession.builder
    .appName("Sujet04-Validation-Qualite")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

debut = time.perf_counter()
resultats = []


def verifier(nom, obtenu, attendu):
    succes = obtenu == attendu

    resultats.append({
        "controle": nom,
        "obtenu": obtenu,
        "attendu": attendu,
        "statut": "PASS" if succes else "FAIL"
    })

    statut = "PASS" if succes else "FAIL"
    print(f"[{statut}] {nom}")
    print(f"       Obtenu : {obtenu} | Attendu : {attendu}")


def compter_nulls(df, colonnes):
    condition = F.lit(False)
    for colonne in colonnes:
        condition = condition | F.col(colonne).isNull()
    return df.filter(condition).count()


def compter_doublons(df, cles):
    return (
        df.groupBy(*cles)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


print("\n===== VALIDATION QUALITE =====\n")

# 1. Chargement des datasets HDFS

trajets = spark.read.parquet("/propre/taxis_trajets")
grille = spark.read.parquet("/propre/grille_zone_heure")
predictions = spark.read.parquet("/propre/predictions_test")

# 2. Validation des trajets nettoyes

print("\n--- TRAJETS NETTOYES ---")

n_trajets = trajets.count()

verifier(
    "Nombre de trajets propres",
    n_trajets,
    9381928
)

verifier(
    "Trajets contenant des valeurs nulles",
    compter_nulls(trajets, ["zone_id", "heure", "date"]),
    0
)

verifier(
    "Trajets avec zone invalide",
    trajets.filter(
        ~F.col("zone_id").between(1, 263)
    ).count(),
    0
)

# 3. Validation de la grille zone x heure

print("\n--- GRILLE ZONE X HEURE ---")

verifier(
    "Nombre de lignes de la grille",
    grille.count(),
    263 * 91 * 24
)

verifier(
    "Nombre de zones distinctes",
    grille.select("zone_id").distinct().count(),
    263
)

verifier(
    "Nombre d'heures distinctes",
    grille.select("heure").distinct().count(),
    2184
)

verifier(
    "Cles zone-heure dupliquees",
    compter_doublons(grille, ["zone_id", "heure"]),
    0
)

verifier(
    "Lignes contenant des valeurs nulles",
    compter_nulls(
        grille, ["zone_id", "heure", "demande", "date"]
    ),
    0
)

verifier(
    "Demandes negatives",
    grille.filter(F.col("demande") < 0).count(),
    0
)

verifier(
    "Zones invalides dans la grille",
    grille.filter(
        ~F.col("zone_id").between(1, 263)
    ).count(),
    0
)

# Construction independante des cles attendues

zones_attendues = spark.range(1, 264).select(
    F.col("id").cast("int").alias("zone_id")
)

heures_attendues = spark.range(1).select(
    F.explode(
        F.sequence(
            F.lit("2024-01-01 00:00:00").cast("timestamp"),
            F.lit("2024-03-31 23:00:00").cast("timestamp"),
            F.expr("INTERVAL 1 HOUR")
        )
    ).alias("heure")
)

cles_attendues = zones_attendues.crossJoin(
    heures_attendues
)

cles_reelles = grille.select("zone_id", "heure")

verifier(
    "Combinaisons zone-heure manquantes",
    cles_attendues.join(
        cles_reelles,
        ["zone_id", "heure"],
        "left_anti"
    ).count(),
    0
)

verifier(
    "Combinaisons zone-heure inattendues",
    cles_reelles.join(
        cles_attendues,
        ["zone_id", "heure"],
        "left_anti"
    ).count(),
    0
)

total_demande = grille.agg(
    F.sum("demande")
).first()[0]

verifier(
    "Conservation du nombre de trajets",
    total_demande,
    n_trajets
)

n_zero = grille.filter(F.col("demande") == 0).count()

print(f"[INFO] Cases avec demande nulle : {n_zero}")

# 4. Recalcul independant d'un agregat

print("\n--- VERIFICATION D'UN AGREGAT ---")

zone_test = 79
heure_test = "2024-01-15 08:00:00"

nombre_recalcule = trajets.filter(
    (F.col("zone_id") == zone_test)
    & (
        F.col("heure")
        == F.lit(heure_test).cast("timestamp")
    )
).count()

ligne_grille = grille.filter(
    (F.col("zone_id") == zone_test)
    & (
        F.col("heure")
        == F.lit(heure_test).cast("timestamp")
    )
).select("demande").first()

demande_grille = (
    ligne_grille["demande"]
    if ligne_grille is not None
    else None
)

verifier(
    f"Agregat zone {zone_test} - {heure_test}",
    demande_grille,
    nombre_recalcule
)

# 5. Validation des predictions MLlib

print("\n--- PREDICTIONS MLLIB ---")

n_predictions = predictions.count()

verifier(
    "Nombre de predictions",
    n_predictions,
    263 * 16 * 24
)

verifier(
    "Cles de prediction dupliquees",
    compter_doublons(
        predictions,
        ["zone_id", "heure", "version_modele"]
    ),
    0
)

verifier(
    "Predictions contenant des valeurs nulles",
    compter_nulls(
        predictions,
        [
            "zone_id", "heure", "observe",
            "prevu", "version_modele"
        ]
    ),
    0
)

verifier(
    "Predictions negatives ou NaN",
    predictions.filter(
        (F.col("prevu") < 0)
        | F.isnan("prevu")
    ).count(),
    0
)

verifier(
    "Predictions hors periode de test",
    predictions.filter(
        (F.col("heure") < F.lit("2024-03-16").cast("timestamp"))
        | (F.col("heure") >= F.lit("2024-04-01").cast("timestamp"))
    ).count(),
    0
)

mae = predictions.agg(
    F.avg(
        F.abs(F.col("observe") - F.col("prevu"))
    )
).first()[0]

print(f"[INFO] MAE des predictions stockees : {mae:.4f}")

# 6. Validation MongoDB

print("\n--- COHERENCE HDFS / MONGODB ---")

client = MongoClient(
    "mongodb://mongo-router:27017",
    serverSelectionTimeoutMS=10000
)

collection = client.projet.previsions_taxis
filtre = {"version_modele": "rf_v1"}

n_mongo = collection.count_documents(filtre)

verifier(
    "Nombre de documents MongoDB rf_v1",
    n_mongo,
    n_predictions
)

doublons_mongo = list(collection.aggregate([
    {"$match": filtre},
    {"$group": {
        "_id": {
            "zone": "$zone_id",
            "heure": "$heure",
            "version": "$version_modele"
        },
        "n": {"$sum": 1}
    }},
    {"$match": {"n": {"$gt": 1}}},
    {"$count": "doublons"}
]))

verifier(
    "Cles metier MongoDB dupliquees",
    doublons_mongo[0]["doublons"] if doublons_mongo else 0,
    0
)

total_hdfs = predictions.agg(
    F.sum("observe")
).first()[0]

total_mongo = list(collection.aggregate([
    {"$match": filtre},
    {"$group": {
        "_id": None,
        "total": {"$sum": "$observe"}
    }}
]))

verifier(
    "Conservation des observations HDFS vers MongoDB",
    total_mongo[0]["total"] if total_mongo else 0,
    total_hdfs
)

client.close()

# 7. Rapport de validation

reussis = sum(r["statut"] == "PASS" for r in resultats)
echoues = len(resultats) - reussis
duree = round(time.perf_counter() - debut, 2)

rapport = {
    "projet": "NYC Taxi Demand",
    "nombre_controles": len(resultats),
    "controles_reussis": reussis,
    "controles_echoues": echoues,
    "trajets_propres": n_trajets,
    "cases_demande_zero": n_zero,
    "nombre_predictions": n_predictions,
    "documents_mongodb": n_mongo,
    "mae_predictions_stockees": round(mae, 4),
    "duree_secondes": duree,
    "controles": resultats
}

chemin = Path("/home/jovyan/work/validation_qualite.json")

with chemin.open("w", encoding="utf-8") as fichier:
    json.dump(
        rapport, fichier,
        ensure_ascii=False,
        indent=4
    )

print("\n===== BILAN FINAL =====")
print(f"Controles effectues : {len(resultats)}")
print(f"PASS : {reussis}")
print(f"FAIL : {echoues}")
print(f"Duree : {duree} secondes")
print(f"Rapport JSON : {chemin}")

spark.stop()

if echoues:
    raise SystemExit(1)
