
import csv
import json
import time
import statistics
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Sujet04-Benchmarks-Avances")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

DEBUT = time.perf_counter()
SOURCE = "/propre/taxis_trajets"
TEMP = "/tmp_bench/validation_avancee"
SORTIE = Path("/home/jovyan/work")

ESSAIS = 3
resultats = []
stockage = []

jvm = spark.sparkContext._jvm
conf = spark.sparkContext._jsc.hadoopConfiguration()


# ==================================================
# 1. OUTILS DE MESURE
# ==================================================

def mesurer(nom, fonction, volume, categorie):
    spark.catalog.clearCache()

    print(f"\n[BENCH] {nom}", flush=True)

    # Echauffement non chronometre
    reference = fonction()

    temps = []

    for i in range(ESSAIS):
        t0 = time.perf_counter()
        resultat = fonction()
        duree = time.perf_counter() - t0

        if resultat != reference:
            raise RuntimeError(
                f"Resultat instable : {nom}"
            )

        temps.append(duree)

        print(
            f"  Essai {i + 1}/{ESSAIS}: "
            f"{duree:.3f} s",
            flush=True
        )

    mediane = statistics.median(temps)

    mesure = {
        "categorie": categorie,
        "experience": nom,
        "nombre_lignes": volume,
        "essai_1_s": round(temps[0], 4),
        "essai_2_s": round(temps[1], 4),
        "essai_3_s": round(temps[2], 4),
        "mediane_s": round(mediane, 4),
        "moyenne_s": round(
            statistics.mean(temps), 4
        ),
        "ecart_type_s": round(
            statistics.stdev(temps), 4
        ),
        "debit_lignes_s": round(
            volume / mediane, 2
        )
    }

    resultats.append(mesure)

    print(
        f"  Mediane : {mediane:.3f} s",
        flush=True
    )

    return mediane


def agreger(df):
    # Seuls les resultats agreges sont collectes.
    return sorted(
        (r["zone_id"], r["count"])
        for r in df.groupBy("zone_id")
                   .count()
                   .collect()
    )


def mesurer_stockage(nom, chemin):
    path = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = path.getFileSystem(conf)

    resume = fs.getContentSummary(path)

    fichiers = fs.listFiles(path, True)

    tailles = []

    while fichiers.hasNext():
        fichier = fichiers.next()
        nom_fichier = fichier.getPath().getName()

        if not nom_fichier.startswith(("_", ".")):
            tailles.append(fichier.getLen())

    mesure = {
        "dataset": nom,
        "chemin": chemin,
        "taille_octets": sum(tailles),
        "taille_mio": round(
            sum(tailles) / 1024**2, 4
        ),
        "espace_hdfs_mio": round(
            resume.getSpaceConsumed() / 1024**2, 4
        ),
        "nombre_fichiers_donnees": len(tailles),
        "nombre_dossiers": resume.getDirectoryCount(),
        "petits_fichiers_moins_1_mio": sum(
            t < 1024**2 for t in tailles
        ),
        "taille_moyenne_kio": round(
            statistics.mean(tailles) / 1024, 2
        ) if tailles else 0
    }

    stockage.append(mesure)

    print(f"\n[STOCKAGE] {nom}")
    print(json.dumps(mesure, indent=2))

    return mesure


def exporter_csv(chemin, lignes):
    if not lignes:
        return

    with chemin.open(
        "w", encoding="utf-8-sig", newline=""
    ) as fichier:
        writer = csv.DictWriter(
            fichier,
            fieldnames=list(lignes[0].keys()),
            delimiter=";"
        )

        writer.writeheader()
        writer.writerows(lignes)


# ==================================================
# 2. CONFIGURATION EXPERIMENTALE
# ==================================================

print("\n===== BENCHMARKS AVANCES =====")

configuration = {
    "date_execution_utc": datetime.now(
        timezone.utc
    ).isoformat(),
    "spark_version": spark.version,
    "spark_master": spark.sparkContext.master,
    "application_id": spark.sparkContext.applicationId,
    "parallelisme": spark.sparkContext.defaultParallelism,
    "executor_memory": spark.sparkContext.getConf().get(
        "spark.executor.memory", "non specifie"
    ),
    "shuffle_partitions": spark.conf.get(
        "spark.sql.shuffle.partitions"
    ),
    "adaptive_execution": spark.conf.get(
        "spark.sql.adaptive.enabled"
    ),
    "timezone_spark": spark.conf.get(
        "spark.sql.session.timeZone"
    ),
    "essais_par_experience": ESSAIS,
    "echauffement": 1,
    "cache_spark": "vide avant chaque experience",
    "cache_systeme": "non purge, potentiellement chaud",
    "machine": "Docker Desktop / WSL2"
}

print(json.dumps(configuration, indent=2))

trajets = spark.read.parquet(SOURCE)


# ==================================================
# 3. SCALABILITE : 1, 2 ET 3 MOIS
# ==================================================

print("\n===== SCALABILITE =====")

periodes = [
    ("1 mois", "2024-01-31"),
    ("2 mois", "2024-02-29"),
    ("3 mois", "2024-03-31")
]

scalabilite = []

for nom, fin in periodes:

    df = trajets.filter(
        F.col("date").between("2024-01-01", fin)
    )

    volume = df.count()

    print(f"\n[VOLUME] {nom}: {volume:,} lignes")

    mediane = mesurer(
        f"Parquet - {nom}",
        lambda df=df: agreger(df),
        volume,
        "Scalabilite"
    )

    scalabilite.append({
        "periode": nom,
        "volume": volume,
        "mediane_s": round(mediane, 4)
    })


# ==================================================
# 4. COMPARAISON CSV / PARQUET EQUITABLE
# ==================================================

print("\n===== CSV VS PARQUET =====")

janvier = trajets.filter(
    F.col("date").between(
        "2024-01-01", "2024-01-31"
    )
).select("zone_id", "heure", "date")

volume_janvier = janvier.count()

csv_path = TEMP + "/janvier_csv"
parquet_path = TEMP + "/janvier_parquet"

# Meme contenu, meme nombre de partitions Spark
# et aucun partitionnement par date sur disque.

janvier = janvier.repartition(8)

janvier.write.mode("overwrite").option(
    "header", True
).csv(csv_path)

janvier.write.mode("overwrite").parquet(
    parquet_path
)

schema = janvier.schema


def lire_csv():
    return spark.read.schema(schema).option(
        "header", True
    ).csv(csv_path)


def lire_parquet():
    return spark.read.parquet(parquet_path)


# Verification des volumes et des agregats

assert lire_csv().count() == volume_janvier
assert lire_parquet().count() == volume_janvier

assert agreger(lire_csv()) == agreger(lire_parquet())

print("[PASS] Equivalence des volumes et agregats")

temps_csv = mesurer(
    "CSV avec schema explicite",
    lambda: agreger(lire_csv()),
    volume_janvier,
    "Formats"
)

temps_parquet = mesurer(
    "Parquet sans partitionnement date",
    lambda: agreger(lire_parquet()),
    volume_janvier,
    "Formats"
)

stock_csv = mesurer_stockage(
    "Janvier CSV", csv_path
)

stock_parquet = mesurer_stockage(
    "Janvier Parquet", parquet_path
)

gain_formats = {
    "acceleration_parquet": round(
        temps_csv / temps_parquet, 4
    ),
    "reduction_temps_pct": round(
        (1 - temps_parquet / temps_csv) * 100,
        2
    ),
    "reduction_stockage_pct": round(
        (
            1 - stock_parquet["taille_octets"]
            / stock_csv["taille_octets"]
        ) * 100,
        2
    )
}


# ==================================================
# 5. PARTITION PRUNING ISOLE
# ==================================================

print("\n===== PARTITION PRUNING =====")

partitionne_path = TEMP + "/janvier_partitionne"

janvier.write.mode("overwrite").partitionBy(
    "date"
).parquet(partitionne_path)

jour = "2024-01-15"

q_non_partitionnee = (
    spark.read.parquet(parquet_path)
    .filter(F.col("date") == jour)
)

q_partitionnee = (
    spark.read.parquet(partitionne_path)
    .filter(F.col("date") == jour)
)

volume_jour = q_partitionnee.count()

assert q_non_partitionnee.count() == volume_jour

assert (
    agreger(q_non_partitionnee)
    == agreger(q_partitionnee)
)

print("[PASS] Equivalence des requetes du 15 janvier")

temps_non_partitionne = mesurer(
    "15 janvier - Parquet non partitionne",
    lambda: agreger(q_non_partitionnee),
    volume_jour,
    "Partition pruning"
)

temps_partitionne = mesurer(
    "15 janvier - Parquet partitionne",
    lambda: agreger(q_partitionnee),
    volume_jour,
    "Partition pruning"
)

print("\n--- PLAN NON PARTITIONNE ---")
q_non_partitionnee.groupBy("zone_id").count().explain()

print("\n--- PLAN PARTITIONNE ---")
q_partitionnee.groupBy("zone_id").count().explain()

gain_partition = {
    "acceleration": round(
        temps_non_partitionne / temps_partitionne,
        4
    ),
    "reduction_temps_pct": round(
        (
            1 - temps_partitionne
            / temps_non_partitionne
        ) * 100,
        2
    )
}

mesurer_stockage(
    "Janvier partitionne par date",
    partitionne_path
)


# ==================================================
# 6. ANALYSE DES PETITS FICHIERS
# ==================================================

print("\n===== SMALL FILES PROBLEM =====")

mesurer_stockage(
    "Trajets propres - partition date",
    SOURCE
)

mesurer_stockage(
    "Grille zone heure",
    "/propre/grille_zone_heure"
)

mesurer_stockage(
    "Predictions MLlib",
    "/propre/predictions_test"
)

# Reutilisation du dataset produit par le script 03.
# Evite de recreer des milliers de petits fichiers.

ancien_path = "/tmp_bench/trop_partitions"

path = jvm.org.apache.hadoop.fs.Path(ancien_path)
fs = path.getFileSystem(conf)

if fs.exists(path):
    mesurer_stockage(
        "7 jours - surpartitionnement date et zone",
        ancien_path
    )
else:
    print(
        "[INFO] Dataset surpartitionne absent. "
        "Relancer le script 03 si necessaire."
    )


# ==================================================
# 7. EXPORT DES RESULTATS
# ==================================================

duree = round(time.perf_counter() - DEBUT, 2)

rapport = {
    "configuration": configuration,
    "benchmarks": resultats,
    "scalabilite": scalabilite,
    "stockage": stockage,
    "comparaison_formats": gain_formats,
    "partition_pruning": gain_partition,
    "duree_totale_s": duree
}

with (
    SORTIE / "08_benchmarks_avances.json"
).open("w", encoding="utf-8") as fichier:
    json.dump(
        rapport,
        fichier,
        indent=4,
        ensure_ascii=False
    )

exporter_csv(
    SORTIE / "08_performances.csv",
    resultats
)

exporter_csv(
    SORTIE / "08_stockage.csv",
    stockage
)

print("\n===== BILAN FINAL =====")

for r in resultats:
    print(
        f"{r['experience']:<45} "
        f"{r['mediane_s']:>8.4f} s"
    )

print("\n--- GAINS CSV / PARQUET ---")
print(json.dumps(gain_formats, indent=2))

print("\n--- GAINS PARTITION PRUNING ---")
print(json.dumps(gain_partition, indent=2))

print(f"\nExperiences realisees : {len(resultats)}")
print(f"Duree totale : {duree} secondes")

print("[SUCCESS] Rapports JSON et CSV generes")

spark.stop()
