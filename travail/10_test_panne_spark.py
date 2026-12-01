
import sys
import json
import time
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator


# ==================================================
# 1. CONFIGURATION
# ==================================================

MODE = sys.argv[1] if len(sys.argv) > 1 else "normal"

if MODE not in ["normal", "panne"]:
    raise ValueError("Mode attendu : normal ou panne")

SORTIE = Path("/home/jovyan/work")

spark = (
    SparkSession.builder
    .appName(f"Sujet04-Test-Panne-{MODE}")
    .getOrCreate()
)

# INFO pour conserver les preuves de reexecution
# des taches et de perte d'executor.
spark.sparkContext.setLogLevel("INFO")

debut_total = time.perf_counter()


def maintenant():
    return datetime.now(timezone.utc).isoformat()


def marqueur(message):
    print(
        f"\n[EXPERIENCE] {maintenant()} | {message}",
        flush=True
    )


marqueur(f"MODE : {MODE}")

assert spark.sparkContext.master.startswith("spark://"), (
    "Le test doit etre execute sur le cluster Spark"
)


# ==================================================
# 2. PREPARATION IDENTIQUE AU SCRIPT 04
# ==================================================

grille = spark.read.parquet(
    "/propre/grille_zone_heure"
)

w = Window.partitionBy("zone_id").orderBy("heure")

df_feat = (
    grille
    .withColumn("heure_jour", F.hour("heure"))
    .withColumn("jour_semaine", F.dayofweek("heure"))
    .withColumn(
        "est_weekend",
        F.when(
            F.dayofweek("heure").isin(1, 7), 1
        ).otherwise(0)
    )
    .withColumn("lag_1h", F.lag("demande", 1).over(w))
    .withColumn("lag_2h", F.lag("demande", 2).over(w))
    .withColumn("lag_24h", F.lag("demande", 24).over(w))
    .withColumn("lag_168h", F.lag("demande", 168).over(w))
    .filter(F.col("date") >= F.lit("2024-01-08"))
    .dropna(
        subset=[
            "lag_1h",
            "lag_2h",
            "lag_24h",
            "lag_168h"
        ]
    )
)

train_df = df_feat.filter(
    F.col("date") <= F.lit("2024-02-29")
).cache()

val_df = df_feat.filter(
    F.col("date").between(
        "2024-03-01", "2024-03-15"
    )
)

test_df = df_feat.filter(
    F.col("date") >= F.lit("2024-03-16")
)

n_train = train_df.count()
n_val = val_df.count()
n_test = test_df.count()

marqueur("DONNEES PREPAREES")

print(f"Train : {n_train}")
print(f"Validation : {n_val}")
print(f"Test : {n_test}", flush=True)


# ==================================================
# 3. MODELE IDENTIQUE AU SCRIPT ORIGINAL
# ==================================================

cols_features = [
    "zone_id",
    "heure_jour",
    "jour_semaine",
    "est_weekend",
    "lag_1h",
    "lag_2h",
    "lag_24h",
    "lag_168h"
]

assembler = VectorAssembler(
    inputCols=cols_features,
    outputCol="features"
)

rf = RandomForestRegressor(
    featuresCol="features",
    labelCol="demande",
    numTrees=20,
    maxDepth=6,
    seed=42
)

pipeline = Pipeline(stages=[assembler, rf])


# ==================================================
# 4. ENTRAINEMENT CHRONOMETRE
# ==================================================

spark.sparkContext.setJobGroup(
    f"fit-{MODE}",
    f"Random Forest training - {MODE}"
)

debut_fit_utc = maintenant()

marqueur("FIT_START")

if MODE == "panne":
    print(
        "\n>>> ARRETER WORKER 2 PENDANT LE FIT <<<\n",
        flush=True
    )

t0 = time.perf_counter()

model = pipeline.fit(train_df)

duree_fit = time.perf_counter() - t0
fin_fit_utc = maintenant()

marqueur("FIT_END")

print(
    f"Duree entrainement : {duree_fit:.4f} s",
    flush=True
)

spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
spark.sparkContext.setLocalProperty("spark.job.description", None)
spark.sparkContext.setLocalProperty("spark.job.interruptOnCancel", None)


# ==================================================
# 5. EVALUATION
# ==================================================

spark.sparkContext.setLogLevel("WARN")

evaluator = RegressionEvaluator(
    labelCol="demande",
    predictionCol="pred_modele",
    metricName="mae"
)

pred_val = model.transform(val_df).withColumn(
    "pred_modele",
    F.greatest(F.lit(0.0), F.col("prediction"))
)

mae_val = evaluator.evaluate(pred_val)

ref_moy = train_df.groupBy(
    "zone_id", "heure_jour"
).agg(
    F.avg("demande").alias("pred_naive_moy")
)

pred_test = (
    model.transform(test_df)
    .withColumn(
        "pred_modele",
        F.greatest(F.lit(0.0), F.col("prediction"))
    )
    .join(
        ref_moy,
        on=["zone_id", "heure_jour"],
        how="left"
    )
    .withColumn(
        "pred_naive_moy",
        F.coalesce(
            F.col("pred_naive_moy"),
            F.lit(0.0)
        )
    )
)

metrics = pred_test.agg(
    F.count("*").alias("nombre_predictions"),
    F.avg(
        F.abs(F.col("demande") - F.col("pred_modele"))
    ).alias("mae_rf"),
    F.avg(
        F.abs(F.col("demande") - F.col("pred_naive_moy"))
    ).alias("mae_naive_moy"),
    F.avg(
        F.abs(F.col("demande") - F.col("lag_24h"))
    ).alias("mae_naive_24h")
).first()

assert metrics["nombre_predictions"] == n_test


# ==================================================
# 6. EXPORT DES PREUVES
# ==================================================

rapport = {
    "mode": MODE,
    "statut": "SUCCESS",
    "application_id": spark.sparkContext.applicationId,
    "spark_master": spark.sparkContext.master,
    "spark_version": spark.version,
    "debut_fit_utc": debut_fit_utc,
    "fin_fit_utc": fin_fit_utc,
    "duree_fit_s": round(duree_fit, 4),
    "duree_totale_s": round(
        time.perf_counter() - debut_total, 4
    ),
    "train": n_train,
    "validation": n_val,
    "test": n_test,
    "nombre_predictions": metrics["nombre_predictions"],
    "hyperparametres": {
        "numTrees": 20,
        "maxDepth": 6,
        "seed": 42
    },
    "features": cols_features,
    "mae_validation": round(mae_val, 6),
    "mae_test_rf": round(metrics["mae_rf"], 6),
    "mae_test_naive_moy": round(
        metrics["mae_naive_moy"], 6
    ),
    "mae_test_naive_24h": round(
        metrics["mae_naive_24h"], 6
    )
}

fichier = SORTIE / f"10_{MODE}.json"

with fichier.open("w", encoding="utf-8") as f:
    json.dump(
        rapport,
        f,
        indent=4,
        ensure_ascii=False
    )

print("\n===== BILAN FINAL =====")
print(json.dumps(rapport, indent=2))
print(f"\n[SUCCESS] Rapport : {fichier}")

train_df.unpersist()
spark.stop()
