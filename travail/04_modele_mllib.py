import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

spark = (
    SparkSession.builder
    .appName("Sujet04-Modele-MLlib")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. Lecture de la grille propre et des noms de zones depuis HDFS
grille = spark.read.parquet("/propre/grille_zone_heure")
zones = (
    spark.read.csv("/brut/taxis/taxi_zone_lookup.csv", header=True, inferSchema=True)
    .select(F.col("LocationID").cast("int").alias("zone_id"), "Borough", "Zone")
)

# 2. Variables calendrier + historique via lag() par zone (connues avant l'heure cible)
w = Window.partitionBy("zone_id").orderBy("heure")

df_feat = (
    grille
    .withColumn("heure_jour", F.hour("heure"))
    .withColumn("jour_semaine", F.dayofweek("heure"))
    .withColumn("est_weekend", F.when(F.dayofweek("heure").isin(1, 7), 1).otherwise(0))
    .withColumn("lag_1h", F.lag("demande", 1).over(w))
    .withColumn("lag_2h", F.lag("demande", 2).over(w))
    .withColumn("lag_24h", F.lag("demande", 24).over(w))
    .withColumn("lag_168h", F.lag("demande", 168).over(w))
    .filter(F.col("date") >= F.lit("2024-01-08"))  # 7 premiers jours retirés car lag_168h nul
    .dropna(subset=["lag_1h", "lag_2h", "lag_24h", "lag_168h"])
)

# 3. Découpage temporel strict (jamais aléatoire)
train_df = df_feat.filter(F.col("date") <= F.lit("2024-02-29")).cache()
val_df   = df_feat.filter((F.col("date") >= F.lit("2024-03-01")) & (F.col("date") <= F.lit("2024-03-15")))
test_df  = df_feat.filter(F.col("date") >= F.lit("2024-03-16"))

print(f"Lignes Train : {train_df.count():,} | Val : {val_df.count():,} | Test : {test_df.count():,}")

# 4. Référence naïve 1 : moyenne historique par (zone_id, heure_jour) calculée sur TRAIN uniquement
ref_moy = train_df.groupBy("zone_id", "heure_jour").agg(F.avg("demande").alias("pred_naive_moy"))

# 5. Pipeline Spark MLlib (VectorAssembler + RandomForest)
cols_features = ["zone_id", "heure_jour", "jour_semaine", "est_weekend", "lag_1h", "lag_2h", "lag_24h", "lag_168h"]
assembler = VectorAssembler(inputCols=cols_features, outputCol="features")
rf = RandomForestRegressor(
    featuresCol="features",
    labelCol="demande",
    numTrees=20,
    maxDepth=6,
    seed=42
)
pipeline = Pipeline(stages=[assembler, rf])

t0 = time.perf_counter()
model = pipeline.fit(train_df)
duree_fit = time.perf_counter() - t0
print(f"Entraînement terminé en {duree_fit:.2f}s")

# 6. Évaluation sur Validation et Test
eval_mae = RegressionEvaluator(labelCol="demande", predictionCol="pred_modele", metricName="mae")

pred_val = model.transform(val_df).withColumn("pred_modele", F.greatest(F.lit(0.0), F.col("prediction")))
print(f"MAE Validation (Modèle RF) : {eval_mae.evaluate(pred_val):.3f}")

pred_test = (
    model.transform(test_df)
    .withColumn("pred_modele", F.greatest(F.lit(0.0), F.col("prediction")))
    .join(ref_moy, on=["zone_id", "heure_jour"], how="left")
    .withColumn("pred_naive_moy", F.coalesce(F.col("pred_naive_moy"), F.lit(0.0)))
    .withColumn("err_modele", F.abs(F.col("demande") - F.col("pred_modele")))
    .withColumn("err_naive_moy", F.abs(F.col("demande") - F.col("pred_naive_moy")))
    .withColumn("err_naive_24h", F.abs(F.col("demande") - F.col("lag_24h")))
)

glob = pred_test.agg(
    F.avg("err_modele").alias("mae_modele"),
    F.avg("err_naive_moy").alias("mae_naive_moy"),
    F.avg("err_naive_24h").alias("mae_naive_24h")
).collect()[0]

print("\n--- RÉSULTATS SUR LE JEU DE TEST (16–31 mars 2024) ---")
print(f"MAE Référence naïve (moyenne historique) : {glob['mae_naive_moy']:.3f}")
print(f"MAE Référence naïve (veille lag_24h)     : {glob['mae_naive_24h']:.3f}")
print(f"MAE Modèle RandomForest MLlib            : {glob['mae_modele']:.3f}")

# 7. Où le modèle gagne / où il perd (par zone)
par_zone = (
    pred_test.groupBy("zone_id")
    .agg(
        F.avg("err_modele").alias("mae_modele"),
        F.avg("err_naive_moy").alias("mae_naive"),
        F.avg("demande").alias("demande_moy")
    )
    .withColumn("gain_mae", F.col("mae_naive") - F.col("mae_modele"))
    .join(zones, on="zone_id", how="left")
)

print("\n--- TOP 5 ZONES OÙ LE MODÈLE GAGNE LE PLUS ---")
par_zone.orderBy(F.desc("gain_mae")).select("zone_id", "Zone", "demande_moy", "mae_naive", "mae_modele", "gain_mae").show(5, truncate=False)

print("--- TOP 5 ZONES OÙ LE MODÈLE PERD (OU GAGNE LE MOINS) ---")
par_zone.orderBy(F.asc("gain_mae")).select("zone_id", "Zone", "demande_moy", "mae_naive", "mae_modele", "gain_mae").show(5, truncate=False)

# 8. Sauvegarde des prévisions dans HDFS pour l'étape MongoDB
sortie = pred_test.select(
    "zone_id",
    "heure",
    "date",
    F.col("demande").alias("observe"),
    F.round("pred_modele", 2).alias("prevu"),
    F.lit("rf_v1").alias("version_modele")
)
sortie.write.mode("overwrite").partitionBy("date").parquet("/propre/predictions_test")
print("Prévisions Test sauvegardées dans HDFS : /propre/predictions_test")

spark.stop()