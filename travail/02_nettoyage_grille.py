from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Sujet04-Nettoyage-Grille")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. Lecture depuis HDFS
df_brut = spark.read.parquet("/brut/taxis/yellow_tripdata_2024-*.parquet")
zones = (
    spark.read.csv("/brut/taxis/taxi_zone_lookup.csv", header=True, inferSchema=True)
    .select(F.col("LocationID").cast("int").alias("zone_id"), "Borough", "Zone")
    .filter(F.col("zone_id").between(1, 263))
)

n_brut = df_brut.count()
print(f"Lignes brutes lues depuis HDFS : {n_brut:,}")

# 2. Règles de nettoyage (journées entières Q1 2024, pas de valeurs aberrantes)
df_date = df_brut.filter(
    (F.col("tpep_pickup_datetime") >= F.lit("2024-01-01 00:00:00")) &
    (F.col("tpep_pickup_datetime") <  F.lit("2024-04-01 00:00:00"))
)
n_date = df_date.count()

df_zone = df_date.filter(F.col("PULocationID").cast("int").between(1, 263))
n_zone = df_zone.count()

df_propre = (
    df_zone
    .filter(
        (F.col("tpep_dropoff_datetime") >= F.col("tpep_pickup_datetime")) &
        (F.col("trip_distance") >= 0) &
        (F.col("fare_amount") >= 0)
    )
    .withColumn("zone_id", F.col("PULocationID").cast("int"))
    .withColumn("heure", F.date_trunc("hour", F.col("tpep_pickup_datetime")))
    .withColumn("date", F.to_date(F.col("tpep_pickup_datetime")))
    .select("zone_id", "heure", "date")
)
n_propre = df_propre.count()

print("--- BILAN QUALITÉ (à noter pour le rapport) ---")
print(f"Brut total               : {n_brut:,}")
print(f"Rejetés hors Q1 2024     : {n_brut - n_date:,}")
print(f"Rejetés zone 264/265     : {n_date - n_zone:,}")
print(f"Rejetés trajets invalides: {n_zone - n_propre:,}")
print(f"Propres conservés        : {n_propre:,}")

# 3. Sauvegarde trajets propres en Parquet partitionné par date
df_propre.write.mode("overwrite").partitionBy("date").parquet("/propre/taxis_trajets")
print("Trajets propres écrits dans HDFS : /propre/taxis_trajets")

# 4. Grille complète zone x heure (heures vides = 0)
comptages = df_propre.groupBy("zone_id", "heure").agg(F.count("*").alias("demande"))

heures = spark.range(1).select(
    F.explode(
        F.sequence(
            F.lit("2024-01-01 00:00:00").cast("timestamp"),
            F.lit("2024-03-31 23:00:00").cast("timestamp"),
            F.expr("INTERVAL 1 HOUR")
        )
    ).alias("heure")
)

grille = (
    zones.select("zone_id")
    .crossJoin(heures)
    .join(comptages, on=["zone_id", "heure"], how="left")
    .withColumn("demande", F.coalesce(F.col("demande"), F.lit(0)).cast("int"))
    .withColumn("date", F.to_date(F.col("heure")))
)

grille.write.mode("overwrite").partitionBy("date").parquet("/propre/grille_zone_heure")

# 5. Vérification des totaux (conservation des trajets)
total_grille = spark.read.parquet("/propre/grille_zone_heure").agg(F.sum("demande"), F.count("*")).collect()[0]
print(f"Total cases grille       : {total_grille[1]:,}")
print(f"Somme des demandes       : {total_grille[0]:,} (doit égaler Propres conservés : {n_propre:,})")

spark.stop()