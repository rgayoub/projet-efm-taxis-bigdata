import time
import statistics
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Sujet04-Benchmarks-Parquet")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

def mesurer_mediane(nom, fn, essais=3):
    temps = []
    for i in range(1, essais + 1):
        t0 = time.perf_counter()
        fn()
        dt = time.perf_counter() - t0
        temps.append(dt)
    med = statistics.median(temps)
    detail = ", ".join(f"{t:.2f}s" for t in temps)
    print(f"[BENCH] {nom:<40} | essais: [{detail}] | médiane: {med:.2f}s")
    return med

# Préparation d'un mois (janvier 2024) en CSV pour comparer CSV vs Parquet
df_jan = spark.read.parquet("/propre/taxis_trajets").filter(
    F.col("date").between("2024-01-01", "2024-01-31")
)
df_jan.write.mode("overwrite").option("header", True).csv("/tmp_bench/jan_csv")

# 1. CSV vs Parquet sur janvier 2024
mesurer_mediane(
    "1a. CSV (janvier 2024, 1 mois)",
    lambda: spark.read.csv("/tmp_bench/jan_csv", header=True, inferSchema=True)
                 .groupBy("zone_id").count().collect()
)

mesurer_mediane(
    "1b. Parquet (janvier 2024, 1 mois)",
    lambda: spark.read.parquet("/propre/taxis_trajets")
                 .filter(F.col("date").between("2024-01-01", "2024-01-31"))
                 .groupBy("zone_id").count().collect()
)

# 2. Élagage de partitions : 1 journée vs tout le mois
q_jour = (
    spark.read.parquet("/propre/taxis_trajets")
    .filter(F.col("date") == "2024-01-15")
    .groupBy("zone_id").count()
)
mesurer_mediane("2a. Parquet (1 journée : 2024-01-15)", lambda: q_jour.collect())

print("\n--- Plan d'exécution 1 journée (PartitionFilters) ---")
q_jour.explain()

# 3. Trop de partitions (7 jours partitionnés par date ET zone_id = ~1800 petits dossiers)
df_7j = spark.read.parquet("/propre/taxis_trajets").filter(
    F.col("date").between("2024-01-01", "2024-01-07")
)
df_7j.write.mode("overwrite").partitionBy("date", "zone_id").parquet("/tmp_bench/trop_partitions")

mesurer_mediane(
    "3a. 7 jours bien partitionnés (par date)",
    lambda: spark.read.parquet("/propre/taxis_trajets")
                 .filter(F.col("date").between("2024-01-01", "2024-01-07"))
                 .groupBy("zone_id").count().collect()
)

mesurer_mediane(
    "3b. 7 jours TROP partitionnés (date+zone)",
    lambda: spark.read.parquet("/tmp_bench/trop_partitions")
                 .groupBy("zone_id").count().collect()
)

spark.stop()