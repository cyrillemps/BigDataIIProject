import time
from pyspark.sql import SparkSession, functions as F


input_path = "/tmp/s3_check.csv"
output_path = "/tmp/accidents_heure_atm_departement"

started = time.perf_counter()
spark = (
    SparkSession.builder
    .appName("BAAC-2025-heure-meteo-departement")
    .getOrCreate()
)

try:
    df = (
        spark.read
        .option("header", "true")
        .option("sep", ";")
        .option("inferSchema", "false")
        .csv(input_path)
    )

    required = {"Num_Acc", "hrmn", "dep", "atm"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Colonnes absentes : {sorted(missing)}")

    total_rows = df.count()

    duplicate_ids = (
        df.groupBy("Num_Acc")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    valid_hour = F.col("hrmn").rlike(
        r"^([01][0-9]|2[0-3]):[0-5][0-9]$"
    )

    invalid_hours = df.filter(~valid_hour).count()

    atm = F.trim(F.coalesce(F.col("atm"), F.lit("")))

    clean = (
        df.filter(
            F.col("Num_Acc").isNotNull()
            & (F.trim(F.col("Num_Acc")) != "")
            & F.col("dep").isNotNull()
            & (F.trim(F.col("dep")) != "")
            & valid_hour
        )
        .withColumn("heure", F.substring(F.trim(F.col("hrmn")), 1, 2))
        .withColumn(
            "atm",
            F.when(atm.isin("", "-1"), F.lit("-1")).otherwise(atm),
        )
        .select("Num_Acc", "dep", "heure", "atm")
    )

    unknown_atm = clean.filter(F.col("atm") == "-1").count()

    result = (
        clean.groupBy("dep", "heure", "atm")
        .agg(F.countDistinct("Num_Acc").alias("nb_accidents"))
        .orderBy("dep", "heure", "atm")
    )

    expected_unique_ids = clean.select("Num_Acc").distinct().count()
    result_total = result.agg(F.sum("nb_accidents")).first()[0] or 0

    if result_total != expected_unique_ids:
        raise ValueError(
            f"Contrôle échoué : total agrégé {result_total}, "
            f"identifiants uniques {expected_unique_ids}"
        )

    (
        result.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .option("sep", ";")
        .csv(output_path)
    )

    elapsed = time.perf_counter() - started

    print(f"Lignes lues : {total_rows}")
    print(f"Identifiants dupliqués : {duplicate_ids}")
    print(f"Heures invalides : {invalid_hours}")
    print(f"atm non renseigné (-1) : {unknown_atm}")
    print(f"Accidents conservés : {expected_unique_ids}")
    print(f"Total dans le résultat : {result_total}")
    print(f"Résultat local : {output_path}")
    print(f"Durée totale (s) : {elapsed:.2f}")

finally:
    spark.stop()