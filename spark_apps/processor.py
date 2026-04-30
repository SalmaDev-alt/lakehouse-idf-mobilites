"""
processor.py — Couche Silver
Validation (6 règles), jointure, agrégations, window functions, cache/persist, Hive.

spark-submit processor.py \
  --raw-path    hdfs://namenode:9000/lakehouse/raw \
  --silver-path hdfs://namenode:9000/lakehouse/silver \
  --hive-db     silver_db \
  --log-file    logs/processor.log
"""

import argparse, logging, sys, os
from datetime import datetime, date
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import IntegerType
from pyspark import StorageLevel


def setup_logger(log_file):
    os.makedirs(os.path.dirname(log_file) if os.path.dirname(log_file) else ".", exist_ok=True)
    logger = logging.getLogger("processor")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    logger.addHandler(logging.FileHandler(log_file, encoding="utf-8"))
    logger.addHandler(logging.StreamHandler(sys.stdout))
    for h in logger.handlers: h.setFormatter(fmt)
    return logger


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--raw-path",       required=True)
    p.add_argument("--silver-path",    required=True)
    p.add_argument("--hive-db",        required=True)
    p.add_argument("--log-file",       required=True)
    p.add_argument("--partition-date", default=str(date.today()))
    p.add_argument("--app-name",       default="IDF_Processor")
    return p.parse_args()


def create_spark(app_name, warehouse_dir):
    return (SparkSession.builder
            .appName(app_name)
            .config("spark.sql.warehouse.dir", warehouse_dir)
            .config("spark.sql.parquet.compression.codec", "snappy")
            .config("spark.sql.shuffle.partitions", "20")
            .enableHiveSupport()
            .getOrCreate())


def apply_validation_rules(df, logger):
    initial = df.count()
    logger.info(f"[VALIDATION] Lignes initiales : {initial}")

    # Règle 1 — station_id non null
    df = df.filter(F.col("station_id").isNotNull())
    logger.info(f"[RÈGLE 1] station_id non null : {df.count()}")

    # Règle 2 — nb_validations valide (0 < x < 500000)
    df = df.filter((F.col("nb_validations").cast(IntegerType()) > 0) &
                   (F.col("nb_validations").cast(IntegerType()) < 500000))
    logger.info(f"[RÈGLE 2] nb_validations valide : {df.count()}")

    # Règle 3 — date pas dans le futur
    df = df.filter(F.col("date") <= F.current_date())
    logger.info(f"[RÈGLE 3] date non future : {df.count()}")

    # Règle 4 — heure entre 0 et 23
    df = df.filter((F.col("heure").cast(IntegerType()) >= 0) &
                   (F.col("heure").cast(IntegerType()) <= 23))
    logger.info(f"[RÈGLE 4] heure valide : {df.count()}")

    # Règle 5 — réseau connu
    df = df.filter(F.upper(F.col("reseau")).isin(
        ["METRO","RER","BUS","TRAM","TRANSILIEN"]))
    logger.info(f"[RÈGLE 5] réseau connu : {df.count()}")

    # Règle 6 — dédoublonnage
    df = df.dropDuplicates(["station_id","date","heure","reseau"])
    final = df.count()
    logger.info(f"[RÈGLE 6] après dédoublonnage : {final}")
    logger.info(f"[VALIDATION] {initial - final} lignes rejetées")
    return df


def clean_validations(df):
    return (df
        .withColumn("nb_validations", F.col("nb_validations").cast(IntegerType()))
        .withColumn("heure",          F.col("heure").cast(IntegerType()))
        .withColumn("station_id",     F.trim(F.col("station_id")))
        .withColumn("reseau",         F.upper(F.trim(F.col("reseau"))))
        .withColumn("nom_station",    F.initcap(F.trim(F.col("nom_station"))))
        .withColumn("date",           F.to_date(F.col("date"), "yyyy-MM-dd"))
        .withColumn("annee",          F.year(F.col("date")))
        .withColumn("mois",           F.month(F.col("date")))
        .withColumn("jour_semaine",   F.dayofweek(F.col("date")))
        .withColumn("is_weekend",
            F.when(F.dayofweek(F.col("date")).isin([1,7]), F.lit(True))
             .otherwise(F.lit(False)))
        .withColumn("tranche_horaire",
            F.when(F.col("heure").between(5,9),   F.lit("HEURE_POINTE_MATIN"))
             .when(F.col("heure").between(16,20), F.lit("HEURE_POINTE_SOIR"))
             .when(F.col("heure").between(10,15), F.lit("HEURE_CREUSE_JOURNEE"))
             .otherwise(F.lit("HEURE_CREUSE_NUIT"))))


def clean_incidents(df):
    return (df
        .withColumn("station_id",    F.trim(F.col("station_id")))
        .withColumn("type_incident", F.upper(F.trim(F.col("type_incident"))))
        .withColumn("duree_min",     F.col("duree_min").cast(IntegerType()))
        .withColumn("severite",      F.col("severite").cast(IntegerType()))
        .withColumn("date_incident", F.to_date(F.col("date_incident"), "yyyy-MM-dd"))
        .filter(F.col("station_id").isNotNull())
        .filter(F.col("date_incident").isNotNull()))


def join_datasets(df_val, df_inc, logger):
    logger.info("[JOIN] Jointure validations × incidents (LEFT JOIN)")
    df_inc_agg = (df_inc
        .groupBy("station_id","date_incident")
        .agg(F.count("*").alias("nb_incidents_jour"),
             F.sum("duree_min").alias("total_duree_perturbation"),
             F.max("severite").alias("severite_max"))
        .withColumnRenamed("date_incident","date_join"))

    df_joined = (df_val.alias("v")
        .join(df_inc_agg.alias("i"),
              (F.col("v.station_id") == F.col("i.station_id")) &
              (F.col("v.date")       == F.col("i.date_join")),
              how="left")
        .drop(F.col("i.station_id")).drop("date_join")
        .withColumn("nb_incidents_jour",         F.coalesce(F.col("nb_incidents_jour"),        F.lit(0)))
        .withColumn("total_duree_perturbation",  F.coalesce(F.col("total_duree_perturbation"), F.lit(0)))
        .withColumn("severite_max",              F.coalesce(F.col("severite_max"),             F.lit(0))))
    logger.info(f"[JOIN] {df_joined.count()} lignes après jointure")
    return df_joined


def compute_aggregations(df, logger):
    logger.info("[AGG] Agrégations par station/date/réseau")
    df_agg = (df
        .groupBy("station_id","nom_station","reseau","date","annee","mois",
                 "jour_semaine","is_weekend","nb_incidents_jour",
                 "severite_max","total_duree_perturbation")
        .agg(F.sum("nb_validations").alias("total_validations_jour"),
             F.avg("nb_validations").alias("moy_validations_par_heure"),
             F.max("nb_validations").alias("pic_validations"),
             F.count("heure").alias("nb_tranches_actives")))
    logger.info(f"[AGG] {df_agg.count()} lignes après agrégation")
    return df_agg


def apply_window_functions(df, logger):
    logger.info("[WINDOW] Application des window functions")

    w_rank  = Window.partitionBy("reseau","date").orderBy(F.col("total_validations_jour").desc())
    w_7days = Window.partitionBy("station_id").orderBy("date").rowsBetween(-6, 0)
    w_cumul = Window.partitionBy("reseau","annee","mois").orderBy("date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    w_total = Window.partitionBy("reseau","date")

    return (df
        .withColumn("rang_station_reseau",   F.rank().over(w_rank))
        .withColumn("moy_mobile_7j",         F.avg("total_validations_jour").over(w_7days))
        .withColumn("cumul_validations_mois", F.sum("total_validations_jour").over(w_cumul))
        .withColumn("pct_reseau_jour",
            F.round(F.col("total_validations_jour") /
                    F.sum("total_validations_jour").over(w_total) * 100, 2))
        .withColumn("ecart_moyenne_mobile",
            F.col("total_validations_jour") - F.col("moy_mobile_7j")))


def write_silver(spark, df, silver_path, hive_db, logger):
    logger.info(f"[SILVER] Écriture Parquet + Hive → {silver_path}")
    df_out = (df
        .withColumn("year",  F.year(F.col("date")))
        .withColumn("month", F.month(F.col("date")))
        .withColumn("day",   F.dayofmonth(F.col("date"))))

    df_out.write.mode("overwrite").partitionBy("year","month","day").parquet(
        f"{silver_path}/frequentation_enrichie")
    logger.info("[SILVER] Parquet écrit ✓")

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {hive_db}")
    df_out.write.mode("overwrite").saveAsTable(f"{hive_db}.frequentation_enrichie")
    logger.info(f"[HIVE] Table `{hive_db}.frequentation_enrichie` créée ✓")


def main():
    args   = parse_args()
    logger = setup_logger(args.log_file)
    logger.info("="*50)
    logger.info("PROCESSOR — Démarrage couche SILVER")
    logger.info(f"Date : {datetime.now().isoformat()}")

    warehouse = os.path.join(args.silver_path, "hive_warehouse")
    spark = create_spark(args.app_name, warehouse)
    spark.sparkContext.setLogLevel("WARN")

    try:
        df_val_raw = spark.read.parquet(f"{args.raw_path}/validations")
        df_inc_raw = spark.read.parquet(f"{args.raw_path}/incidents")

        df_val_clean = clean_validations(df_val_raw)
        df_inc_clean = clean_incidents(df_inc_raw)
        df_val_valid = apply_validation_rules(df_val_clean, logger)

        # CACHE — données validées réutilisées plusieurs fois (visible Spark UI)
        logger.info("[CACHE] Mise en cache des validations nettoyées")
        df_val_valid.cache()
        _ = df_val_valid.count()

        # PERSIST incidents
        logger.info("[PERSIST] Persist incidents MEMORY_AND_DISK")
        df_inc_clean.persist(StorageLevel.MEMORY_AND_DISK)
        _ = df_inc_clean.count()

        df_joined = join_datasets(df_val_valid, df_inc_clean, logger)
        df_agg    = compute_aggregations(df_joined, logger)
        df_silver = apply_window_functions(df_agg, logger)

        write_silver(spark, df_silver, args.silver_path, args.hive_db, logger)

        df_val_valid.unpersist()
        df_inc_clean.unpersist()
        logger.info("PROCESSOR — Succès ✓")

    except Exception as e:
        logger.error(f"PROCESSOR — Erreur : {e}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()