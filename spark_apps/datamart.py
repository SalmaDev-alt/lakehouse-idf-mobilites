"""
datamart.py — Couche Gold : 3 datamarts relationnels vers PostgreSQL

spark-submit datamart.py \
  --silver-path hdfs://namenode:9000/lakehouse/silver \
  --hive-db     silver_db \
  --jdbc-url    jdbc:postgresql://postgres:5432/datamarts \
  --db-user     admin \
  --db-password admin2024! \
  --log-file    logs/datamart.log
"""

import argparse, logging, sys, os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel


def setup_logger(log_file):
    os.makedirs(os.path.dirname(log_file) if os.path.dirname(log_file) else ".", exist_ok=True)
    logger = logging.getLogger("datamart")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    logger.addHandler(logging.FileHandler(log_file, encoding="utf-8"))
    logger.addHandler(logging.StreamHandler(sys.stdout))
    for h in logger.handlers: h.setFormatter(fmt)
    return logger


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--silver-path", required=True)
    p.add_argument("--hive-db",     required=True)
    p.add_argument("--jdbc-url",    required=True)
    p.add_argument("--db-user",     required=True)
    p.add_argument("--db-password", required=True)
    p.add_argument("--log-file",    required=True)
    p.add_argument("--app-name",    default="IDF_Datamart")
    return p.parse_args()


def create_spark(app_name, warehouse_dir):
    return (SparkSession.builder
            .appName(app_name)
            .config("spark.sql.warehouse.dir", warehouse_dir)
            .config("spark.sql.shuffle.partitions","20")
            .enableHiveSupport()
            .getOrCreate())


def write_to_db(df, table_name, jdbc_url, user, password, logger):
    logger.info(f"[DB] Écriture `{table_name}`...")
    props = {"user": user, "password": password, "driver": "org.postgresql.Driver"}
    df.write.mode("overwrite").jdbc(url=jdbc_url, table=table_name, properties=props)
    logger.info(f"[DB] ✓ `{table_name}` ({df.count()} lignes)")


def build_dm1(df, logger):
    logger.info("[DM1] dm_frequentation_station")
    from pyspark.sql.window import Window
    w = Window.partitionBy("station_id")
    dm = (df
        .groupBy("station_id","nom_station","reseau","annee","mois")
        .agg(F.sum("total_validations_jour").alias("total_validations_mois"),
             F.avg("total_validations_jour").alias("moy_validations_jour"),
             F.max("total_validations_jour").alias("pic_mensuel"),
             F.sum("nb_incidents_jour").alias("total_incidents_mois"),
             F.avg("pct_reseau_jour").alias("part_marche_moy_reseau"),
             F.count("*").alias("nb_jours_actifs"))
        .withColumn("tendance",
            F.when(F.col("moy_validations_jour") >
                   F.avg("moy_validations_jour").over(w), F.lit("HAUSSE"))
             .otherwise(F.lit("BAISSE")))
        .withColumn("score_fiabilite",
            F.round(100 - (F.col("total_incidents_mois") /
                           F.greatest(F.col("nb_jours_actifs"), F.lit(1)) * 10), 1))
        .withColumn("loaded_at", F.current_timestamp()))
    logger.info(f"[DM1] {dm.count()} lignes")
    return dm


def build_dm2(df, logger):
    logger.info("[DM2] dm_performance_reseau")
    df.createOrReplaceTempView("silver_enrichie")
    dm = df.sparkSession.sql("""
        SELECT reseau, annee, mois, is_weekend,
               COUNT(DISTINCT station_id)                       AS nb_stations_actives,
               SUM(total_validations_jour)                      AS total_validations,
               AVG(total_validations_jour)                      AS moy_validations_station_jour,
               SUM(nb_incidents_jour)                           AS total_incidents,
               AVG(severite_max)                                AS severite_moyenne,
               SUM(total_duree_perturbation)                    AS duree_totale_perturbations_min,
               ROUND(SUM(nb_incidents_jour) /
                     GREATEST(COUNT(DISTINCT station_id),1), 2) AS incidents_par_station,
               ROUND((1 - SUM(nb_incidents_jour) /
                     GREATEST(SUM(total_validations_jour)/1000,1)) * 100, 1) AS taux_regularite_pct,
               current_timestamp()                              AS loaded_at
        FROM silver_enrichie
        GROUP BY reseau, annee, mois, is_weekend
        ORDER BY annee DESC, mois DESC, reseau
    """)
    logger.info(f"[DM2] {dm.count()} lignes")
    return dm


def build_dm3(df, logger):
    logger.info("[DM3] dm_incidents_impact")
    df.createOrReplaceTempView("silver_enrichie")
    dm = df.sparkSession.sql("""
        WITH base AS (
            SELECT station_id, nom_station, reseau,
                   total_validations_jour, nb_incidents_jour,
                   total_duree_perturbation, severite_max,
                   moy_mobile_7j,
                   CASE WHEN nb_incidents_jour = 0 THEN 'SANS_INCIDENT'
                        WHEN severite_max <= 2     THEN 'INCIDENT_MINEUR'
                        WHEN severite_max <= 4     THEN 'INCIDENT_MODERE'
                        ELSE                            'INCIDENT_GRAVE' END AS categorie_incident,
                   ROUND((total_validations_jour - moy_mobile_7j) /
                         GREATEST(moy_mobile_7j,1) * 100, 2)                AS deviation_pct
            FROM silver_enrichie WHERE moy_mobile_7j IS NOT NULL
        )
        SELECT station_id, nom_station, reseau, categorie_incident,
               COUNT(*)                        AS nb_occurrences,
               AVG(total_validations_jour)     AS moy_validations_avec_categorie,
               AVG(deviation_pct)              AS deviation_moyenne_pct,
               AVG(total_duree_perturbation)   AS duree_moy_perturbation,
               MAX(severite_max)               AS severite_max_observee,
               current_timestamp()             AS loaded_at
        FROM base
        GROUP BY station_id, nom_station, reseau, categorie_incident
        HAVING COUNT(*) >= 3
        ORDER BY deviation_moyenne_pct ASC
    """)
    logger.info(f"[DM3] {dm.count()} lignes")
    return dm


def main():
    args   = parse_args()
    logger = setup_logger(args.log_file)
    logger.info("="*50)
    logger.info("DATAMART — Démarrage couche GOLD")
    logger.info(f"Date : {datetime.now().isoformat()}")

    warehouse = os.path.join(args.silver_path, "hive_warehouse")
    spark = create_spark(args.app_name, warehouse)
    spark.sparkContext.setLogLevel("WARN")

    try:
        try:
            df_silver = spark.table(f"{args.hive_db}.frequentation_enrichie")
        except Exception:
            logger.warning("[READ] Table Hive non trouvée, lecture Parquet direct")
            df_silver = spark.read.parquet(f"{args.silver_path}/frequentation_enrichie")

        logger.info("[PERSIST] Persist Silver MEMORY_AND_DISK")
        df_silver.persist(StorageLevel.MEMORY_AND_DISK)
        logger.info(f"[PERSIST] {df_silver.count()} lignes")

        dm1 = build_dm1(df_silver, logger)
        dm2 = build_dm2(df_silver, logger)
        dm3 = build_dm3(df_silver, logger)

        write_to_db(dm1, "dm_frequentation_station", args.jdbc_url, args.db_user, args.db_password, logger)
        write_to_db(dm2, "dm_performance_reseau",    args.jdbc_url, args.db_user, args.db_password, logger)
        write_to_db(dm3, "dm_incidents_impact",      args.jdbc_url, args.db_user, args.db_password, logger)

        df_silver.unpersist()
        logger.info("DATAMART — Succès ✓")

    except Exception as e:
        logger.error(f"DATAMART — Erreur : {e}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()