"""
feeder.py — Couche Bronze / Raw
Ingestion CSV (validations) + JSON (incidents) vers HDFS en Parquet partitionné.

spark-submit feeder.py \
  --input-csv   data/sources/validations_idfm.csv \
  --input-json  data/sources/incidents_gtfs.json \
  --output-path hdfs://namenode:9000/lakehouse/raw \
  --log-file    logs/feeder.log
"""

import argparse, logging, sys, os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, year, month, dayofmonth


def setup_logger(log_file):
    os.makedirs(os.path.dirname(log_file) if os.path.dirname(log_file) else ".", exist_ok=True)
    logger = logging.getLogger("feeder")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    logger.addHandler(logging.FileHandler(log_file, encoding="utf-8"))
    logger.addHandler(logging.StreamHandler(sys.stdout))
    for h in logger.handlers: h.setFormatter(fmt)
    return logger


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--input-csv",   required=True)
    p.add_argument("--input-json",  required=True)
    p.add_argument("--output-path", required=True)
    p.add_argument("--log-file",    required=True)
    p.add_argument("--app-name",    default="IDF_Feeder")
    return p.parse_args()


def create_spark(app_name):
    return (SparkSession.builder
            .appName(app_name)
            .config("spark.sql.parquet.compression.codec", "snappy")
            .getOrCreate())


def ingest_validations(spark, input_path, output_path, logger):
    logger.info(f"[CSV] Ingestion depuis : {input_path}")
    df = (spark.read.option("header","true").option("inferSchema","true")
          .option("encoding","UTF-8").option("sep",";").csv(input_path))
    logger.info(f"[CSV] {df.count()} lignes chargées")
    df = (df.withColumn("ingestion_timestamp", current_timestamp())
            .withColumn("source_file", lit(os.path.basename(input_path)))
            .withColumn("year",  year(current_timestamp()))
            .withColumn("month", month(current_timestamp()))
            .withColumn("day",   dayofmonth(current_timestamp())))
    out = f"{output_path}/validations"
    df.write.mode("overwrite").partitionBy("year","month","day").parquet(out)
    logger.info(f"[CSV] Écrit → {out}")


def ingest_incidents(spark, input_path, output_path, logger):
    logger.info(f"[JSON] Ingestion depuis : {input_path}")
    df = spark.read.option("multiLine","true").json(input_path)
    logger.info(f"[JSON] {df.count()} enregistrements chargés")
    df = (df.withColumn("ingestion_timestamp", current_timestamp())
            .withColumn("source_file", lit(os.path.basename(input_path)))
            .withColumn("year",  year(current_timestamp()))
            .withColumn("month", month(current_timestamp()))
            .withColumn("day",   dayofmonth(current_timestamp())))
    out = f"{output_path}/incidents"
    df.write.mode("overwrite").partitionBy("year","month","day").parquet(out)
    logger.info(f"[JSON] Écrit → {out}")


def main():
    args   = parse_args()
    logger = setup_logger(args.log_file)
    logger.info("="*50)
    logger.info("FEEDER — Démarrage ingestion RAW")
    logger.info(f"Date : {datetime.now().isoformat()}")
    spark = create_spark(args.app_name)
    spark.sparkContext.setLogLevel("WARN")
    try:
        ingest_validations(spark, args.input_csv,  args.output_path, logger)
        ingest_incidents  (spark, args.input_json, args.output_path, logger)
        logger.info("FEEDER — Succès ✓")
    except Exception as e:
        logger.error(f"FEEDER — Erreur : {e}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()