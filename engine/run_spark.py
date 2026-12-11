"""Local PySpark runner. Uses Parquet tables; Databricks notebook uses Delta."""
import argparse, importlib.util
from pathlib import Path
from pyspark.sql import SparkSession
p=argparse.ArgumentParser();p.add_argument('csv');p.add_argument('--warehouse',default='./spark-warehouse');args=p.parse_args()
module_path=Path(__file__).resolve().parents[1]/'databricks/01_medallion.py'
spec=importlib.util.spec_from_file_location('medallion',module_path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
spark=SparkSession.builder.master('local[*]').appName('Avionyx AI').config('spark.sql.warehouse.dir',str(Path(args.warehouse).resolve())).config('spark.sql.shuffle.partitions','16').enableHiveSupport().getOrCreate()
try:
    print(m.build(spark,str(Path(args.csv).resolve()),'avionyx','parquet'))
    spark.table('avionyx.gold_carriers').show(truncate=False)
finally: spark.stop()
