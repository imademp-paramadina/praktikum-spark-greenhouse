import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# Gunakan Python dari .venv juga untuk proses pekerja RDD di Windows.
os.environ["PYSPARK_PYTHON"] = sys.executable

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Greenhouse_E4_RDD_DataFrame_125103036")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

sumber = Path(__file__).resolve().parent / "data" / "sensor_tugas.csv"
skema = """
    waktu TIMESTAMP, id_sensor STRING, lokasi STRING, suhu DOUBLE,
    kelembapan DOUBLE, cahaya INT, kelembapan_tanah DOUBLE
"""
data = (
    spark.read.schema(skema)
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .csv(sumber.as_uri())
    .select("lokasi", "suhu")
)

try:
    # RDD: tiap pembacaan valid menyumbang 1 ke total lokasi.
    # Jika suhu > 32, pembacaan itu juga menyumbang 1 ke hitungan panas.
    hasil_rdd = dict(
        data.rdd
        .filter(lambda r: r.suhu is not None and r.suhu != -999)
        .map(lambda r: (r.lokasi, (1, int(r.suhu > 32))))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .collect()
    )

    # DataFrame: hitung dua besaran yang sama dengan agregasi per lokasi.
    baris_df = (
        data.filter(F.col("suhu").isNotNull() & (F.col("suhu") != -999))
        .groupBy("lokasi")
        .agg(
            F.count("*").alias("valid"),
            F.sum(F.when(F.col("suhu") > 32, 1).otherwise(0)).alias("panas")
        )
        .collect()
    )
    hasil_df = {r.lokasi: (r.valid, r.panas) for r in baris_df}

    print("\nNIM 125103036 | E4 | Uji ulang RDD dan DataFrame")
    print("Lokasi | RDD valid | DF valid | RDD >32 | DF >32")
    for lokasi in sorted(hasil_df):
        valid_rdd, panas_rdd = hasil_rdd[lokasi]
        valid_df, panas_df = hasil_df[lokasi]
        print(f"{lokasi:6} | {valid_rdd:9} | {valid_df:8} | "
              f"{panas_rdd:7} | {panas_df:6}")

    print("Hasil kedua metode sama:", hasil_rdd == hasil_df)
finally:
    spark.stop()