from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType
)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Greenhouse_A1_125103036")
    .getOrCreate()
)

skema = StructType([
    StructField("waktu", TimestampType(), True),
    StructField("id_sensor", StringType(), True),
    StructField("lokasi", StringType(), True),
    StructField("suhu", DoubleType(), True),
    StructField("kelembapan", DoubleType(), True),
    StructField("cahaya", IntegerType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])

lokasi_csv = Path(__file__).resolve().parent / "data" / "sensor_tugas.csv"

data = (
    spark.read
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .schema(skema)
    .csv(lokasi_csv.as_uri())
)

print("NIM 125103036 | Bagian A1 — Data Sensor Greenhouse")
data.printSchema()
data.show(5, truncate=False)
print("Jumlah baris:", data.count())

from pyspark.sql import functions as F

print("NIM 125103036 | Jumlah nilai null per kolom")
jumlah_null = data.select([
    F.sum(F.col(kolom).isNull().cast("int")).alias(kolom)
    for kolom in data.columns
])
jumlah_null.show(truncate=False)

lokasi_parquet = lokasi_csv.parent / "sensor_tugas_parquet"

data.write.mode("overwrite").parquet(lokasi_parquet.as_uri())

ukuran_csv = lokasi_csv.stat().st_size
ukuran_parquet = sum(
    berkas.stat().st_size
    for berkas in lokasi_parquet.glob("*.parquet")
)

print("NIM 125103036 | Perbandingan ukuran penyimpanan")
print(f"Ukuran CSV     : {ukuran_csv:,} byte")
print(f"Ukuran Parquet : {ukuran_parquet:,} byte")
print(f"Penghematan    : {(1 - ukuran_parquet / ukuran_csv) * 100:.2f}%")

spark.stop()