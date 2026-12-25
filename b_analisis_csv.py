from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Greenhouse_A2_125103036")
    .getOrCreate()
)

lokasi_parquet = Path(__file__).resolve().parent / "data" / "sensor_tugas_parquet"
skema_sensor = spark.read.parquet(lokasi_parquet.as_uri()).schema
lokasi_csv = lokasi_parquet.parent / "sensor_tugas.csv"

data = (
    spark.read
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .schema(skema_sensor)
    .csv(lokasi_csv.as_uri())
)

# Pada dataset ini, -999 adalah penanda kesalahan sensor.
suhu_valid = data.filter(F.col("suhu").isNotNull() & (F.col("suhu") != -999))

per_jam = (
    suhu_valid
    .groupBy("lokasi", F.window("waktu", "1 hour").alias("periode"))
    .agg(
        F.avg("suhu").alias("rata_suhu"),
        F.count("*").alias("jumlah_valid")
    )
    .orderBy(F.desc("rata_suhu"), "lokasi", "periode")
)

print("NIM 125103036 | A2.1 | 10 rata-rata suhu per lokasi dan jam tertinggi")
per_jam.select(
    "lokasi",
    F.col("periode.start").alias("awal_jam"),
    F.round("rata_suhu", 2).alias("rata_suhu"),
    "jumlah_valid"
).show(10, truncate=False)

ringkasan_panas = (
    suhu_valid.groupBy("lokasi")
    .agg(
        F.count("*").alias("jumlah_valid"),
        F.sum(
            F.when(F.col("suhu") > 32, 1).otherwise(0)
        ).alias("jumlah_di_atas_32")
    )
    .withColumn(
        "persen_di_atas_32",
        100 * F.col("jumlah_di_atas_32") / F.col("jumlah_valid")
    )
    .orderBy(F.desc("persen_di_atas_32"), "lokasi")
)

print("NIM 125103036 | A2.2 | Persentase suhu di atas 32 C per lokasi")
ringkasan_panas.select(
    "lokasi",
    "jumlah_valid",
    "jumlah_di_atas_32",
    F.round("persen_di_atas_32", 2).alias("persen_di_atas_32")
).show(truncate=False)

panas_per_jam = (
    suhu_valid.filter(F.col("lokasi") == "GH-E")
    .groupBy(F.hour("waktu").alias("jam"))
    .agg(
        F.count("*").alias("jumlah_valid"),
        F.sum(
            F.when(F.col("suhu") > 32, 1).otherwise(0)
        ).alias("jumlah_di_atas_32")
    )
    .withColumn(
        "persen_di_atas_32",
        100 * F.col("jumlah_di_atas_32") / F.col("jumlah_valid")
    )
    .orderBy(F.desc("persen_di_atas_32"), "jam")
)

print("NIM 125103036 | A2.3 | Lima jam dengan persentase tertinggi di GH-E")
panas_per_jam.select(
    "jam",
    "jumlah_valid",
    "jumlah_di_atas_32",
    F.round("persen_di_atas_32", 2).alias("persen_di_atas_32")
).show(5, truncate=False)

# Jadikan data sensor tersedia sebagai tabel sementara untuk SQL.
data.createOrReplaceTempView("sensor")

hasil_sql = spark.sql("""
    SELECT
        lokasi,
        COUNT(*) AS jumlah_valid,
        SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END) AS jumlah_di_atas_32,
        100 * SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END)
            / COUNT(*) AS persen_di_atas_32
    FROM sensor
    WHERE suhu IS NOT NULL AND suhu <> -999
    GROUP BY lokasi
""")

print("NIM 125103036 | A2.2 | Hasil Spark SQL")
hasil_sql.orderBy(F.desc("persen_di_atas_32"), "lokasi").select(
    "lokasi",
    "jumlah_valid",
    "jumlah_di_atas_32",
    F.round("persen_di_atas_32", 2).alias("persen_di_atas_32")
).show(truncate=False)

# Bandingkan keempat kolom sebelum persentasenya dibulatkan.
baris_dataframe = ringkasan_panas.orderBy("lokasi").collect()
baris_sql = hasil_sql.orderBy("lokasi").collect()
print("Hasil DataFrame dan SQL sama:", baris_dataframe == baris_sql)

print("NIM 125103036 | Bagian B | Rencana eksekusi A2.2 pada CSV")
ringkasan_panas.explain(True)

spark.stop()