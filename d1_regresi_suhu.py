from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

proyek = Path(__file__).resolve().parent
sumber = (
    proyek.parent / "praktik-sparksql-pertemuan11"
    / "data" / "sensor_tugas_parquet"
)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Greenhouse_D_Regresi_125103036")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

data = spark.read.parquet(sumber.as_uri())
urutan = Window.partitionBy("id_sensor").orderBy("waktu")

# Pasangkan dulu setiap baris dengan pembacaan berikutnya dari sensor yang sama.
pasangan = (
    data
    .withColumn("waktu_target", F.lead("waktu").over(urutan))
    .withColumn("suhu_target", F.lead("suhu").over(urutan))
    .filter(F.col("waktu_target").cast("long") - F.col("waktu").cast("long") == 30)
    .filter(F.col("suhu").isNotNull() & (F.col("suhu") != -999))
    .filter(F.col("suhu_target").isNotNull() & (F.col("suhu_target") != -999))
)

print("NIM 125103036 | Bagian D | Prediksi suhu 30 detik berikutnya")
print("Jumlah baris sumber:", data.count())
print("Jumlah pasangan valid:", pasangan.count())

pasangan.filter(F.col("id_sensor") == "S001").select(
    "id_sensor", "waktu", "suhu", "waktu_target", "suhu_target"
).orderBy("waktu").show(5, truncate=False)

batas = F.lit("2026-09-03 00:00:00").cast("timestamp")

latih = pasangan.filter(F.col("waktu_target") < batas)
uji = pasangan.filter(F.col("waktu") >= batas)
lintas_batas = pasangan.filter(
    (F.col("waktu") < batas) & (F.col("waktu_target") >= batas)
)

def ringkas_kelompok(df, nama):
    return df.agg(
        F.count("*").alias("jumlah_pasangan"),
        F.min("waktu").alias("awal_pengamatan"),
        F.max("waktu_target").alias("target_terakhir")
    ).select(
        F.lit(nama).alias("kelompok"),
        "jumlah_pasangan", "awal_pengamatan", "target_terakhir"
    )

print("\nNIM 125103036 | Bagian D | Pembagian data menurut waktu")
ringkasan = (
    ringkas_kelompok(latih, "Latih")
    .unionByName(ringkas_kelompok(lintas_batas, "Lintas batas"))
    .unionByName(ringkas_kelompok(uji, "Uji"))
)
ringkasan.show(truncate=False)

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

fitur = VectorAssembler(
    inputCols=["suhu", "kelembapan", "cahaya"],
    outputCol="features"
)

regresi = LinearRegression(
    featuresCol="features",
    labelCol="suhu_target",
    predictionCol="prediksi_model"
)

# Pelatihan hanya menggunakan pasangan dari 1–2 September.
model = regresi.fit(fitur.transform(latih))

# Kedua prediksi dinilai terhadap target yang sama pada 3 September.
prediksi = model.transform(fitur.transform(uji))
galat_model = F.col("prediksi_model") - F.col("suhu_target")
galat_pembanding = F.col("suhu") - F.col("suhu_target")

print("\nNIM 125103036 | Bagian D | Evaluasi prediksi suhu 30 detik")
prediksi.agg(
    F.count("*").alias("jumlah_uji"),
    F.round(F.sqrt(F.avg(galat_model * galat_model)), 4).alias("RMSE_model"),
    F.round(F.sqrt(F.avg(galat_pembanding * galat_pembanding)), 4).alias("RMSE_pembanding"),
    F.round(F.avg(F.abs(galat_model)), 4).alias("MAE_model"),
    F.round(F.avg(F.abs(galat_pembanding)), 4).alias("MAE_pembanding")
).show(truncate=False)

spark.stop()