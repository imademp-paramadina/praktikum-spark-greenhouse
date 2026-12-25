import sys
from pathlib import Path
from pyspark.sql import SparkSession

format_data = sys.argv[1].lower()
folder = Path(__file__).resolve().parent / "data"

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName(f"B_A2.2_{format_data.upper()}_NIM_125103036")
    .getOrCreate()
)

skema = """
    waktu TIMESTAMP, id_sensor STRING, lokasi STRING, suhu DOUBLE,
    kelembapan DOUBLE, cahaya INT, kelembapan_tanah DOUBLE
"""

if format_data == "csv":
    data = (
        spark.read.schema(skema)
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv((folder / "sensor_tugas.csv").as_uri())
    )
elif format_data == "parquet":
    data = spark.read.schema(skema).parquet(
        (folder / "sensor_tugas_parquet").as_uri()
    )
else:
    raise ValueError("Pilih csv atau parquet")

data.createOrReplaceTempView("sensor")
hasil = spark.sql("""
    SELECT lokasi,
           COUNT(*) AS jumlah_valid,
           SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END) AS jumlah_di_atas_32,
           100 * SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END)
               / COUNT(*) AS persen_di_atas_32
    FROM sensor
    WHERE suhu IS NOT NULL AND suhu <> -999
    GROUP BY lokasi
    ORDER BY persen_di_atas_32 DESC, lokasi
""")

for baris in hasil.collect():
    print(baris)

print("Buka Spark UI:", spark.sparkContext.uiWebUrl)
input("Tekan Enter setelah pemeriksaan Spark UI selesai...")
spark.stop()