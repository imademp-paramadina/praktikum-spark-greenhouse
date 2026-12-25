-- NIM 125103036 | Bagian E4 | Apache Hive 4.0.0
-- Prasyarat: sensor_tugas.csv tersedia di dalam container pada
-- /tmp/greenhouse_e4_125103036/sensor_tugas.csv

CREATE EXTERNAL TABLE IF NOT EXISTS greenhouse_e4_125103036 (
    waktu STRING,
    id_sensor STRING,
    lokasi STRING,
    suhu DOUBLE,
    kelembapan DOUBLE,
    cahaya INT,
    kelembapan_tanah DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'file:///tmp/greenhouse_e4_125103036'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Pemeriksaan jumlah pembacaan setelah header dilewati.
SELECT COUNT(*) AS jumlah_pembacaan
FROM greenhouse_e4_125103036;

-- Hitungan per lokasi untuk dibandingkan dengan MapReduce, RDD, dan DataFrame.
SELECT
    '125103036' AS nim,
    lokasi,
    COUNT(*) AS jumlah_valid,
    SUM(CASE WHEN suhu > 32 THEN 1 ELSE 0 END) AS jumlah_di_atas_32
FROM greenhouse_e4_125103036
WHERE suhu IS NOT NULL AND suhu <> -999
GROUP BY lokasi
ORDER BY lokasi;
