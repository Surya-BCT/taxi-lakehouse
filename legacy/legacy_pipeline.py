import time
from pyspark.sql import SparkSession


start = time.perf_counter()
spark = (SparkSession.builder.appName("legacy_taxi")
         .enableHiveSupport().getOrCreate())
spark.sql("CREATE DATABASE IF NOT EXISTS legacy")

trips = spark.read.parquet("data/raw/yellow")
trips.createOrReplaceTempView("trips_raw")

zone_lookup_raw = spark.read.option("header", True).csv("data/raw/taxi_zone_lookup.csv")
zone_lookup_raw.createOrReplaceTempView("zone_lookup")

report = spark.sql("""
    SELECT
        to_date(t.tpep_pickup_datetime) AS pickup_date,
        hour(t.tpep_pickup_datetime)    AS pickup_hour,
        z.Borough                       AS borough,
        z.Zone                          AS zone,
        count(*)                        AS trip_count,
        sum(t.total_amount)             AS total_revenue,
        avg(t.fare_amount)              AS avg_fare
    FROM trips_raw t
    LEFT JOIN zone_lookup z
        ON t.PULocationID = z.LocationID
    GROUP BY to_date(t.tpep_pickup_datetime), hour(t.tpep_pickup_datetime),
             z.Borough, z.Zone
""")


# Point 1: write the legacy way
(report.repartition(200)
    .write.mode("overwrite")
    .format("csv")
    .option("header", True)
    .saveAsTable("legacy.revenue_by_zone_hour"))

elapsed = time.perf_counter() - start
rows = spark.table("legacy.revenue_by_zone_hour").count()
print(f"Runtime: {elapsed:.1f} s | rows written: {rows}")
spark.stop()