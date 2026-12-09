from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("check").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

trips = spark.read.parquet("data/raw/yellow")
zones = spark.read.option("header", True).csv("data/raw/taxi_zone_lookup.csv")

print("Trip rows:", trips.count())
print("Zone rows:", zones.count())
trips.printSchema()
trips.groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("month")).count().orderBy("month").show(20)
print("Zero or negative fares:", trips.where("fare_amount <= 0").count())
print("Zero distance:", trips.where("trip_distance <= 0").count())