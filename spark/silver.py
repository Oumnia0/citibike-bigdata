import json, urllib.request
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("silver").getOrCreate()
base = "/opt/project/lakehouse"

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(f"{base}/{name}")
    print(name, ":", spark.read.format("delta").load(f"{base}/{name}").count())

# 1. Trajets
trips = (spark.read.format("delta").load(f"{base}/bronze/trips")
    .withColumn("started_at", F.to_timestamp("started_at"))
    .withColumn("ended_at", F.to_timestamp("ended_at"))
    .withColumn("start_lat", F.col("start_lat").cast("double"))
    .withColumn("start_lng", F.col("start_lng").cast("double"))
    .withColumn("duration_min",
        (F.col("ended_at").cast("long") - F.col("started_at").cast("long")) / 60)
    .dropDuplicates(["ride_id"]))

valid = F.coalesce(
    F.col("ride_id").isNotNull()
    & F.col("start_station_id").isNotNull()
    & F.col("duration_min").between(1, 1440)
    & F.col("member_casual").isin("member", "casual")
    & F.col("start_lat").between(40.4, 41.0)
    & F.col("start_lng").between(-74.3, -73.6),
    F.lit(False))

save(trips.filter(valid), "silver/trips")
save(trips.filter(~valid), "quarantine/trips")

# 2. Stations
url = "https://gbfs.citibikenyc.com/gbfs/en/station_information.json"
data = json.load(urllib.request.urlopen(url, timeout=30))["data"]["stations"]
info = spark.createDataFrame(
    [(s["station_id"], s.get("short_name"), s.get("name"), int(s.get("capacity", 0))) for s in data],
    "station_id string, short_name string, station_name string, capacity int")

schema = ("station_id string, num_bikes_available int, num_docks_available int, "
          "is_renting int, last_reported long")
status = (spark.read.format("delta").load(f"{base}/bronze/station_status")
    .select(F.from_json("json", schema).alias("s"), "ingestion_time")
    .select("s.*", "ingestion_time")
    .filter("station_id is not null and num_bikes_available >= 0 and num_docks_available >= 0")
    .dropDuplicates(["station_id", "last_reported"])
    .withColumn("reported_at", F.to_timestamp(F.from_unixtime("last_reported")))
    .join(info, "station_id", "left"))

save(status, "silver/station_status")