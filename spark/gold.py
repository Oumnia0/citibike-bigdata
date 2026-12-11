from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("gold").getOrCreate()
base = "/opt/project/lakehouse"

def save(df, name):
    path = f"{base}/gold/{name}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(path)
    print("RESULTAT", name, ":", spark.read.format("delta").load(path).count())

trips = (spark.read.format("delta").load(f"{base}/silver/trips")
         .withColumn("hour", F.hour("started_at"))
         .withColumn("day_of_week", F.dayofweek("started_at")))

save(trips.groupBy("start_station_id", F.date_trunc("hour", "started_at").alias("date_hour"))
          .agg(F.count("*").alias("departures")), "demand_hourly")

save(trips.cube("start_station_id", "hour", "day_of_week", "member_casual")
          .agg(F.count("*").alias("trips"), F.avg("duration_min").alias("avg_duration"),
               F.grouping_id().alias("level")), "cube_trips")

# Reconciliation Lambda : historique (batch) + dernier etat (temps reel)
days = trips.select(F.to_date("started_at")).distinct().count()
history = (trips.groupBy("start_station_id", "hour")
           .agg((F.count("*") / days).alias("avg_departures")))

w = Window.partitionBy("short_name").orderBy(F.col("last_reported").desc())
latest = (spark.read.format("delta").load(f"{base}/silver/station_status")
          .filter("short_name is not null")
          .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
          .withColumn("hour", F.hour(F.from_utc_timestamp("reported_at", "America/New_York"))))

risk = (latest.join(history, (latest.short_name == history.start_station_id)
                    & (latest.hour == history.hour), "left")
        .select("short_name", "station_name", latest.hour, "num_bikes_available",
                "num_docks_available", "capacity", "avg_departures", "reported_at")
        .withColumn("risk", F.when(F.col("num_bikes_available") == 0, "vide")
                    .when(F.col("num_bikes_available") < F.col("avg_departures"), "risque_penurie")
                    .when(F.col("num_docks_available") == 0, "pleine")
                    .otherwise("normal")))
save(risk, "station_risk")
