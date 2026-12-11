from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

spark = SparkSession.builder.appName("bronze_status").getOrCreate()

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:19092")
      .option("subscribe", "station_status")
      .option("startingOffsets", "earliest").load())

(df.select(col("value").cast("string").alias("json"), "topic", "partition",
           "offset", col("timestamp").alias("kafka_time"),
           current_timestamp().alias("ingestion_time"))
   .writeStream.format("delta")
   .option("checkpointLocation", "/opt/project/checkpoints/bronze_status")
   .trigger(processingTime="1 minute")
   .start("/opt/project/lakehouse/bronze/station_status")
   .awaitTermination())