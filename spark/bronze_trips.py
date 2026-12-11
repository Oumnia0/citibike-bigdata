from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name

spark = SparkSession.builder.appName("bronze_trips").getOrCreate()
path = "/opt/project/lakehouse/bronze/trips"

df = (spark.read.option("header", True)
      .option("recursiveFileLookup", True)
      .option("pathGlobFilter", "*.csv")
      .csv("/opt/project/data/"))

(df.withColumn("ingestion_time", current_timestamp())
   .withColumn("source", input_file_name())
   .write.format("delta").mode("overwrite").save(path))

print("Lignes Bronze :", spark.read.format("delta").load(path).count())