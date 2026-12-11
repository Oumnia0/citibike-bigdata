from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check").getOrCreate()
for name in ["silver/trips", "quarantine/trips", "silver/station_status"]:
    n = spark.read.format("delta").load(f"/opt/project/lakehouse/{name}").count()
    print("RESULTAT", name, ":", n)