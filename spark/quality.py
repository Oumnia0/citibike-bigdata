import json, sys
import great_expectations as gx
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("quality").getOrCreate()
df = (spark.read.format("delta").load("/opt/project/lakehouse/silver/trips")
      .select("ride_id", "member_casual", "duration_min", "start_lat", "start_lng"))

context = gx.get_context(mode="ephemeral")
asset = context.sources.add_spark("spark").add_dataframe_asset(name="trips")
context.add_or_update_expectation_suite("silver_trips")
v = context.get_validator(batch_request=asset.build_batch_request(dataframe=df),
                          expectation_suite_name="silver_trips")

v.expect_column_values_to_not_be_null("ride_id")
v.expect_column_values_to_be_unique("ride_id")
v.expect_column_values_to_be_in_set("member_casual", ["member", "casual"])
v.expect_column_values_to_be_between("duration_min", 1, 1440)
v.expect_column_values_to_be_between("start_lat", 40.4, 41.0)
v.expect_column_values_to_be_between("start_lng", -74.3, -73.6)

res = v.validate()
with open("/opt/project/docs/quality_report.json", "w") as f:
    json.dump(res.to_json_dict(), f, indent=2, default=str)
print("RESULTAT qualite reussie :", res.success)
if not res.success:
    sys.exit(1)
