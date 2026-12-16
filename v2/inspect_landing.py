from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Inspect RideFlow Landing")
    .getOrCreate()
)

df = spark.read.parquet(
    "/opt/rideflow/data/landing/ride_events"
)

df.printSchema()
df.show(10, truncate=False)

print("Total records:", df.count())

spark.stop()