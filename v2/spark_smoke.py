
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def create_spark_session(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()

def read_kafka_stream(spark, bootstrap_servers, topic, starting_offsets):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 5000)
        .load()
    )

def report_microbatch(batch_df, batch_id):
    count = batch_df.count()
    print(f"\nBatch {batch_id}: {count} records")
    if count:
        batch_df.select(
            "key", "value", "topic", "partition", "offset", "timestamp"
        ).limit(3).show(truncate=False)

def main():
    kafka_topic = "ride_events"
    bootstrap_servers = "broker:9092"
    starting_offsets = "earliest"

    spark = create_spark_session("RideFlow Spark Smoke Test")
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = read_kafka_stream(
        spark, bootstrap_servers, kafka_topic, starting_offsets
    )

    readable_df = kafka_df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
        "topic", "partition", "offset", "timestamp"
    )

    query = (
        readable_df.writeStream
        .foreachBatch(report_microbatch)
        .option("checkpointLocation", "/tmp/rideflow-smoke-checkpoint")
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()
    spark.stop()

if __name__ == "__main__":
    main()
