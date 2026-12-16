
from pyspark.sql.functions import col
from pyspark.sql import SparkSession


def create_spark_session(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()

def read_kafka_stream(spark, bootstrap_server, topic, starting_offsets):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_server)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", 500)
        .load()
    )

def select_landing_columns(kafka_df):
    return kafka_df.select(
        col("value").cast("string").alias("raw_event"),
        col("key").cast("string").alias("kafka_key"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp")
    )


def write_parquet_stream(events_df, output_path, checkpoint_path):
    """Write the streaming DataFrame to Parquet with checkpointing."""
    return (
        events_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .start(output_path)
    )
    

def main():
    kafka_topic = "ride_events"
    bootstrap_servers = "broker:9092"
    starting_offsets = "earliest"

    output_path = "/opt/rideflow/data/landing/ride_events"
    checkpoint_path = "/opt/rideflow/checkpoints/bronze/ride_events"

    spark = create_spark_session("RideFlow Spark Smoke Test")
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = read_kafka_stream(spark, bootstrap_servers, kafka_topic, starting_offsets)

    landing_df = select_landing_columns(kafka_df)

    query = write_parquet_stream(
        landing_df,
        output_path,
        checkpoint_path
    )

    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()