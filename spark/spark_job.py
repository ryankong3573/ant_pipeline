from pyspark.sql import SparkSession
import pyspark

spark = (
    SparkSession.builder
    .appName("ant_stream")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
    .getOrCreate()
)

df = (spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers" , "kafka-broker:29092")
      .option("subscribe", "raw_ant_data")
      .option("startingOffsets", "earliest")
      .load()
    )

query = (
    df.writeStream
    .format("console")
    .option("checkpointLocation", "/opt/spark/checkpoints/raw_ant_data")
    .start()
)

query.awaitTermination()