from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, IntegerType, TimestampType, LongType, DoubleType
from pyspark.sql.functions import from_json, col, explode
from pyspark.sql.functions import to_json, struct

spark = (
    SparkSession.builder
    .appName("ant_stream")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
    .config("spark.sql.caseSensitive", "true")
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

schema_trade = ArrayType(
    StructType([
        StructField("T",StringType()),
        StructField("S",StringType()),
        StructField("i",LongType()),
        StructField("x",StringType()),
        StructField("p",DoubleType()),
        StructField("s",IntegerType()),
        StructField("c",ArrayType(StringType())),
        StructField("z",StringType()),
        StructField("t",StringType())
    ])
)

parsed = df.select(
    explode(from_json(col("value").cast("string"), schema_trade)).alias("trade_data")
)

raw_trade_data = parsed.filter(col("trade_data.T") == 't').select("trade_data.*")

raw_trade_data = raw_trade_data.withColumnsRenamed({
    "S": "symbol",
    "i": "trade_id",
    "x": "exchange",
    "p": "price",
    "s": "size",
    "c": "conditions",
    "z": "tape",
    "t": "timestamp",
})

query = (
    raw_trade_data
    .select(to_json(struct("*")).alias("value"))
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-broker:29092")
    .option("topic", "raw_trades")
    .option("checkpointLocation", "/opt/spark/checkpoints/raw_trades")
    .start()
)

query.awaitTermination()