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

#Renaming for trades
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

trade_parsed = df.select(
    explode(from_json(col("value").cast("string"), schema_trade)).alias("raw_trade_data")
)

raw_trade_data = trade_parsed.filter(col("raw_trade_data.T") == 't').select("raw_trade_data.*")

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

raw_trade_data = raw_trade_data.filter(
    (col("symbol") == "ANT")
    & (col("price") > 0)
    & (col("size") > 0)
    & col("timestamp").isNotNull()
)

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


schema_quote = ArrayType(StructType([
    StructField("T", StringType()),
    StructField("S", StringType()),
    StructField("bx", StringType()),
    StructField("bp", DoubleType()),
    StructField("bs", IntegerType()),
    StructField("ax", StringType()),
    StructField("ap", DoubleType()),
    StructField("as", IntegerType()),
    StructField("c", ArrayType(StringType())),
    StructField("z", StringType()),
    StructField("t", StringType()),
]))

quote_parsed = df.select(
    explode(from_json(col("value").cast("string"), schema_quote)).alias("raw_quote_data")
)

raw_quote_data = quote_parsed.filter(col("raw_quote_data.T") == 'q').select("raw_quote_data.*")

raw_quote_data = raw_quote_data.withColumnsRenamed({
    "S": "symbol",
    "ax": "ask_exchange",
    "ap": "ask_price",
    "as": "ask_size",
    "bx": "bid_exchange",
    "bp": "bid_price",
    "bs": "bid_size",
    "c": "conditions",
    "t": "timestamp",
    "z": "tape",
})

raw_quote_data = raw_quote_data.filter(
    (col("symbol") == "ANT")
    & (col("bid_price") > 0)
    & (col("ask_price") > 0)
    & (col("bid_price") <= col("ask_price"))
    & (col("bid_size") > 0)
    & (col("ask_size") > 0)
)

query = (
    raw_quote_data
    .select(to_json(struct("*")).alias("value"))
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-broker:29092")
    .option("topic", "raw_quotes")
    .option("checkpointLocation", "/opt/spark/checkpoints/raw_quotes")
    .start()
)


spark.streams.awaitAnyTermination()