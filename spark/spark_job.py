import json

import redis
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    coalesce,
    col,
    explode,
    from_json,
    lit,
    max_by,
    min_by,
    regexp_replace,
    struct,
    to_json,
    window,
)
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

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

is_valid = coalesce(
    (col("symbol") == "ANT")
    & (col("price") > 0)
    & (col("size") > 0)
    & col("timestamp").isNotNull(),
    lit(False)
)

raw_rejected_trades  = raw_trade_data.filter(~is_valid)
raw_trade_data = raw_trade_data.filter(is_valid)


query = (
    raw_trade_data
    .select(to_json(struct("*")).alias("value"))
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-broker:29092")
    .option("topic", "trade")
    .option("checkpointLocation", "/opt/spark/checkpoints/trade_v1")
    .start()
)

query = (
    raw_rejected_trades
    .select(to_json(struct("*")).alias("value"))
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka-broker:29092")
    .option("topic", "trade_rejected")
    .option("checkpointLocation", "/opt/spark/checkpoints/rejected_trade_v1")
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
    .option("topic", "quote")
    .option("checkpointLocation", "/opt/spark/checkpoints/quote_v1")
    .start()
)


candle_input = raw_trade_data.withColumn(
    "event_time",
    regexp_replace(col('timestamp'), r"(\.\d{6})\d+", "$1").cast("timestamp")
)

live_candles = (
    candle_input
    .withWatermark("event_time","10 seconds")
    .groupBy(window("event_time", "1 minute"), "symbol")
    .agg(
        min_by("price","event_time").alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        max_by("price","event_time").alias("close"),
        F.sum("size").alias("volume"),
        F.sum(col("price")*col("volume")).alias("pv")
    )
    .select("symbol", F.col("window.start").alias("minute"),
            "open", "high", "low", "close", "volume","pv")
)

def write_to_redis(batch_df, batch_id):
    r = redis.Redis(host="redis", port=6379)
    for row in batch_df.collect():
        key = f"candles:{row["symbol"]}"
        field = row["minute"].isoformat()
        value = json.dumps({
            "minute":field,
            "open":row["open"],
            "close":row["close"],
            "high":row["high"],
            "low":row["low"],
            "volume":row["volume"],
            "pv":row["pv"]
        })
        r.hset(key, field, value)


query = (
    live_candles.writeStream 
    .outputMode("update") 
    .foreachBatch(write_to_redis)
    .option("checkpointLocation", "/opt/spark/checkpoints/live_candles_redis")
    .start()
)


spark.streams.awaitAnyTermination()