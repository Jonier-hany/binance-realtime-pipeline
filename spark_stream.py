from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, avg, sum as _sum
from pyspark.sql.types import StructType, StructField, StringType, LongType
from influxdb import InfluxDBClient

schema = StructType([
    StructField("stream", StringType()),
    StructField("data", StructType([
        StructField("s", StringType()),
        StructField("p", StringType()),
        StructField("q", StringType()),
        StructField("T", LongType()),
    ])),
])

spark = SparkSession.builder.appName("binance-streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "binance-trades")
       .option("startingOffsets", "latest")
       .load())

parsed = (raw
          .select(from_json(col("value").cast("string"), schema).alias("j"))
          .select(
              col("j.data.s").alias("symbol"),
              col("j.data.p").cast("double").alias("price"),
              col("j.data.q").cast("double").alias("qty"),
              (col("j.data.T") / 1000).cast("timestamp").alias("ts"),
          )
          .withWatermark("ts", "1 minute"))

agg = (parsed
       .groupBy(window(col("ts"), "10 seconds"), col("symbol"))
       .agg(count("*").alias("trades"),
            avg("price").alias("avg_price"),
            _sum("qty").alias("volume")))

def write_to_influx(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    client = InfluxDBClient(host="localhost", port=8086, database="binance")
    points = []
    for r in rows:
        start = r["window"]["start"]
        points.append({
            "measurement": "trades_10s",
            "tags": {"symbol": r["symbol"]},
            "time": int(start.timestamp()) * 1000000000,
            "fields": {
                "trades": int(r["trades"]),
                "avg_price": float(r["avg_price"]),
                "volume": float(r["volume"]),
            },
        })
    client.write_points(points, time_precision="n")
    client.close()
    print("batch", batch_id, "wrote", len(points), "points", flush=True)

query = (agg.writeStream
         .outputMode("update")
         .foreachBatch(write_to_influx)
         .trigger(processingTime="10 seconds")
         .option("checkpointLocation", "/tmp/binance_checkpoint")
         .start())

query.awaitTermination()




