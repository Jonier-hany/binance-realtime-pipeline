from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, avg, min, max, sum, round
from pyspark.sql.types import StructType, StructField, StringType, LongType

schema = StructType([
    StructField("stream", StringType()),
    StructField("data", StructType([
        StructField("s", StringType()),
        StructField("p", StringType()),
        StructField("q", StringType()),
        StructField("T", LongType()),
    ])),
])

spark = SparkSession.builder.appName("binance-batch-report").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# كل ملفات الـ batch، من غير الملفات اللي لسه .tmp
src = "hdfs://localhost:9000/user/bigdata/binance_trades/trades.[0-9]*[0-9]"
raw = spark.read.text(src)

parsed = (raw
          .select(from_json(col("value"), schema).alias("j"))
          .select(
              col("j.data.s").alias("symbol"),
              col("j.data.p").cast("double").alias("price"),
              col("j.data.q").cast("double").alias("qty"),
              (col("j.data.T") / 1000).cast("timestamp").alias("ts"),
          )
          .filter(col("symbol").isNotNull()))

report = (parsed.groupBy("symbol")
          .agg(count("*").alias("trades"),
               round(avg("price"), 2).alias("avg_price"),
               round(min("price"), 2).alias("min_price"),
               round(max("price"), 2).alias("max_price"),
               round(sum("qty"), 4).alias("total_qty"),
               min("ts").alias("first_trade"),
               max("ts").alias("last_trade")))

report.show(truncate=False)

report.coalesce(1).write.mode("overwrite").option("header", True) \
    .csv("hdfs://localhost:9000/user/bigdata/batch_report")

print("batch report written", flush=True)
spark.stop()

