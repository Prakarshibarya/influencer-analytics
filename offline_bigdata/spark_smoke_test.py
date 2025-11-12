from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("SparkSmoke")
         .master("local[2]")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.local.dir", r"C:\Users\praka\spark-temp")
         .getOrCreate())

df = spark.range(0, 100).withColumnRenamed("id", "n")
out = "offline_bigdata/output/smoke_csv"
df.coalesce(1).write.mode("overwrite").csv(out, header=True)
print(f"WROTE: {out}")
spark.stop()
