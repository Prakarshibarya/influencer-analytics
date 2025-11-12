import os
from pyspark.sql import SparkSession, functions as F

RETWEET_PATH  = os.getenv("RETWEET_PATH",  "offline_bigdata/data/retweet_network.edgelist")
FOLLOWER_PATH = os.getenv("FOLLOWER_PATH", "offline_bigdata/data/follower_network.edgelist")
OUTPUT_DIR    = os.getenv("OUTPUT_DIR",   "offline_bigdata/output")
TOPK          = int(os.getenv("TOPK", "20"))
DAMPING       = float(os.getenv("DAMPING", "0.85"))
ITERATIONS    = int(os.getenv("ITERATIONS", "5"))

spark = (SparkSession.builder
         .appName("TwitterInfluence-Debug")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.local.dir", r"C:\spark-temp")
         .getOrCreate())

def read_edges(path):
    return (spark.read.text(path)
            .select(F.split(F.col("text"), r"\s+").alias("p"))
            .filter(F.size("p") >= 2)
            .select(F.col("p")[0].alias("src"), F.col("p")[1].alias("dst")))

retweets  = read_edges(RETWEET_PATH).cache()
followers = read_edges(FOLLOWER_PATH).cache()

print("=== DEBUG: sample rows ===")
retweets.show(5, truncate=False)
followers.show(5, truncate=False)

rt_cnt = retweets.count()
fw_cnt = followers.count()
print(f"=== DEBUG: counts: retweets={rt_cnt}, followers={fw_cnt}")

# vertices from retweets graph
vertices = (retweets.select(F.col("src").alias("id"))
            .union(retweets.select(F.col("dst").alias("id")))
            .distinct()
            .cache())
N = vertices.count()
print(f"=== DEBUG: vertices N={N}")
if N == 0:
    print("No vertices found. Check input files.")
    spark.stop()
    raise SystemExit

outdeg = retweets.groupBy("src").agg(F.count("*").alias("out_w")).cache()
pr = vertices.withColumn("rank", F.lit(1.0 / N)).cache()
d = DAMPING

for i in range(ITERATIONS):
    pr_out = pr.join(outdeg, pr.id == outdeg.src, "left")
    dangling = pr_out.filter(F.col("out_w").isNull()).agg(F.sum("rank").alias("dang")).collect()[0]["dang"] or 0.0

    contribs = (retweets
                .join(pr.select(F.col("id").alias("src_id"), "rank"), retweets.src == F.col("src_id"))
                .join(outdeg, "src", "left")
                .withColumn("out_w", F.coalesce(F.col("out_w"), F.lit(0)))
                .withColumn("contrib", F.when(F.col("out_w") > 0, F.col("rank") / F.col("out_w")).otherwise(F.lit(0.0)))
                .groupBy("dst").agg(F.sum("contrib").alias("sum_contrib")))

    teleport = (1.0 - d) / N
    dang_share = d * (dangling / N)

    pr = (vertices.join(contribs, vertices.id == contribs.dst, "left")
          .select(vertices.id.alias("id"),
                  (F.lit(teleport + dang_share) + d * F.coalesce(F.col("sum_contrib"), F.lit(0.0))).alias("rank"))
          .cache())

follower_indeg  = followers.groupBy("dst").agg(F.count("*").alias("followers_count")).withColumnRenamed("dst","id")
retweeter_indeg = retweets.groupBy("dst").agg(F.countDistinct("src").alias("retweeters")).withColumnRenamed("dst","id")

combined = (pr
            .join(follower_indeg, "id", "left")
            .join(retweeter_indeg, "id", "left")
            .fillna({"followers_count": 0, "retweeters": 0}))

# normalize safely
def norm_expr(col, mn, mx):
    return (F.col(col) - F.lit(mn)) / F.when(F.lit(mx - mn) != 0, F.lit(mx - mn)).otherwise(F.lit(1.0))

fw_ln = combined.withColumn("fw_ln", F.log1p("followers_count"))
s = (fw_ln
     .agg(F.min("rank").alias("pr_min"), F.max("rank").alias("pr_max"),
          F.min("fw_ln").alias("fw_min"), F.max("fw_ln").alias("fw_max"),
          F.min("retweeters").alias("rt_min"), F.max("retweeters").alias("rt_max"))
     .collect()[0])

scored = (fw_ln
          .withColumn("pr_n", norm_expr("rank", float(s['pr_min']), float(s['pr_max'])))
          .withColumn("fw_n", norm_expr("fw_ln", float(s['fw_min']), float(s['fw_max'])))
          .withColumn("rt_n", norm_expr("retweeters", float(s['rt_min']), float(s['rt_max'])))
          .withColumn("influence", 0.5*F.col("pr_n") + 0.3*F.col("fw_n") + 0.2*F.col("rt_n"))
          .orderBy(F.col("influence").desc())
          .select("id","influence","rank","followers_count","retweeters"))

print("=== DEBUG: topK preview ===")
scored.show(20, truncate=False)

outdir = os.path.join(OUTPUT_DIR, "top_influencers_csv")
scored.limit(TOPK).coalesce(1).write.mode("overwrite").csv(outdir, header=True)
print(f"Saved CSV to {outdir}")

spark.stop()
