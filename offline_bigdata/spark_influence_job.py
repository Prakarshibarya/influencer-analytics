import os
from pyspark.sql import SparkSession, functions as F

# --- Config (paths default to your offline_bigdata/data) ---
RETWEET_PATH  = os.getenv("RETWEET_PATH",  "offline_bigdata/data/retweet_network.edgelist")
FOLLOWER_PATH = os.getenv("FOLLOWER_PATH", "offline_bigdata/data/follower_network.edgelist")
TOPK          = int(os.getenv("TOPK", "20"))
OUTPUT_DIR    = os.getenv("OUTPUT_DIR", "offline_bigdata/output")
DAMPING       = float(os.getenv("DAMPING", "0.85"))
ITERATIONS    = int(os.getenv("ITERATIONS", "10"))

spark = (SparkSession.builder
         .appName("TwitterInfluence-HIGGS-or-SMALL")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())

def read_edges(path):
    return (spark.read.text(path)
            .select(F.split(F.col("text"), r"\s+").alias("p"))
            .filter(F.size("p") >= 2)
            .select(F.col("p")[0].alias("src"), F.col("p")[1].alias("dst")))

# u -> v means u retweeted v (retweet graph) / u follows v (follower graph)
retweets  = read_edges(RETWEET_PATH).cache()
followers = read_edges(FOLLOWER_PATH).cache()

# Vertices
vertices = (retweets.select(F.col("src").alias("id"))
            .union(retweets.select(F.col("dst").alias("id")))
            .distinct()
            .cache())

N = vertices.count()
if N == 0:
    print("No vertices. Check your input files.")
    spark.stop()
    raise SystemExit

# Outdegree for PR
outdeg = retweets.groupBy("src").agg(F.count("*").alias("out_w")).cache()

# Init PR
pr = vertices.withColumn("rank", F.lit(1.0 / N)).cache()
d = DAMPING

# Power iteration PageRank with dangling correction
for _ in range(ITERATIONS):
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

# Followers & retweeters
follower_indeg  = followers.groupBy("dst").agg(F.count("*").alias("followers_count")).withColumnRenamed("dst", "id")
retweeter_indeg = retweets.groupBy("dst").agg(F.countDistinct("src").alias("retweeters")).withColumnRenamed("dst", "id")

combined = (pr
            .join(follower_indeg, "id", "left")
            .join(retweeter_indeg, "id", "left")
            .fillna({"followers_count": 0, "retweeters": 0}))

# Normalize features (0–1) with log1p on followers
fw_ln = combined.withColumn("fw_ln", F.log1p("followers_count"))
stats = (fw_ln
         .agg(F.min("rank").alias("pr_min"), F.max("rank").alias("pr_max"),
              F.min("fw_ln").alias("fw_min"), F.max("fw_ln").alias("fw_max"),
              F.min("retweeters").alias("rt_min"), F.max("retweeters").alias("rt_max"))
         .collect()[0])

def norm_expr(col, vmin, vmax):
    return (F.col(col) - F.lit(vmin)) / F.when(F.lit(vmax - vmin) != 0, F.lit(vmax - vmin)).otherwise(F.lit(1.0))

scored = (fw_ln
          .withColumn("pr_n", norm_expr("rank",        float(stats['pr_min']), float(stats['pr_max'])))
          .withColumn("fw_n", norm_expr("fw_ln",       float(stats['fw_min']), float(stats['fw_max'])))
          .withColumn("rt_n", norm_expr("retweeters",  float(stats['rt_min']), float(stats['rt_max'])))
          .withColumn("influence", 0.5*F.col("pr_n") + 0.3*F.col("fw_n") + 0.2*F.col("rt_n"))
          .orderBy(F.col("influence").desc())
          .select("id","influence","rank","followers_count","retweeters"))

topk = scored.limit(TOPK)
topk.show(TOPK, truncate=False)
topk.coalesce(1).write.mode("overwrite").csv(OUTPUT_DIR + "/top_influencers_csv", header=True)

spark.stop()
print(f"\nSaved top {TOPK} to {OUTPUT_DIR}/top_influencers_csv/")
