# Influencer Analytics (Retweets + Followers)

Compute an influence score for Twitter/X users by combining:
- PageRank on the **retweet** graph
- **Followers** (log-scaled)
- **Distinct retweeters**

## Quick Start
```bash
# create & activate venv (Windows PowerShell)
python -m venv .venv
.\.venv\Scripts\activate
# install deps
pip install -r requirements.txt

#Run (Local Demo: NetworkX)
python offline_bigdata/quick_demo.py
Run (Spark, Windows)

Prereqs (one-time):

Install JDK 17 → set JAVA_HOME

Put winutils.exe in C:\hadoop\bin → set HADOOP_HOME=C:\hadoop

Optional: SPARK_LOCAL_DIRS=C:\Users\<you>\spark-temp

Then:

python offline_bigdata/spark_influence_job.py


Output: offline_bigdata/output/top_influencers_csv/part-*.csv

Repo Layout
offline_bigdata/
  data/
    follower_network.edgelist
    retweet_network.edgelist
  quick_demo.py
  spark_influence_job.py
  plot_top_influencers.py
requirements.txt

Ignore (recommended)
__pycache__/
*.pyc
.venv/
offline_bigdata/output/

::contentReference[oaicite:0]{index=0}
