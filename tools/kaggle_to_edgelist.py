# FILE: tools/kaggle_to_edgelist.py
import os, json, pandas as pd

RAW = "offline_bigdata/raw/tweets.csv"  # change if needed
OUT_DIR = "offline_bigdata/data"
os.makedirs(OUT_DIR, exist_ok=True)

def col(df, names):
    for n in names:
        if n in df.columns:
            return n
    return None

def extract_retweet_edges(df):
    edges = []

    uid_col = col(df, ["user_id", "userid", "author_id", "user.id", "userId"])
    # Direct "retweeted_status_user_id" style
    rt_user_col = col(df, ["retweeted_status_user_id", "retweet_user_id", "retweeted_user_id"])

    if uid_col and rt_user_col:
        sub = df[[uid_col, rt_user_col]].dropna()
        for a, b in sub.itertuples(index=False):
            if str(a) != "" and str(b) != "":
                edges.append((str(a), str(b)))

    # Twitter v2 style: referenced_tweets JSON (list of dicts {type, id, ...})
    ref_col = col(df, ["referenced_tweets", "tweet.referenced_tweets"])
    if uid_col and ref_col:
        for _, row in df[[uid_col, ref_col]].dropna().iterrows():
            user = str(row[uid_col])
            try:
                val = row[ref_col]
                # if already list/dict, keep; else try json loads
                if isinstance(val, str):
                    obj = json.loads(val)
                else:
                    obj = val
                if isinstance(obj, list):
                    for r in obj:
                        if isinstance(r, dict) and r.get("type") == "retweeted":
                        
                            pass
            except Exception:
                pass


    return list(set(edges))

def extract_followers_count(df):
    uid_col = col(df, ["user_id", "userid", "author_id", "user.id", "userId"])
    fcol = col(df, ["followers_count", "user_followers_count", "public_metrics.followers_count", "followers"])
    if not (uid_col and fcol):
        return pd.DataFrame(columns=["user_id", "followers_count"])
    sub = df[[uid_col, fcol]].dropna().copy()
    sub.columns = ["user_id", "followers_count"]
    # coerce numeric, drop invalid
    sub["followers_count"] = pd.to_numeric(sub["followers_count"], errors="coerce").fillna(0).astype(int)
    # keep max per user (in case of duplicates)
    sub = sub.groupby("user_id", as_index=False)["followers_count"].max()
    return sub

def main():
    df = pd.read_csv(RAW, low_memory=False)
    rt_edges = extract_retweet_edges(df)
    print(f"[retweet edges] extracted: {len(rt_edges)}")

    # Write retweet edgelist
    rt_path = os.path.join(OUT_DIR, "retweet_network.edgelist")
    with open(rt_path, "w", encoding="utf-8") as f:
        for a, b in rt_edges:
            f.write(f"{a} {b}\n")
    print(f"wrote: {rt_path}")

    # Followers count table (used if follower graph isn't available)
    fw = extract_followers_count(df)
    fw_path = os.path.join(OUT_DIR, "followers_count.csv")
    fw.to_csv(fw_path, index=False)
    print(f"wrote: {fw_path} (rows={len(fw)})")

    print("Done.")

if __name__ == "__main__":
    main()
