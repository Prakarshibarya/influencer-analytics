import networkx as nx
import math
from pathlib import Path
import matplotlib.pyplot as plt

RETWEET_PATH  = Path("offline_bigdata/data/retweet_network.edgelist")
FOLLOWER_PATH = Path("offline_bigdata/data/follower_network.edgelist")

MAX_FOLLOWER_LINES = None  # set to an int (e.g., 2_000_000) if you want to cap reading

def read_rt_graph_two_cols(path: Path) -> nx.DiGraph:
    G = nx.DiGraph()
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 2:
                u, v = parts[0], parts[1]
                G.add_edge(u, v)
    return G

def follower_indegree_for_users(path: Path, target_users: set, max_lines=None) -> dict:
    indeg = {u: 0 for u in target_users}
    n = 0
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if max_lines is not None and n >= max_lines:
                break
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 2:
                dst = parts[1]
                if dst in indeg:
                    indeg[dst] += 1
            n += 1
    return indeg

G_rt = read_rt_graph_two_cols(RETWEET_PATH)
rt_users = set(G_rt.nodes())

pagerank = nx.pagerank(G_rt, alpha=0.85) if G_rt.number_of_nodes() else {}
retweeters_indeg = dict(G_rt.in_degree())
followers_count = follower_indegree_for_users(FOLLOWER_PATH, rt_users, MAX_FOLLOWER_LINES)

users = set(rt_users) | set(followers_count.keys())

def norm(d, universe):
    vals = [d.get(u, 0.0) for u in universe]
    if not vals:
        return {u: 0.0 for u in universe}
    mn, mx = min(vals), max(vals)
    if mx == mn:
        return {u: 0.0 for u in universe}
    return {u: (d.get(u, 0.0) - mn) / (mx - mn) for u in universe}

pr_raw = {u: pagerank.get(u, 0.0) for u in users}
fw_ln  = {u: math.log1p(followers_count.get(u, 0)) for u in users}
rt_raw = {u: retweeters_indeg.get(u, 0) for u in users}

pr_n = norm(pr_raw, users)
fw_n = norm(fw_ln,  users)
rt_n = norm(rt_raw, users)

influence = {u: 0.5*pr_n[u] + 0.3*fw_n[u] + 0.2*rt_n[u] for u in users}
top = sorted(influence.items(), key=lambda x: x[1], reverse=True)[:10]

print("Top Influencers")
print("------------------------------------")
for u, s in top:
    print(f"{u:>4}  score={s:.4f}  PR={pr_n.get(u,0):.3f}  followers={followers_count.get(u,0)}  retweeters={rt_raw.get(u,0)}")

top_nodes = {u for u,_ in top}
H_nodes = set(list(G_rt.nodes())[:150]) | top_nodes
H = G_rt.subgraph(H_nodes).copy()

if 0 < H.number_of_nodes() <= 200:
    pos = nx.spring_layout(H, k=0.3, seed=42)
    plt.figure(figsize=(10,7))
    nx.draw_networkx_nodes(H, pos, node_size=70)
    nx.draw_networkx_edges(H, pos, alpha=0.2, arrows=False)
    labels = {u: u for u in top_nodes if u in H}
    nx.draw_networkx_labels(H, pos, labels=labels, font_size=8)
    plt.title("Retweet Subgraph with Top Influencers")
    plt.tight_layout()
    plt.show()
else:
    print("\n(Skipping plot: subgraph empty or too large)")

def save_top20_bar(top_items, path: Path):
    import matplotlib.pyplot as plt
    users = [u for u, _ in top_items]
    scores = [s for _, s in top_items]
    plt.figure(figsize=(10, 5))
    plt.bar(range(len(users)), scores)
    plt.xticks(range(len(users)), users, rotation=45, ha="right", fontsize=8)
    plt.ylabel("Influence score")
    plt.title("Top-20 Influencers (offline demo)")
    plt.tight_layout()
    plt.savefig(path, dpi=200)
    plt.close()

# ensure images/ exists
img_dir = Path("images")
img_dir.mkdir(exist_ok=True)

# save network plot
if 0 < H.number_of_nodes() <= 200:
    pos = nx.spring_layout(H, k=0.3, seed=42)
    plt.figure(figsize=(10,7))
    nx.draw_networkx_nodes(H, pos, node_size=70)
    nx.draw_networkx_edges(H, pos, alpha=0.2, arrows=False)
    labels = {u: u for u in top_nodes if u in H}
    nx.draw_networkx_labels(H, pos, labels=labels, font_size=8)
    plt.title("Retweet Subgraph with Top Influencers")
    plt.tight_layout()
    plt.savefig(img_dir / "retweet_top.png", dpi=200)
    plt.show()
    plt.close()
else:
    print("\n(Skipping plot: subgraph empty or too large)")

# save Top-20 bar chart
save_top20_bar(sorted(influence.items(), key=lambda x: x[1], reverse=True)[:20],
               img_dir / "top20_bar.png")
print("Saved: images/retweet_top.png and images/top20_bar.png")