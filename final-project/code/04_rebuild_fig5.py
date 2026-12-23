"""Rebuild the CV/scalability figure from the completed benchmark JSON."""
import json
from pathlib import Path
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
with open(OUT / "model_metrics.json", encoding="utf-8") as f:
    data = json.load(f)

grid = np.zeros((2, 2))
for rec in data["cv_grid"]:
    grid[[0.01, 0.1].index(rec["regParam"]), [0.0, 0.5].index(rec["elasticNetParam"])] = rec["cv_auc"]

fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=220)
im = axes[0].imshow(grid, cmap="YlGnBu", aspect="auto", vmin=grid.min(), vmax=grid.max())
axes[0].set_xticks([0, 1], ["0.0 Ridge", "0.5 Elastic"])
axes[0].set_yticks([0, 1], ["0.01", "0.1"])
axes[0].set_xlabel("elasticNetParam"); axes[0].set_ylabel("regParam (λ)")
axes[0].set_title("CV AUC — 2 folds / 4 configs", fontweight="bold")
for i in range(2):
    for j in range(2): axes[0].text(j, i, f"{grid[i,j]:.4f}", ha="center", va="center", fontweight="bold")
fig.colorbar(im, ax=axes[0], fraction=0.046, pad=0.04)

parts = data["partition_benchmark"]
axes[1].plot([r["partitions"] for r in parts], [r["elapsed_sec"] for r in parts], marker="o", label="Partition fit time")
vol = data["volume_benchmark"]
axes[1].plot([r["rows"] / 1000 for r in vol], [r["elapsed_sec"] for r in vol], marker="s", label="Volume fit time")
axes[1].set_xlabel("Partitions or rows (×1,000)"); axes[1].set_ylabel("Fit time (s)")
axes[1].set_title("Scalability benchmark", fontweight="bold"); axes[1].grid(alpha=.3); axes[1].legend(fontsize=8)
fig.suptitle("Cross-Validation & Scalability — Kaggle Women's E-Commerce Reviews", fontweight="bold")
fig.tight_layout()
fig.savefig(OUT / "fig5_cv_hyperparameter_and_scalability.png", bbox_inches="tight")
