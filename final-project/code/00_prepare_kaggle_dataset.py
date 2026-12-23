#!/usr/bin/env python3
"""Download and normalize the Kaggle Women's E-Commerce Clothing Reviews dataset."""
from pathlib import Path
import io
import zipfile
import urllib.request

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
RAW_URL = "https://www.kaggle.com/api/v1/datasets/download/nicapotato/womens-ecommerce-clothing-reviews"
RAW_ZIP = DATA_DIR / "kaggle_womens_clothing_reviews.zip"
OUT = DATA_DIR / "womens_clothing_reviews.csv"


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not RAW_ZIP.exists():
        print("Downloading Kaggle dataset...")
        urllib.request.urlretrieve(RAW_URL, RAW_ZIP)

    with zipfile.ZipFile(RAW_ZIP) as zf:
        csv_name = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
        with zf.open(csv_name) as fh:
            raw = pd.read_csv(fh)

    text = raw["Title"].fillna("").str.strip() + " " + raw["Review Text"].fillna("").str.strip()
    text = text.str.replace(r"\s+", " ", regex=True).str.strip()
    keep = text.ne("")
    raw = raw.loc[keep].copy()
    text = text.loc[keep]

    out = pd.DataFrame({
        "review_id": [f"WCR-{i:05d}" for i in range(1, len(raw) + 1)],
        "clothing_id": raw["Clothing ID"].astype(int),
        "age": raw["Age"].astype(int),
        "title": raw["Title"].fillna(""),
        "review_text": text,
        "rating": raw["Rating"].astype(int),
        "recommended_ind": raw["Recommended IND"].astype(int),
        "helpful_votes": raw["Positive Feedback Count"].astype(int),
        "division_name": raw["Division Name"].fillna("Unknown"),
        "product_category": raw["Department Name"].fillna("Unknown"),
        "class_name": raw["Class Name"].fillna("Unknown"),
    })
    # Exclude neutral 3-star reviews from binary training, but retain them for EDA.
    out["sentiment_label"] = out["rating"].map(lambda x: 1 if x >= 4 else (0 if x <= 2 else -1))
    out.to_csv(OUT, index=False)
    print(f"Saved {len(out):,} normalized reviews to {OUT}")
    print(out["sentiment_label"].value_counts().sort_index().to_string())


if __name__ == "__main__":
    main()
