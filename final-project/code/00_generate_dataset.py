#!/usr/bin/env python3
"""
00_generate_dataset.py
Legacy optional fixture generator. The official project path uses
`00_prepare_kaggle_dataset.py` and the public Kaggle dataset; this script is
kept only for offline unit tests or classroom demonstrations.

Columns:
- review_id: Unique identifier (REV-00001 .. REV-25000)
- product_category: 6 e-commerce categories
- verified_purchase: Yes / No
- review_date: YYYY-MM-DD (2024-01-01 to 2025-12-31, Q4 seasonal peak)
- helpful_votes: Integer count of helpful votes
- rating: 1..5 stars (used in EDA/SQL; EXCLUDED from ML features to prevent target leakage)
- review_text: Multi-sentence realistic product review (clear, mixed/contrast, negation, sarcasm)
- sentiment_label: 1 (Positive) or 0 (Negative)
"""

import csv
import datetime
import os
import random
from pathlib import Path

SEED = 42
N_ROWS = 25000
OUTPUT_PATH = str(Path(__file__).resolve().parents[1] / "data" / "ecommerce_reviews_25k.csv")

CATEGORIES = [
    ("Electronics", 0.24, 0.54),
    ("Home & Kitchen", 0.20, 0.60),
    ("Fashion & Apparel", 0.18, 0.53),
    ("Books & Media", 0.14, 0.68),
    ("Sports & Outdoors", 0.12, 0.61),
    ("Beauty & Personal Care", 0.12, 0.56),
]

CATEGORY_ITEMS = {
    "Electronics": [
        "wireless earbuds", "bluetooth speaker", "USB-C hub", "mechanical keyboard",
        "portable power bank", "smartwatch", "noise-canceling headphones", "webcam",
        "gaming mouse", "LED desk lamp", "fast charger", "external SSD"
    ],
    "Home & Kitchen": [
        "coffee grinder", "stainless steel kettle", "air fryer", "non-stick skillet",
        "food storage set", "high-speed blender", "vacuum cleaner", "ceramic mug set",
        "chef knife", "electric toaster", "water filter pitcher", "bedsheet set"
    ],
    "Fashion & Apparel": [
        "running jacket", "cotton hoodie", "leather belt", "denim jeans",
        "canvas backpack", "wool sweater", "hiking boots", "polarized sunglasses",
        "linen shirt", "winter scarf", "crossbody bag", "athletic sneakers"
    ],
    "Books & Media": [
        "hardcover edition", "data science handbook", "mystery novel", "biography",
        "cooking guide", "business strategy book", "sci-fi trilogy", "audiobook set",
        "illustrated encyclopedia", "self-improvement book", "history volume", "programming guide"
    ],
    "Sports & Outdoors": [
        "yoga mat", "insulated water bottle", "camping lantern", "resistance bands",
        "trekking poles", "cycling gloves", "adjustable dumbbells", "waterproof dry bag",
        "jump rope", "running belt", "folding camp chair", "fitness tracker strap"
    ],
    "Beauty & Personal Care": [
        "hydrating serum", "vitamin C moisturizer", "gentle face cleanser", "sunscreen lotion",
        "hair dryer", "argan oil shampoo", "electric toothbrush", "lip balm pack",
        "exfoliating scrub", "night repair cream", "beard trimmer", "micellar water"
    ],
}

CATEGORY_ASPECTS = {
    "Electronics": ["battery life", "bluetooth pairing", "build quality", "charging speed", "sound clarity", "firmware stability"],
    "Home & Kitchen": ["heat distribution", "ease of cleaning", "lid seal", "motor noise", "material durability", "countertop footprint"],
    "Fashion & Apparel": ["stitching quality", "true-to-size fit", "fabric breathability", "zipper smoothness", "color accuracy", "all-day comfort"],
    "Books & Media": ["chapter pacing", "writing clarity", "print quality", "practical examples", "binding durability", "storytelling depth"],
    "Sports & Outdoors": ["grip texture", "weather resistance", "lightweight portability", "strap durability", "ergonomic support", "overall sturdiness"],
    "Beauty & Personal Care": ["skin absorption", "subtle fragrance", "gentle formula", "packaging pump", "long-lasting hydration", "texture smoothness"],
}

POS_OPENERS = [
    "I bought this {item} last month and it has been fantastic so far.",
    "Really impressed with this {item} right out of the box.",
    "This {item} exceeded my expectations in almost every way.",
    "Hands down one of the best {item} purchases I have made this year.",
    "Very happy with this {item}, especially considering the reasonable price.",
    "After using this {item} daily for three weeks, I can confidently recommend it.",
    "Solid value and dependable performance from this {item}.",
    "Honestly surprised by how well-made this {item} feels.",
    "Exactly what I needed — this {item} works seamlessly every single day.",
    "Great upgrade from my old {item}, noticeable improvement immediately.",
]

POS_MIDDLES = [
    "The {aspect} is outstanding and feels genuinely premium.",
    "I especially appreciate the {aspect}, which makes daily use effortless.",
    "Shipping was quick, packaging was neat, and the {aspect} is top-notch.",
    "Everything from {aspect} to overall finish shows real attention to detail.",
    "Friends noticed it right away and asked where I got it because the {aspect} is so good.",
    "Compared to pricier brands, the {aspect} here easily holds its own.",
    "Setup took less than two minutes and the {aspect} has been rock solid.",
    "Zero defects, super reliable, and the {aspect} delivers as advertised.",
]

POS_CLOSERS = [
    "Would definitely buy again and recommend to family.",
    "Five stars well earned!",
    "Totally worth every penny.",
    "Glad I chose this over the more expensive alternatives.",
    "Highly recommended if you want something reliable.",
    "Will be ordering a second one as a gift soon.",
    "No regrets at all with this purchase.",
    "Customer service was also prompt when I asked a quick question.",
]

NEG_OPENERS = [
    "Very disappointed with this {item}; it did not live up to the listing.",
    "I regret buying this {item} and ended up requesting a refund.",
    "This {item} felt cheap the moment I opened the package.",
    "Unfortunately, this {item} stopped working properly after just a few days.",
    "Save your money and look elsewhere for a better {item}.",
    "Terrible experience with this {item} from day one.",
    "Not sure how this {item} has good ratings because mine was awful.",
    "Expected much better quality for the price of this {item}.",
    "Complete letdown — this {item} failed way too quickly.",
    "Frustrating purchase; this {item} caused more hassle than it solved.",
]

NEG_MIDDLES = [
    "The {aspect} is noticeably poor and feels poorly engineered.",
    "Right away I had issues with the {aspect}, making it barely usable.",
    "It arrived late with flimsy packaging, and the {aspect} is a major flaw.",
    "After minimal use, the {aspect} degraded rapidly and became unreliable.",
    "The product photos are misleading; the actual {aspect} is nowhere near as good.",
    "I tried troubleshooting twice, yet the {aspect} remains broken and frustrating.",
    "Customer support took forever to reply about the defective {aspect}.",
    "Way below standard — the {aspect} feels like a knockoff.",
]

NEG_CLOSERS = [
    "Definitely returning this and will not buy from this seller again.",
    "Total waste of money.",
    "Cannot recommend this to anyone.",
    "Learned my lesson the hard way — avoid this item.",
    "Back in the box it goes for a refund.",
    "One star only because zero is not an option.",
    "Really frustrating experience overall.",
    "Look for a more reputable brand instead.",
]

# Contrast / mixed templates (challenging for bag-of-words!)
MIXED_POS_TEMPLATES = [
    "The delivery was delayed by two days and the outer box looked worn, but the {item} itself works wonderfully. The {aspect} is great and totally worth the wait.",
    "I was skeptical at first because setup felt slightly clunky, yet once configured this {item} runs smoothly. Overall the {aspect} makes it a solid buy.",
    "Not the cheapest {item} on the market and the instructions were brief, however the {aspect} is genuinely impressive. Happy I kept it!",
    "A minor scuff on the corner had me worried, though after two weeks of use this {item} performs reliably. Great {aspect} for everyday needs.",
    "I almost returned it on day one due to a small learning curve, but now I use this {item} constantly. Really pleased with the {aspect}.",
]

MIXED_NEG_TEMPLATES = [
    "I really liked the sleek look and fast shipping, however the {item} broke within a week. The {aspect} is completely unreliable.",
    "Great presentation and friendly packaging, yet the actual {item} performs poorly. Sadly the {aspect} ruins the whole experience.",
    "At first this {item} seemed promising and comfortable, but after three uses the {aspect} failed miserably. Ended up returning it.",
    "Love the concept and the price looked attractive, unfortunately the {item} feels flimsy in practice. Poor {aspect} makes it hard to use.",
    "The seller shipped quickly and it looks nice in photos, though the {item} simply does not work as promised. Very disappointed in the {aspect}.",
]

# Negation / understated templates
NEGATION_POS_TEMPLATES = [
    "Not bad at all! This {item} has no major flaws and the {aspect} hasn't let me down once.",
    "Nothing to complain about with this {item}. Doesn't feel cheap and the {aspect} works without a hitch.",
    "I couldn't be happier with this {item} — no issues, no regrets, and surprisingly good {aspect}.",
    "Never had a smoother experience with a {item}. Doesn't disappoint on {aspect}.",
]

NEGATION_NEG_TEMPLATES = [
    "Not worth the price at all. This {item} is not durable and I would not recommend it to anyone.",
    "Didn't work as advertised and not even close to the description. The {aspect} is simply not acceptable.",
    "No idea why people praise this {item}; it never lived up to expectations and the {aspect} isn't reliable.",
    "Cannot say anything positive about this {item} — not comfortable, not sturdy, and definitely not buying again.",
]

# Sarcasm / subtle / noisy templates (~5% of dataset)
SARCASM_NEG_TEMPLATES = [
    "Looks amazing sitting on my shelf because this {item} refuses to function properly. What a brilliant way to waste money.",
    "Arrived right on time to disappoint me! If you love dealing with returns and broken {aspect}, this {item} is a dream come true.",
    "Truly impressive how fast this {item} fell apart — must be a new record for terrible {aspect}.",
    "Fantastic choice if your goal is spending an afternoon arguing with support about a defective {item}.",
]

SUBTLE_POS_TEMPLATES = [
    "Surprisingly decent {item} for a budget pick. Don't expect luxury miracles, yet the {aspect} gets the job done well.",
    "Plain packaging and nothing flashy, still this {item} quietly outperforms pricier models on {aspect}.",
    "Took a gamble on this lesser-known {item} and it paid off. Solid {aspect} for daily routine.",
    "Simple, practical {item} that does exactly what it claims without fuss. Good enough {aspect} to earn four stars.",
]

NEUTRAL_FILLERS = [
    "Ordered during a weekend sale.",
    "Bought this as a replacement for my previous one.",
    "Used it mostly at home and occasionally while traveling.",
    "Shipping took about three business days.",
    "Purchased after reading several online reviews.",
    "",
    "",
]


def random_date(rng: random.Random) -> str:
    # 2024-01-01 to 2025-12-31 with Q4 holiday spike
    year = rng.choice([2024, 2025])
    month_weights = [7, 6, 7, 7, 8, 8, 8, 9, 8, 9, 13, 16]
    month = rng.choices(range(1, 13), weights=month_weights, k=1)[0]
    if month in (1, 3, 5, 7, 8, 10, 12):
        max_day = 31
    elif month in (4, 6, 9, 11):
        max_day = 30
    else:
        max_day = 29 if year == 2024 else 28
    day = rng.randint(1, max_day)
    return f"{year:04d}-{month:02d}-{day:02d}"


def generate_review(rng: random.Random, category: str, label: int) -> str:
    item = rng.choice(CATEGORY_ITEMS[category])
    aspect = rng.choice(CATEGORY_ASPECTS[category])
    filler = rng.choice(NEUTRAL_FILLERS)
    style_roll = rng.random()

    if label == 1:
        if style_roll < 0.66:
            text = " ".join([
                rng.choice(POS_OPENERS).format(item=item),
                rng.choice(POS_MIDDLES).format(aspect=aspect),
                rng.choice(POS_CLOSERS),
            ])
        elif style_roll < 0.84:
            text = rng.choice(MIXED_POS_TEMPLATES).format(item=item, aspect=aspect)
        elif style_roll < 0.94:
            text = rng.choice(NEGATION_POS_TEMPLATES).format(item=item, aspect=aspect)
        else:
            text = rng.choice(SUBTLE_POS_TEMPLATES).format(item=item, aspect=aspect)
    else:
        if style_roll < 0.66:
            text = " ".join([
                rng.choice(NEG_OPENERS).format(item=item),
                rng.choice(NEG_MIDDLES).format(aspect=aspect),
                rng.choice(NEG_CLOSERS),
            ])
        elif style_roll < 0.84:
            text = rng.choice(MIXED_NEG_TEMPLATES).format(item=item, aspect=aspect)
        elif style_roll < 0.93:
            text = rng.choice(NEGATION_NEG_TEMPLATES).format(item=item, aspect=aspect)
        else:
            text = rng.choice(SARCASM_NEG_TEMPLATES).format(item=item, aspect=aspect)

    if filler:
        text = f"{text} {filler}"
    return text


def main():
    rng = random.Random(SEED)
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)

    cat_names = [c[0] for c in CATEGORIES]
    cat_weights = [c[1] for c in CATEGORIES]
    cat_pos_rates = {c[0]: c[2] for c in CATEGORIES}

    pos_count = 0
    with open(OUTPUT_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "review_id",
            "product_category",
            "verified_purchase",
            "review_date",
            "helpful_votes",
            "rating",
            "review_text",
            "sentiment_label",
        ])

        for i in range(1, N_ROWS + 1):
            cat = rng.choices(cat_names, weights=cat_weights, k=1)[0]
            verified = "Yes" if rng.random() < 0.82 else "No"

            # Slightly adjust positive rate for verified vs unverified
            p_pos = cat_pos_rates[cat] + (0.02 if verified == "Yes" else -0.05)
            true_label = 1 if rng.random() < p_pos else 0

            # Generate text from true_label, then apply realistic ~4% real-world label noise
            # (e.g., user clicked wrong star rating or ambiguous borderline 3-star review)
            text_label = true_label
            if rng.random() < 0.04:
                text_label = 1 - true_label

            review_text = generate_review(rng, cat, text_label)

            if true_label == 1:
                rating = rng.choices([5, 4, 3], weights=[0.62, 0.30, 0.08], k=1)[0]
                pos_count += 1
            else:
                rating = rng.choices([1, 2, 3], weights=[0.56, 0.34, 0.10], k=1)[0]

            # Long-tail helpful votes
            r_help = rng.random()
            if r_help < 0.55:
                helpful = 0
            elif r_help < 0.85:
                helpful = rng.randint(1, 5)
            elif r_help < 0.96:
                helpful = rng.randint(6, 18)
            else:
                helpful = rng.randint(19, 60)
            if true_label == 0 and rng.random() < 0.25:
                helpful += rng.randint(1, 4)

            writer.writerow([
                f"REV-{i:05d}",
                cat,
                verified,
                random_date(rng),
                helpful,
                rating,
                review_text,
                true_label,
            ])

    size_mb = os.path.getsize(OUTPUT_PATH) / (1024 * 1024)
    print(f"Generated {N_ROWS:,} rows at {OUTPUT_PATH} ({size_mb:.2f} MB)")
    print(f"Positive: {pos_count:,} ({pos_count/N_ROWS*100:.2f}%), Negative: {N_ROWS-pos_count:,} ({(N_ROWS-pos_count)/N_ROWS*100:.2f}%)")


if __name__ == "__main__":
    main()
