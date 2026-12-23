#!/usr/bin/env python3
"""Backward-compatible entry point for the Kaggle live demo."""
from pathlib import Path
import runpy

runpy.run_path(str(Path(__file__).with_name("03_predict_live_demo_kaggle.py")), run_name="__main__")
