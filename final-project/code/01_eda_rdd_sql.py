#!/usr/bin/env python3
"""Backward-compatible entry point for the Kaggle EDA."""
from pathlib import Path
import runpy

runpy.run_path(str(Path(__file__).with_name("01_eda_kaggle.py")), run_name="__main__")
