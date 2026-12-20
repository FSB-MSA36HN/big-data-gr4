"""
ACR Engine — Automatic Clean Repository for Big Data (Proof-of-Concept)
=======================================================================
Implements the architecture proposed in:
  S. M. Snineh, M. Youssfi, O. Bouattane, A. Daaif, and O. E. K. Abra,
  "Real-time management model for frequent Big Data errors:
   Automatic Clean Repository For Big Data (ACR),"
  2018 6th International Conference on Multimedia Computing and Systems (ICMCS),
  IEEE, May 2018, pp. 1-6. DOI: 10.1109/icmcs.2018.8525920

Core components mapped 1-to-1 from the paper:
  1. Four Repository Tables (Tables I, II, III, IV) backed by SQLite
  2. Strategy Design Pattern (Fig. 8 & Fig. 9): CleaningStrategy + CleaningContext
  3. Concrete Cleaning & Anomaly Detection Strategies (Sec. III.B, III.C, III.E)
  4. Two-Step Processing: Real-Time Stream Interception + Batch DW Cleaning (Fig. 4)
  5. Two-Stage Workflow: Stage 1 Advisor-Supervised -> Stage 2 Autonomous Learning
"""

from __future__ import annotations

import math
import re
import sqlite3
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd


# =============================================================================
# 1. REPOSITORY STORAGE (Tables I, II, III, IV from Snineh et al., 2018)
# =============================================================================

class ACRRepository:
    """
    Stores the 4 core tables of the Automatic Clean Repository (ACR):
      - Table I:   types_of_data          (Metadata & business-specific data types)
      - Table II:  flow_errors            (Detected errors, frequencies & scope)
      - Table III: decision_impact_errors (Taxonomy linking errors to decisions)
      - Table IV:  execution_history      (Algorithm execution log & Impact_Algo +/-)
    """

    def __init__(self, db_path: str = ":memory:", freq_threshold: float = 0.05):
        self.db_path = db_path
        self.freq_threshold = freq_threshold  # Advisor-defined frequent error threshold
        self.conn = sqlite3.connect(db_path)
        self._init_schema()

    def _init_schema(self) -> None:
        cur = self.conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS types_of_data (
                Id_type_data     TEXT PRIMARY KEY,
                Name_Type        TEXT NOT NULL,
                Size             TEXT NOT NULL,
                Data_Target_Type TEXT NOT NULL CHECK (Data_Target_Type IN ('Structured', 'Semi-Structured', 'Unstructured'))
            );

            CREATE TABLE IF NOT EXISTS flow_errors (
                Id_Error      TEXT PRIMARY KEY,
                Name_Error    TEXT NOT NULL,
                Err_Frequency REAL NOT NULL,
                Id_Type_Data  TEXT NOT NULL,
                Scope_Error   TEXT NOT NULL CHECK (Scope_Error IN ('Real-Time', 'Batch')),
                Is_Frequent   INTEGER NOT NULL,
                FOREIGN KEY (Id_Type_Data) REFERENCES types_of_data(Id_type_data)
            );

            CREATE TABLE IF NOT EXISTS decision_impact_errors (
                Id_Error         TEXT NOT NULL,
                Data_Target_Type TEXT NOT NULL CHECK (Data_Target_Type IN ('S', 'SS', 'US')),
                Id_type_data     TEXT NOT NULL,
                Impact_Error     TEXT NOT NULL CHECK (Impact_Error IN ('+', '-')),
                PRIMARY KEY (Id_Error, Id_type_data)
            );

            CREATE TABLE IF NOT EXISTS execution_history (
                Run_Id       INTEGER PRIMARY KEY AUTOINCREMENT,
                Id_Algo      TEXT NOT NULL,
                Name_Algo    TEXT NOT NULL,
                Impact_Algo  TEXT NOT NULL CHECK (Impact_Algo IN ('+', '-')),
                Id_Error     TEXT NOT NULL,
                Date_Exe     TEXT NOT NULL,
                Quality_Score REAL NOT NULL,
                Latency_Ms   REAL NOT NULL,
                Stage        TEXT NOT NULL CHECK (Stage IN ('Advisor', 'Autonomous'))
            );
            """
        )
        self.conn.commit()

    # -- Table I operations --
    def register_data_type(self, id_type: str, name: str, size: str, target_type: str) -> None:
        self.conn.execute(
            """
            INSERT OR REPLACE INTO types_of_data (Id_type_data, Name_Type, Size, Data_Target_Type)
            VALUES (?, ?, ?, ?)
            """,
            (id_type, name, size, target_type),
        )
        self.conn.commit()

    # -- Table II operations --
    def record_error_profile(
        self, id_error: str, name: str, frequency: float, id_type_data: str, scope: str
    ) -> bool:
        is_freq = 1 if frequency >= self.freq_threshold else 0
        self.conn.execute(
            """
            INSERT OR REPLACE INTO flow_errors
                (Id_Error, Name_Error, Err_Frequency, Id_Type_Data, Scope_Error, Is_Frequent)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (id_error, name, round(frequency, 4), id_type_data, scope, is_freq),
        )
        self.conn.commit()
        return bool(is_freq)

    # -- Table III operations --
    def record_decision_impact(
        self, id_error: str, target_code: str, id_type_data: str, impact: str
    ) -> None:
        self.conn.execute(
            """
            INSERT OR REPLACE INTO decision_impact_errors
                (Id_Error, Data_Target_Type, Id_type_data, Impact_Error)
            VALUES (?, ?, ?, ?)
            """,
            (id_error, target_code, id_type_data, impact),
        )
        self.conn.commit()

    # -- Table IV operations --
    def log_execution(
        self,
        id_algo: str,
        name_algo: str,
        impact_algo: str,
        id_error: str,
        quality_score: float,
        latency_ms: float,
        stage: str,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO execution_history
                (Id_Algo, Name_Algo, Impact_Algo, Id_Error, Date_Exe, Quality_Score, Latency_Ms, Stage)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                id_algo,
                name_algo,
                impact_algo,
                id_error,
                datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                round(quality_score, 4),
                round(latency_ms, 3),
                stage,
            ),
        )
        self.conn.commit()

    # -- Autonomous Learning Module query (Stage 2) --
    def recommend_best_algorithm(self, id_error: str) -> Optional[str]:
        """
        Queries Table IV (execution_history) to autonomously choose the best
        strategy for a given Id_Error based on positive Impact_Algo ('+') rate
        and average quality score.
        """
        cur = self.conn.cursor()
        cur.execute(
            """
            SELECT
                Id_Algo,
                AVG(CASE WHEN Impact_Algo = '+' THEN 1.0 ELSE 0.0 END) AS pos_rate,
                AVG(Quality_Score) AS avg_score,
                COUNT(*) AS n_runs
            FROM execution_history
            WHERE Id_Error = ?
            GROUP BY Id_Algo
            ORDER BY pos_rate DESC, avg_score DESC
            LIMIT 1
            """,
            (id_error,),
        )
        row = cur.fetchone()
        return row[0] if row else None

    def get_table_df(self, table_name: str) -> pd.DataFrame:
        return pd.read_sql_query(f"SELECT * FROM {table_name}", self.conn)


# =============================================================================
# 2. STRATEGY DESIGN PATTERN (Fig. 8 & Fig. 9 of Snineh et al., 2018)
# =============================================================================

@dataclass
class CleaningResult:
    cleaned_df: pd.DataFrame
    affected_count: int
    detected_mask: Optional[np.ndarray] = None
    latency_ms: float = 0.0
    notes: str = ""


class CleaningStrategy(ABC):
    """Strategy interface (encapsulates interchangeable cleaning algorithms)."""

    id_algo: str
    name_algo: str
    target_error: str

    @abstractmethod
    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        """Execute cleaning/detection algorithm on a DataFrame slice."""
        raise NotImplementedError


class CleaningContext:
    """
    Context class (Fig. 8 & Fig. 9) — loosely coupled to CleaningStrategy.
    Allows switching cleaning strategies dynamically at runtime without
    modifying client or pipeline code.
    """

    def __init__(self, strategy: Optional[CleaningStrategy] = None):
        self._strategy = strategy

    @property
    def strategy(self) -> Optional[CleaningStrategy]:
        return self._strategy

    def set_strategy(self, strategy: CleaningStrategy) -> None:
        self._strategy = strategy

    def execute(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        if self._strategy is None:
            raise ValueError("No CleaningStrategy set on CleaningContext.")
        t0 = time.perf_counter()
        result = self._strategy.apply(df.copy(), column, **kwargs)
        result.latency_ms = (time.perf_counter() - t0) * 1000.0
        return result


# =============================================================================
# 3. CONCRETE STRATEGIES FOR MISSING VALUES (ID-ER1, Real-Time)
# =============================================================================

class RandomRangeImputationStrategy(CleaningStrategy):
    """
    Direct implementation of Section III.E pseudo-code (Snineh et al., 2018;
    citing Somasundaram & Nedunchezhian [18]):
      For column c: find Min(c), Max(c)
      If D(r, c) is missing -> substitute uniform random value in [Min(c), Max(c)].
    """

    id_algo = "Id-Alg-MV1"
    name_algo = "RandomRangeImputation (Sec III.E)"
    target_error = "ID-ER1"

    def __init__(self, seed: int = 42):
        self.rng = np.random.default_rng(seed)

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        missing_mask = df[column].isna().to_numpy()
        valid = df[column].dropna()
        if len(valid) > 0 and missing_mask.any():
            col_min, col_max = float(valid.min()), float(valid.max())
            fill_vals = self.rng.uniform(col_min, col_max, size=int(missing_mask.sum()))
            df.loc[missing_mask, column] = fill_vals
        return CleaningResult(
            cleaned_df=df,
            affected_count=int(missing_mask.sum()),
            detected_mask=missing_mask,
            notes="Substituted random value in [Min(c), Max(c)]",
        )


class MeanImputationStrategy(CleaningStrategy):
    """Replaces missing numeric values with the column mean Am."""

    id_algo = "Id-Alg-MV2"
    name_algo = "MeanImputation"
    target_error = "ID-ER1"

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        missing_mask = df[column].isna().to_numpy()
        if missing_mask.any():
            mean_val = float(df[column].mean())
            df.loc[missing_mask, column] = mean_val
        return CleaningResult(
            cleaned_df=df,
            affected_count=int(missing_mask.sum()),
            detected_mask=missing_mask,
            notes="Substituted column mean",
        )


class RollingMedianImputationStrategy(CleaningStrategy):
    """Replaces missing values with local rolling median (preserves stream trend)."""

    id_algo = "Id-Alg-MV3"
    name_algo = "RollingMedianImputation"
    target_error = "ID-ER1"

    def __init__(self, window: int = 9):
        self.window = window

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        missing_mask = df[column].isna().to_numpy()
        if missing_mask.any():
            rolling_med = (
                df[column]
                .rolling(window=self.window, min_periods=1, center=True)
                .median()
                .bfill()
                .ffill()
            )
            fallback = float(df[column].median())
            df.loc[missing_mask, column] = rolling_med.loc[missing_mask].fillna(fallback)
        return CleaningResult(
            cleaned_df=df,
            affected_count=int(missing_mask.sum()),
            detected_mask=missing_mask,
            notes=f"Substituted rolling median (window={self.window})",
        )


# =============================================================================
# 4. CONCRETE STRATEGIES FOR NOISE / ANOMALY SUPPRESSION (ID-ER3, Real-Time)
#    Algorithms referenced in Section III.B & Table IV (Ref [16] Hasani, 2017)
# =============================================================================

def _replace_anomalies_with_local_median(series: pd.Series, anomaly_mask: np.ndarray) -> pd.Series:
    cleaned = series.copy()
    cleaned.loc[anomaly_mask] = np.nan
    local_med = cleaned.rolling(window=9, min_periods=1, center=True).median().bfill().ffill()
    cleaned.loc[anomaly_mask] = local_med.loc[anomaly_mask].fillna(float(cleaned.median()))
    return cleaned


class MADAnomalyStrategy(CleaningStrategy):
    """Median Absolute Deviation (MAD) — Table IV Id-Alg1."""

    id_algo = "Id-Alg1"
    name_algo = "MAD"
    target_error = "ID-ER3"

    def __init__(self, threshold: float = 3.5):
        self.threshold = threshold

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        s = df[column].astype(float)
        med = float(np.nanmedian(s))
        mad = float(np.nanmedian(np.abs(s - med)))
        mad = mad if mad > 1e-9 else 1e-9
        modified_z = 0.6745 * np.abs(s - med) / mad
        mask = (modified_z > self.threshold).fillna(False).to_numpy()
        df[column] = _replace_anomalies_with_local_median(s, mask)
        return CleaningResult(cleaned_df=df, affected_count=int(mask.sum()), detected_mask=mask)


class RunMADAnomalyStrategy(CleaningStrategy):
    """Running / Windowed MAD (RunMAD) — Table IV Id-Alg2."""

    id_algo = "Id-Alg2"
    name_algo = "RunMAD"
    target_error = "ID-ER3"

    def __init__(self, window: int = 31, threshold: float = 3.5):
        self.window = window
        self.threshold = threshold

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        s = df[column].astype(float)
        roll_med = s.rolling(self.window, min_periods=5, center=True).median().bfill().ffill()
        abs_dev = (s - roll_med).abs()
        roll_mad = abs_dev.rolling(self.window, min_periods=5, center=True).median().bfill().ffill()
        roll_mad = roll_mad.replace(0, 1e-9)
        mod_z = 0.6745 * abs_dev / roll_mad
        mask = (mod_z > self.threshold).fillna(False).to_numpy()
        df[column] = _replace_anomalies_with_local_median(s, mask)
        return CleaningResult(cleaned_df=df, affected_count=int(mask.sum()), detected_mask=mask)


class BoxplotIQRStrategy(CleaningStrategy):
    """Boxplot / Interquartile Range (IQR) — Section III.B."""

    id_algo = "Id-Alg3"
    name_algo = "Boxplot_IQR"
    target_error = "ID-ER3"

    def __init__(self, factor: float = 1.5):
        self.factor = factor

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        s = df[column].astype(float)
        q1, q3 = float(np.nanpercentile(s, 25)), float(np.nanpercentile(s, 75))
        iqr = q3 - q1
        lower, upper = q1 - self.factor * iqr, q3 + self.factor * iqr
        mask = ((s < lower) | (s > upper)).fillna(False).to_numpy()
        df[column] = _replace_anomalies_with_local_median(s, mask)
        return CleaningResult(cleaned_df=df, affected_count=int(mask.sum()), detected_mask=mask)


class MovingAverageAnomalyStrategy(CleaningStrategy):
    """Moving Average ± k*std — Section III.B."""

    id_algo = "Id-Alg4"
    name_algo = "MovingAverage"
    target_error = "ID-ER3"

    def __init__(self, window: int = 25, k: float = 3.0):
        self.window = window
        self.k = k

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        s = df[column].astype(float)
        roll_mean = s.rolling(self.window, min_periods=5, center=True).mean().bfill().ffill()
        roll_std = s.rolling(self.window, min_periods=5, center=True).std().bfill().ffill().replace(0, 1e-9)
        mask = ((s - roll_mean).abs() > self.k * roll_std).fillna(False).to_numpy()
        df[column] = _replace_anomalies_with_local_median(s, mask)
        return CleaningResult(cleaned_df=df, affected_count=int(mask.sum()), detected_mask=mask)


# =============================================================================
# 5. CONCRETE STRATEGIES FOR UNKNOWN DATE FORMAT (ID-ER2, Fig. 9 example)
# =============================================================================

class StrictISODateStrategy(CleaningStrategy):
    """Strict ISO parser only — fails on non-ISO date formats (demonstrates '-' impact)."""

    id_algo = "Id-Alg-DT1"
    name_algo = "StrictISOParser"
    target_error = "ID-ER2"

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        parsed = pd.to_datetime(df[column], format="%Y-%m-%d %H:%M:%S", errors="coerce")
        fixed_mask = (df[column].notna() & parsed.isna()).to_numpy()
        df[column] = parsed.dt.strftime("%Y-%m-%d %H:%M:%S")
        return CleaningResult(cleaned_df=df, affected_count=int(fixed_mask.sum()), detected_mask=fixed_mask)


class MultiFormatDateStrategy(CleaningStrategy):
    """Normalizes heterogeneous date strings into canonical ISO-8601 (Fig. 9 Date strategy)."""

    id_algo = "Id-Alg-DT2"
    name_algo = "MultiFormatDateNormalizer"
    target_error = "ID-ER2"

    FORMATS = (
        "%Y-%m-%d %H:%M:%S",
        "%d/%m/%Y %H:%M:%S",
        "%Y.%m.%d %H:%M",
        "%b-%d-%Y %H:%M:%S",
    )

    def _parse_one(self, val: Any) -> Optional[str]:
        if pd.isna(val):
            return None
        s = str(val).strip()
        for fmt in self.FORMATS:
            try:
                return datetime.strptime(s, fmt).strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
        return None

    def apply(self, df: pd.DataFrame, column: str, **kwargs: Any) -> CleaningResult:
        original = df[column].astype(str)
        normalized = df[column].apply(self._parse_one)
        changed_mask = (original != normalized.fillna("")).to_numpy()
        # Forward-fill unparseable timestamps from neighboring events
        df[column] = normalized.ffill().bfill()
        return CleaningResult(cleaned_df=df, affected_count=int(changed_mask.sum()), detected_mask=changed_mask)


# =============================================================================
# 6. CONCRETE STRATEGY FOR BATCH RECORD DEDUPLICATION (ID-ER4, Batch DW Step 2)
#    Inspired by token-based matching in Refs [14, 15]
# =============================================================================

class TokenDeduplicationStrategy(CleaningStrategy):
    """Creates composite smart tokens (sensor_id + timestamp + lane) to remove duplicates in Batch DW."""

    id_algo = "Id-Alg-DUP1"
    name_algo = "SmartTokenDedup (Batch)"
    target_error = "ID-ER4"

    def apply(self, df: pd.DataFrame, column: str = "event_id", **kwargs: Any) -> CleaningResult:
        tokens = (
            df["sensor_id"].astype(str).str.upper().str.strip()
            + "|"
            + df["event_id"].astype(str).str.strip()
            + "|"
            + df["lane_id"].astype(str).str.strip()
        )
        dup_mask = tokens.duplicated(keep="first").to_numpy()
        cleaned = df.loc[~dup_mask].reset_index(drop=True)
        return CleaningResult(cleaned_df=cleaned, affected_count=int(dup_mask.sum()), detected_mask=dup_mask)
