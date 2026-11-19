"""Isolation forest alternatives to the two rule-based detectors, for comparison on the injected anomalies
(evaluation only; the dashboard and the stream use the rules).

An isolation forest learns what normal looks like from the training days and scores how easily each new point
can be isolated from it. To compare fairly with a rule, it gets the same alert budget: its threshold is set so
it flags as many points on the unmodified test traffic as the rule does, and then the share of injected
anomalies each catches is compared.
- Signal gaps: one point per Class A report, from the silence after it, the vessel's typical recent interval,
  how many times longer than that the silence is, and its speed. A planted silence is caught if its anchor
  report is flagged.
- Off-route: one point per checked report (cargo ship or tanker under way), from its position, course, and
  speed. A shifted stretch is caught if any of its reports is flagged.
"""

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

GAP_FEATURES = ["log_silence_s", "log_median_s", "log_ratio", "sog"]
ROUTE_FEATURES = ["lat", "lon", "cog_sin", "cog_cos", "sog"]


def gap_points(reports: pd.DataFrame, median_intervals: int) -> pd.DataFrame:
    """One row per Class A report with an earlier and a next report of its vessel: mmsi, ts, and GAP_FEATURES (silence until the next
    report and the median of the previous `median_intervals` intervals, both log seconds; their log ratio, how
    many times longer than usual the silence is; speed, 0 if missing)."""
    r = reports[reports["status"].notna()].sort_values(["mmsi", "ts"], kind="stable").reset_index(drop=True)
    secs = pd.Series(r["ts"].to_numpy(dtype="datetime64[s]").astype(np.int64))
    mmsi = r["mmsi"]
    silence = (secs.shift(-1) - secs).where(mmsi.shift(-1) == mmsi)
    previous = (secs - secs.shift(1)).where(mmsi.shift(1) == mmsi)
    median = previous.groupby(mmsi).rolling(median_intervals, min_periods=1).median().reset_index(level=0, drop=True)
    out = r[["mmsi", "ts"]].assign(log_silence_s=np.log1p(silence), log_median_s=np.log1p(median),
                                   sog=r["sog"].fillna(0.0))
    out["log_ratio"] = out["log_silence_s"] - out["log_median_s"]
    return out.dropna(subset=GAP_FEATURES).reset_index(drop=True)


def route_points(checked: pd.DataFrame) -> pd.DataFrame:
    """ROUTE_FEATURES for checked reports (lat, lon, cog, sog); course as sine and cosine, 0 if missing."""
    cog = np.radians(checked["cog"].astype(float))
    return checked.assign(cog_sin=np.sin(cog).fillna(0.0), cog_cos=np.cos(cog).fillna(0.0),
                          sog=checked["sog"].astype(float).fillna(0.0))


def fit_forest(points: pd.DataFrame, features: list[str], max_rows: int, seed: int) -> IsolationForest:
    """An isolation forest on up to `max_rows` points sampled from `points` (the training days)."""
    sample = points.sample(n=min(max_rows, len(points)), random_state=seed)
    return IsolationForest(n_estimators=200, random_state=seed).fit(sample[features].to_numpy())


def anomaly_score(forest: IsolationForest, points: pd.DataFrame, features: list[str]) -> np.ndarray:
    """Higher is more anomalous (the forest's score, negated)."""
    return -forest.score_samples(points[features].to_numpy())


def budget_threshold(normal_scores: np.ndarray, alerts: int) -> float:
    """The score at which the forest flags `alerts` of the unmodified points (flag: score >= threshold); with no
    alerts allowed, just above the highest unmodified score."""
    if alerts <= 0:
        return float(np.nextafter(normal_scores.max(), np.inf))
    return float(np.sort(normal_scores)[::-1][min(alerts, len(normal_scores)) - 1])
