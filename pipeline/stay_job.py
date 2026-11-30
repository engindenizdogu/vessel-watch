"""Port stays of the forecast's vessel groups (cargo ships and tankers) at the forecast's gate (the sea entrance),
from the gate crossings in data/crossings (`make gates`): one row per arrival to data/port_stays.parquet, with how
long the ship stayed or, if the history ended first, how long it was seen inside (pipeline/stays.py)."""

import numpy as np
import pandas as pd

from models.gaps import coverage_ends
from pipeline.config import load_config
from pipeline.gates import vessel_group
from pipeline.stays import hours_until_left, port_stays, still_in_port


def main() -> None:
    cfg = load_config()
    t, s = cfg["gates"]["target"], cfg["port_stays"]
    crossings = pd.read_parquet(cfg["paths"]["crossings"], filters=[("gate", "==", t["gate"])])
    days = [pd.Timestamp(p.name.split("=", 1)[1]).date() for p in cfg["paths"]["clean"].glob("date=*")]
    stays = port_stays(crossings, t["gate"], coverage_ends(days), s["min_hours"])
    stays["group"] = vessel_group(stays["vessel_type"], cfg["vessel_groups"])
    stays = stays[stays["group"].isin(t["groups"])].reset_index(drop=True)
    print(f"{len(stays):,} arrivals of {'+'.join(t['groups'])} at {t['gate']} on {len(days)} days: "
          f"{stays['left'].sum():,} left again, {(~stays['left']).sum():,} still inside when the data ended")
    grid = np.arange(0, stays["hours"].max() + 0.1, 0.1)
    for group, g in stays.groupby("group"):
        curve = still_in_port(g["hours"], g["left"], grid)
        quartiles = [hours_until_left(curve, q) for q in (0.25, 0.5, 0.75)]
        print(f"{group}: {len(g):,} arrivals; hours until a quarter, half, and three quarters had left: "
              f"{', '.join(f'{h:.1f}' for h in quartiles)} (median of the completed stays alone: "
              f"{g.loc[g['left'], 'hours'].median():.1f})")
    stays.to_parquet(cfg["paths"]["port_stays"], index=False)
    print(f"wrote {cfg['paths']['port_stays']}")


if __name__ == "__main__":
    main()
