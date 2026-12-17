"""Reproduce the expert-system reference from the frozen Summit D1.

Requires NumPy and PyArrow. Output is written only after provenance, grid
and median checks succeed. The detector's profile is read as-is.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq


START = datetime(2022, 1, 18, 0, tzinfo=timezone.utc)
END = datetime(2022, 1, 18, 8, tzinfo=timezone.utc)
TICKS = 2880
SOURCE_KEY = "data/prepared/summit-D1-pilot/D1.parquet"
CHANNELS = {
    "gpu_total_W": [f"gpu{i}_power" for i in range(6)],
    "cpu_total_W": ["cpu0_power", "cpu1_power"],
    "psu_ac_total_W": ["psu0_power", "psu1_power"],
    "gpu_mean_C": [f"gpu{i}_core_temp" for i in range(6)],
    "cpu_mean_C": ["cpu0_mean_temp", "cpu1_mean_temp"],
}


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def calibrate(source_path, profile_path):
    profile = json.loads(profile_path.read_text(encoding="utf-8"))
    start = START.isoformat().replace("+00:00", "Z")
    end = END.isoformat().replace("+00:00", "Z")
    window = {"start": start, "end_exclusive": end}
    source_sha = sha256(source_path)
    if profile["training_window"] != window or source_sha != profile["input_sha256"][SOURCE_KEY]:
        raise ValueError("Summit D1 window or prepared source hash differs from the frozen profile")
    groups = profile["groups"]
    hosts = [host for group in groups for host in group["hosts"]]
    columns = ["timestamp", "hostname", "is_valid", "availability_mask"]
    columns.extend(name for features in CHANNELS.values() for name in features)
    table = pq.read_table(source_path, columns=columns, filters=[
        ("timestamp", ">=", START), ("timestamp", "<", END),
    ])
    if table.num_rows != TICKS * len(hosts):
        raise ValueError("D1 grid has an unexpected number of rows")
    timestamps = table["timestamp"].to_numpy().reshape(TICKS, len(hosts))
    expected_times = np.datetime64("2022-01-18T00:00:00") + np.arange(TICKS) * np.timedelta64(10, "s")
    if not np.all(timestamps == expected_times[:, None]):
        raise ValueError("D1 timestamp grid differs from the frozen schedule")
    if not np.all(table["hostname"].to_numpy().reshape(TICKS, len(hosts)) == hosts):
        raise ValueError("D1 host order differs from frozen inventory")

    vectors = []
    for channel, features in CHANNELS.items():
        value = np.zeros(table.num_rows)
        for feature in features:
            value += table[feature].to_numpy()
        vectors.append(value / len(features) if channel.endswith("_C") else value)
    values = np.stack(vectors, axis=-1).reshape(TICKS, len(groups), 18, len(CHANNELS))
    valid = table["is_valid"].to_numpy() & (table["availability_mask"].to_numpy() == (1 << 18) - 1)
    valid = valid.reshape(TICKS, len(groups), 18) & np.isfinite(values).all(axis=-1)

    reference = {}
    for index, group in enumerate(groups):
        complete = values[valid[:, index].all(axis=1), index]
        observations = len(complete)
        medians = np.asarray(group["host_median"])
        ordered = np.sort(complete, axis=0)
        observed_median = ordered[observations // 2]
        if observations % 2 == 0:
            observed_median = ordered[observations // 2 - 1] / 2 + observed_median / 2
        if observations != group["observations"] or not np.array_equal(observed_median, medians):
            raise ValueError(f"{group['group']}: D1 observations differ from the frozen profile")
        # Nearest rank, ceil(0.99*n), with no interpolation or D2 input.
        rank = (99 * observations + 99) // 100
        limits = np.sort(np.abs(complete - medians), axis=0)[rank - 1]
        for host, median, q99 in zip(group["hosts"], medians, limits):
            reference[host] = {
                "observations": observations, "median": median.tolist(), "q99": q99.tolist(),
            }
    return {
        "version": "summit-d1-host-absolute-q99-v1",
        "source_key": SOURCE_KEY, "source_sha256": source_sha,
        "profile_sha256": sha256(profile_path),
        "window": window, "quantile": 0.99, "channels": list(CHANNELS), "hosts": reference,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = calibrate(args.source, args.profile)
    args.output.write_bytes((json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8"))
