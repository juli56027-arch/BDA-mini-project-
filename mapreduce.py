#!/usr/bin/env python3
"""Weather Data Analytics: all 13 MapReduce jobs in one file.

Input CSV (no header): city,date,temp_c,humidity,rain_mm

Usage
  python mapreduce.py generate [seed]   write a sample weather_data.csv
  python mapreduce.py local [csv]       run all 13 jobs locally (mapper | sort | reducer)
  python mapreduce.py map N             Hadoop Streaming mapper for job N (stdin -> stdout)
  python mapreduce.py reduce N          Hadoop Streaming reducer for job N (stdin -> stdout)

Hadoop Streaming example (job 3):
  hadoop jar hadoop-streaming.jar -input /weather/input -output /weather/out_job3 \
    -mapper "python3 mapreduce.py map 3" -reducer "python3 mapreduce.py reduce 3" \
    -file mapreduce.py
Job 13 is map-only: add -D mapreduce.job.reduces=0 and omit -reducer.
"""
import math
import random
import sys
from datetime import date as _date, timedelta
from itertools import groupby

JOBS = {
    1: "City-wise avg/max/min temperature, total rainfall, hottest day",
    2: "Records per city",
    3: "Month-wise average temperature",
    4: "Year-wise average temperature",
    5: "City and year average temperature",
    6: "Average humidity per city",
    7: "Rainy days per city",
    8: "Month-wise total rainfall",
    9: "Heavy rain days (>= 40 mm)",
    10: "Hot days (>= 35 C)",
    11: "Temperature category distribution",
    12: "Monsoon vs other rainfall per city",
    13: "Extreme heat records (>= 38 C), map-only",
}


# ----------------------------------------------------------------- mappers
def category(t):
    if t < 20:
        return "1-cold (<20)"
    if t < 28:
        return "2-mild (20-27.9)"
    if t < 35:
        return "3-warm (28-34.9)"
    return "4-hot (>=35)"


def map_record(job, city, d, temp, hum, rain):
    """Return the output lines (without newline) of mapper `job` for one record."""
    if job == 1:
        return [f"{city}\t{temp}\t{rain}\t{d}"]
    if job == 2:
        return [f"{city}\t1"]
    if job == 3:
        return [f"{d[5:7]}\t{temp}"]
    if job == 4:
        return [f"{d[:4]}\t{temp}"]
    if job == 5:
        return [f"{city}-{d[:4]}\t{temp}"]
    if job == 6:
        return [f"{city}\t{hum}"]
    if job == 7:
        return [f"{city}\t1\t{1 if rain > 0 else 0}"]
    if job == 8:
        return [f"{d[5:7]}\t{rain}"]
    if job == 9:
        return [f"{city}\t1"] if rain >= 40 else []
    if job == 10:
        return [f"{city}\t1"] if temp >= 35 else []
    if job == 11:
        return [f"{category(temp)}\t1"]
    if job == 12:
        season = "monsoon" if d[5:7] in ("06", "07", "08", "09") else "other"
        return [f"{city}-{season}\t{rain}"]
    if job == 13:
        return [f"{temp}\t{city}\t{d}"] if temp >= 38 else []
    raise SystemExit(f"unknown job {job}")


def run_mapper(job, lines):
    for line in lines:
        p = line.strip().split(",")
        if len(p) != 5:
            continue  # skip malformed lines
        try:
            temp, hum, rain = float(p[2]), float(p[3]), float(p[4])
        except ValueError:
            continue
        for out in map_record(job, p[0], p[1], temp, hum, rain):
            yield out


# ---------------------------------------------------------------- reducers
REDUCER = {1: "stats", 2: "sum", 3: "avg", 4: "avg", 5: "avg", 6: "avg", 7: "rainy",
           8: "sum", 9: "sum", 10: "sum", 11: "sum", 12: "sum", 13: None}


def run_reducer(job, lines):
    kind = REDUCER[job]
    rows = (l.rstrip("\n").split("\t") for l in lines if l.strip())
    for key, grp in groupby(rows, key=lambda r: r[0]):
        grp = list(grp)
        if kind == "sum":
            yield f"{key}\t{sum(float(r[1]) for r in grp):g}"
        elif kind == "avg":
            v = [float(r[1]) for r in grp]
            yield f"{key}\t{len(v)}\t{sum(v)/len(v):.2f}"
        elif kind == "rainy":
            n = sum(int(r[1]) for r in grp)
            rainy = sum(int(r[2]) for r in grp)
            yield f"{key}\t{n}\t{rainy}\t{100*rainy/n:.1f}"
        elif kind == "stats":
            n, s, rain = 0, 0.0, 0.0
            mx, mn, mxd = -1e9, 1e9, ""
            for _, t, r, d in grp:
                t, r = float(t), float(r)
                n += 1
                s += t
                rain += r
                if t > mx:
                    mx, mxd = t, d
                mn = min(mn, t)
            yield f"{key}\t{n}\t{s/n:.2f}\t{mx}\t{mn}\t{rain:.1f}\t{mxd}"


# ------------------------------------------------------------------- local
def run_local(path):
    data = open(path).read().splitlines()
    for job in JOBS:
        print(f"\n=== Job {job}: {JOBS[job]} ===")
        mapped = sorted(run_mapper(job, data), reverse=(job == 13))
        result = mapped if REDUCER[job] is None else run_reducer(job, mapped)
        for line in result:
            print(line)


# ---------------------------------------------------------------- generate
def generate(seed):
    """Synthetic sample data (6 cities x 730 days); NOT an official record."""
    random.seed(seed)
    # city: (mean temp, amplitude, peak day, humidity, p(rain) monsoon, p(rain) other, rain scale)
    cities = {
        "Delhi": (25.0, 7.5, 170, 58, 0.45, 0.07, 14),
        "Mumbai": (28.0, 3.0, 130, 79, 0.75, 0.08, 28),
        "Chennai": (29.0, 3.5, 160, 75, 0.20, 0.25, 16),
        "Kolkata": (27.0, 4.5, 150, 77, 0.55, 0.06, 15),
        "Bengaluru": (24.0, 3.0, 115, 69, 0.35, 0.16, 12),
        "Jaipur": (26.0, 7.5, 165, 51, 0.45, 0.06, 14),
    }
    rows = []
    for city, (mean, amp, peak, h0, p_mon, p_oth, scale) in cities.items():
        for i in range(730):
            d = _date(2022, 1, 1) + timedelta(days=i)
            monsoon = d.month in (6, 7, 8, 9)
            p = p_mon if monsoon else p_oth
            if city == "Chennai" and d.month in (10, 11, 12):
                p = 0.40
            rain = min(round(random.expovariate(1 / scale), 1), 110.0) if random.random() < p else 0.0
            t = mean + amp * math.cos(2 * math.pi * (d.timetuple().tm_yday - peak) / 365)
            t += random.gauss(0, 1.2) - (1.5 if rain > 0 else 0)
            h = h0 + (12 if monsoon else -4) + (8 if rain > 0 else 0) + random.gauss(0, 6)
            rows.append(f"{city},{d.isoformat()},{round(t, 1)},{int(min(98, max(30, h)))},{rain}")
    random.shuffle(rows)
    with open("weather_data.csv", "w") as f:
        f.write("\n".join(rows) + "\n")
    print(f"Wrote {len(rows)} records to weather_data.csv")


if __name__ == "__main__":
    a = sys.argv[1:]
    if not a:
        sys.exit(__doc__)
    if a[0] == "generate":
        generate(int(a[1]) if len(a) > 1 else 42)
    elif a[0] == "local":
        run_local(a[1] if len(a) > 1 else "weather_data.csv")
    elif a[0] == "map" and len(a) == 2:
        for out in run_mapper(int(a[1]), sys.stdin):
            print(out)
    elif a[0] == "reduce" and len(a) == 2:
        if REDUCER[int(a[1])] is None:
            sys.exit("job 13 is map-only (no reducer)")
        for out in run_reducer(int(a[1]), sys.stdin):
            print(out)
    else:
        sys.exit(__doc__)
