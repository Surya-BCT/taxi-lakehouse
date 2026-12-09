"""Download NYC TLC yellow taxi Parquet files and the taxi zone lookup CSV."""
import argparse
import shutil
import urllib.request
from pathlib import Path

BASE = "https://d37ci6vzurychx.cloudfront.net"


def month_range(spec: str):
    start, end = spec.split(":")
    y, m = map(int, start.split("-"))
    end_y, end_m = map(int, end.split("-"))
    while (y, m) <= (end_y, end_m):
        yield f"{y}-{m:02d}"
        m += 1
        if m == 13:
            y, m = y + 1, 1


def download(url: str, dest: Path) -> None:
    if dest.exists():
        print(f"skip  {dest.name} (already downloaded)")
        return
    print(f"get   {url}")
    tmp = dest.with_name(dest.name + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req) as resp, open(tmp, "wb") as f:
        shutil.copyfileobj(resp, f)
    tmp.rename(dest)
    print(f"done  {dest.name} {dest.stat().st_size / 1e6:.1f} MB")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--months", default="2024-01:2024-06", help="YYYY-MM:YYYY-MM")
    p.add_argument("--out", default="data/raw")
    args = p.parse_args()

    trips_dir = Path(args.out) / "yellow"
    trips_dir.mkdir(parents=True, exist_ok=True)
    for ym in month_range(args.months):
        name = f"yellow_tripdata_{ym}.parquet"
        download(f"{BASE}/trip-data/{name}", trips_dir / name)
    download(f"{BASE}/misc/taxi_zone_lookup.csv", Path(args.out) / "taxi_zone_lookup.csv")


if __name__ == "__main__":
    main()