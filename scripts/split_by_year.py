"""Split each DfE file into one gzipped CSV per academic year.

This mirrors how the data really arrives (one release a year), so loading can be
incremental, and it keeps each upload small. Every value is written back unchanged.

    python scripts/split_by_year.py
"""
import csv
import gzip
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
OUT = ROOT / "data" / "landing"

manifest = []  # (dataset, file, rows): the load is reconciled against this
for name in ("absence_school", "exclusions_school", "ks4_school"):
    folder = OUT / name
    folder.mkdir(parents=True, exist_ok=True)
    handles, writers, counts = {}, {}, {}
    with open(RAW / f"{name}.csv", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        for row in reader:
            year = row["time_period"]
            if year not in writers:
                handles[year] = gzip.open(folder / f"{name}_{year}.csv.gz", "wt", encoding="utf-8", newline="")
                writers[year] = csv.DictWriter(handles[year], fieldnames=reader.fieldnames)
                writers[year].writeheader()
                counts[year] = 0
            writers[year].writerow(row)
            counts[year] += 1
    for handle in handles.values():
        handle.close()
    size = sum(p.stat().st_size for p in folder.glob("*.gz"))
    print(f"{name}: {sum(counts.values()):,} rows in {len(counts)} files, {size / 1e6:.1f} MB")
    manifest += [(name, f"{name}_{year}.csv.gz", n) for year, n in sorted(counts.items())]

with open(OUT / "manifest.csv", "w", encoding="utf-8", newline="") as handle:
    writer = csv.writer(handle)
    writer.writerow(["dataset", "file_name", "row_count"])
    writer.writerows(manifest)
print(f"manifest: {len(manifest)} files")
