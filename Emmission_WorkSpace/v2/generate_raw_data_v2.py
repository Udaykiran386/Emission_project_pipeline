# # V2 - Step 3: Generate the advanced raw data
# V1 had three flat files. V2 behaves like a real company feed:
# 
# | Source | Format | Advanced feature it lets you practise |
# |---|---|---|
# | `landing/` + `landing_pending/` `batch_XX.jsonl` | JSON Lines, **nested** (struct + array) | incremental ingestion, schema drift, corrupt lines |
# | `batch_13.jsonl` | corrections of old records | **upsert / MERGE** (late-arriving data) |
# | `reference/facilities_<date>.json` | nested JSON with an equipment **array** | higher-order functions, **SCD Type 2** |
# | `reference/emission_factors_v2.csv` | CSV with `effective_from / effective_to` | **range join** (time-varying factors) |
# 
# Hidden problems injected: duplicates (inside and across batches), orphan facility, bad timestamps,
# 3 timestamp formats, `"1,234.5"` strings, missing days (gaps), 12 emission spikes (anomalies),
# 3 truncated JSON lines (corrupt), and a new column `quality_flag` that appears only from batch 7 (schema drift).

import os, json, random, shutil
from datetime import date, datetime, timedelta

IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
if IS_DATABRICKS:
    BASE_PATH = os.environ.get("EMISSIONS_BASE", "/Volumes/workspace/default/emissions_project")
else:
    BASE_PATH = os.path.abspath(os.environ.get("EMISSIONS_BASE", "./emissions_project"))

V2 = f"{BASE_PATH}/v2"
LANDING, PENDING, REFERENCE = f"{V2}/landing", f"{V2}/landing_pending", f"{V2}/reference"

# start clean so the notebook is re-runnable
shutil.rmtree(V2, ignore_errors=True)
for p in (LANDING, PENDING, REFERENCE):
    os.makedirs(p, exist_ok=True)
random.seed(7)
print("writing to", V2)

# ## 1. Facilities with an equipment array (two snapshots -> SCD Type 2 practice)
# Snapshot 1 is the state on 2025-01-01. Snapshot 2 (2025-07-01) changes 6 facilities
# (sector / capacity / owner) and adds one new facility. A dimension table must keep **both** versions.

COUNTRIES = {"India": ("West", ["Power", "Cement", "Steel"]), "Germany": ("North", ["Steel", "Chemicals"]),
             "USA": ("South", ["Power", "Chemicals", "Refining"]), "Brazil": ("East", ["Cement", "Refining"]),
             "Japan": ("Central", ["Steel", "Power"])}
FUELS = {"natural_gas": "m3", "coal": "tonne", "diesel": "litre", "biomass": "tonne"}
QTY = {"natural_gas": (500, 5000), "coal": (5, 80), "diesel": (50, 800), "biomass": (5, 60)}
OWNERS = ["Acme Energy", "Globex Industrial", "Initech Materials", "Umbra Works"]
EQUIP = {"natural_gas": "turbine", "coal": "boiler", "diesel": "generator", "biomass": "kiln"}

facilities, n = [], 1
for country, (region, sectors) in COUNTRIES.items():
    for i in range(4):
        fuels = random.sample(list(FUELS), 2)
        fid = f"FAC_{n:03d}"
        facilities.append({
            "facility_id": fid, "facility_name": f"{country} Plant {i + 1}",
            "location": {"country": country, "region": region,
                         "lat": round(random.uniform(-30, 55), 3), "lon": round(random.uniform(-100, 140), 3)},
            "sector": sectors[i % len(sectors)], "capacity_mw": random.choice([50, 100, 150, 200, 300]),
            "owner": random.choice(OWNERS),
            "equipment": [{"equipment_id": f"{fid}_E{k + 1}", "type": EQUIP[f], "fuel": f,
                           "rated_mw": round(random.uniform(10, 120), 1)} for k, f in enumerate(fuels)],
        })
        n += 1

def write_snapshot(rows, snap_date):
    with open(f"{REFERENCE}/facilities_{snap_date}.json", "w") as f:
        json.dump(rows, f, indent=1)

write_snapshot(facilities, "2025-01-01")

# snapshot 2: 6 changes + 1 new facility
snap2 = json.loads(json.dumps(facilities))
for fac in snap2[:6]:
    change = random.choice(["sector", "capacity", "owner"])
    if change == "sector":
        fac["sector"] = random.choice([s for s in ["Power", "Cement", "Steel", "Chemicals", "Refining"] if s != fac["sector"]])
    elif change == "capacity":
        fac["capacity_mw"] = fac["capacity_mw"] + 50
    else:
        fac["owner"] = random.choice([o for o in OWNERS if o != fac["owner"]])
new_fuels = ["coal", "diesel"]
snap2.append({"facility_id": "FAC_021", "facility_name": "USA Plant 5",
              "location": {"country": "USA", "region": "South", "lat": 33.1, "lon": -97.2},
              "sector": "Power", "capacity_mw": 120, "owner": "Acme Energy",
              "equipment": [{"equipment_id": f"FAC_021_E{k + 1}", "type": EQUIP[f], "fuel": f, "rated_mw": 40.0}
                            for k, f in enumerate(new_fuels)]})
write_snapshot(snap2, "2025-07-01")
fuel_map = {f["facility_id"]: [e["fuel"] for e in f["equipment"]] for f in snap2}
print("facility snapshots written;", len(snap2), "facilities in the latest one")

# ## 2. Emission factors that change over time
# Natural gas and coal factors were revised on 2025-07-01. A reading must be multiplied by the factor
# **valid on the reading date** - this is an *effective-dated (range) join*.

factors = [
    ("natural_gas", "m3", 2.00, "2025-01-01", "2025-06-30"), ("natural_gas", "m3", 1.96, "2025-07-01", "9999-12-31"),
    ("coal", "tonne", 2400.0, "2025-01-01", "2025-06-30"), ("coal", "tonne", 2350.0, "2025-07-01", "9999-12-31"),
    ("diesel", "litre", 2.68, "2025-01-01", "9999-12-31"), ("biomass", "tonne", 100.0, "2025-01-01", "9999-12-31"),
]
with open(f"{REFERENCE}/emission_factors_v2.csv", "w") as f:
    f.write("fuel_type,unit,kg_co2_per_unit,effective_from,effective_to\n")
    for r in factors:
        f.write(",".join(map(str, r)) + "\n")

# ## 3. Readings as nested JSON Lines, one file per month
# One JSON object per line:
# ```json
# {"record_id": "...", "facility_id": "...", "reading_ts": "...", "fuel_type": "...",
#  "measurement": {"quantity": "1,234.5", "unit": "m3"},
#  "meta": {"source": "sensor", "note": null, "tags": ["verified"]},
#  "ingested_at": "2025-02-01 02:00:00"}
# ```

def messy_ts(dt):
    r = random.random()
    if r < 0.75:
        return dt.strftime("%Y-%m-%dT%H:%M:%S")
    if r < 0.90:
        return dt.strftime("%d/%m/%Y %H:%M")
    return str(int(dt.replace(tzinfo=__import__("datetime").timezone.utc).timestamp()))   # epoch seconds as text

def messy_fuel(f):
    r = random.random()
    return f if r < 0.8 else f.upper() if r < 0.9 else f"  {f.replace('_', ' ')} "

def messy_qty(q):
    r = random.random()
    if r < 0.02:
        return None
    if r < 0.035:
        return "N/A"
    if r < 0.05:
        return "-999"
    if r < 0.15 and q >= 1000:
        return f"{q:,.1f}"          # thousand separator, as TEXT
    if r < 0.35:
        return round(q, 1)          # a real JSON number (type drift: number vs string)
    return f"{q:.1f}"

def messy_id(fid):
    r = random.random()
    return fid.lower() if r < 0.03 else f" {fid} " if r < 0.05 else fid

lines_by_month = {m: [] for m in range(1, 13)}
rec = 1
d = date(2025, 1, 1)
all_records = []
while d <= date(2025, 12, 31):
    for fac in snap2:
        if fac["facility_id"] == "FAC_021" and d < date(2025, 7, 1):
            continue                                              # new facility starts in July
        for fuel in fuel_map[fac["facility_id"]]:
            if random.random() < 0.015:                           # missing day -> a gap to detect later
                continue
            lo, hi = QTY[fuel]
            season = 1.2 if d.month in (12, 1, 2) else 1.0
            q = random.uniform(lo, hi) * season
            ts = datetime(d.year, d.month, d.day, random.choice([5, 6, 7]), random.randint(0, 59))
            all_records.append({"record_id": f"R{rec:07d}", "month": d.month, "fid": fac["facility_id"], "fuel": fuel,
                                "qty": q, "ts": ts})
            rec += 1
    d += timedelta(days=1)

# 12 spikes (anomalies): quantity x6
for r in random.sample(all_records, 12):
    r["qty"] *= 6
    r["spike"] = True

def to_line(r, version):
    row = {
        "record_id": r["record_id"], "facility_id": messy_id(r["fid"]), "reading_ts": messy_ts(r["ts"]),
        "fuel_type": messy_fuel(r["fuel"]),
        "measurement": {"quantity": messy_qty(r["qty"]), "unit": FUELS[r["fuel"]]},
        "meta": {"source": random.choice(["sensor", "sensor", "manual", "estimated"]),
                 "note": random.choice([None, None, "checked", "calibration due"]),
                 "tags": random.sample(["verified", "night_shift", "estimated", "audit_2025", "remote"], random.randint(0, 3))},
        "ingested_at": (datetime(2025, r["month"], 28, 23, 0) + timedelta(days=4)).replace(hour=2, minute=0).strftime("%Y-%m-%d %H:%M:%S"),
    }
    if r["month"] >= 7:
        row["quality_flag"] = random.choice(["ok", "ok", "ok", "review"])       # schema drift: new column from batch 7
    return row

for r in all_records:
    lines_by_month[r["month"]].append(json.dumps(to_line(r, 1)))

# problems added on top of the normal lines
for m in lines_by_month:
    lines = lines_by_month[m]
    lines += random.sample(lines, max(1, int(len(lines) * 0.015)))     # exact duplicates
    if m == 3:
        lines.append(json.dumps({"record_id": "R9000001", "facility_id": "FAC_999", "reading_ts": "2025-03-10T06:00:00",
                                 "fuel_type": "coal", "measurement": {"quantity": "40.0", "unit": "tonne"},
                                 "meta": {"source": "manual", "note": "unknown site", "tags": []},
                                 "ingested_at": "2025-04-02 02:00:00"}))
    if m == 4:
        lines.append(json.dumps({"record_id": "R9000002", "facility_id": "FAC_001", "reading_ts": "not-a-date",
                                 "fuel_type": "diesel", "measurement": {"quantity": "10.0", "unit": "litre"},
                                 "meta": {"source": "manual", "note": None, "tags": []},
                                 "ingested_at": "2025-05-02 02:00:00"}))
    if m == 5:
        lines += ['{"record_id": "R9000003", "facility_id": "FAC_002", "reading_ts": "2025-05-1',   # truncated -> corrupt
                  '{"record_id": "R9000004", "facility_id": "FAC_003", "measurement": {"quantity": ',
                  'this line is not json at all']
    random.shuffle(lines)

# late corrections (batch 13): new quantity for existing records, ingested LATER than the originals
corr = random.sample([r for r in all_records if r["month"] <= 6], 150)
corr_lines = []
for r in corr:
    c = dict(r); c["qty"] = r["qty"] * 1.10
    row = to_line(c, 2)
    row["measurement"]["quantity"] = f"{c['qty']:.1f}"
    row["facility_id"], row["fuel_type"], row["reading_ts"] = r["fid"], r["fuel"], r["ts"].strftime("%Y-%m-%dT%H:%M:%S")
    row["meta"]["source"], row["ingested_at"], row["quality_flag"] = "corrected", "2026-01-05 03:00:00", "ok"
    corr_lines.append(json.dumps(row))
lines_by_month[13] = corr_lines

# batches 1-6 are "already landed"; batches 7-13 wait in landing_pending/ (you will release them in notebook 04)
for m, lines in lines_by_month.items():
    target = LANDING if m <= 6 else PENDING
    with open(f"{target}/batch_{m:02d}.jsonl", "w") as f:
        f.write("\n".join(lines) + "\n")

print("landing :", sorted(os.listdir(LANDING)))
print("pending :", sorted(os.listdir(PENDING)))
print("reference:", sorted(os.listdir(REFERENCE)))
print("total reading lines:", sum(len(v) for v in lines_by_month.values()))
