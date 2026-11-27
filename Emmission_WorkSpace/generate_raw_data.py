import csv
import json
import os
import random
from datetime import date, timedelta

# Where to write. On Databricks use a Unity Catalog Volume (create it once, see README).
# Locally, set the env var EMISSIONS_BASE to any folder.
BASE_PATH = os.environ.get("EMISSIONS_BASE", "/Volumes/workspace/default/emissions_project")
RAW_DIR = os.path.join(BASE_PATH, "raw")
os.makedirs(RAW_DIR, exist_ok=True)

random.seed(42)

# COMMAND ----------

# ---- Reference data -------------------------------------------------------
COUNTRIES = {
    "India": ["Power", "Cement", "Steel"],
    "Germany": ["Steel", "Chemicals"],
    "USA": ["Power", "Chemicals", "Refining"],
    "Brazil": ["Cement", "Refining"],
    "Japan": ["Steel", "Power"],
}

# kg of CO2 released per 1 unit of fuel (simplified, illustrative values)
EMISSION_FACTORS = [
    ("natural_gas", "m3", 2.00),
    ("coal", "tonne", 2400.0),
    ("diesel", "litre", 2.68),
    ("biomass", "tonne", 100.0),
]
UNIT = {f: u for f, u, _ in EMISSION_FACTORS}
QTY_RANGE = {"natural_gas": (500, 5000), "coal": (5, 80), "diesel": (50, 800), "biomass": (5, 60)}

facilities = []
n = 1
for country, sectors in COUNTRIES.items():
    for i in range(4):
        facilities.append({
            "facility_id": f"FAC_{n:03d}",
            "facility_name": f"{country} Plant {i + 1}",
            "country": country,
            "sector": sectors[i % len(sectors)],
            "capacity_mw": random.choice([50, 100, 150, 200, 300]),
            "fuels": random.sample(list(UNIT), 2),   # each facility burns 2 fuels
        })
        n += 1

# COMMAND ----------

# ---- Write the clean reference files --------------------------------------
with open(os.path.join(RAW_DIR, "facilities.json"), "w") as f:
    # JSON Lines would also work; here a normal JSON array (needs multiLine=true in Spark)
    json.dump([{k: v for k, v in fac.items() if k != "fuels"} for fac in facilities], f, indent=2)

with open(os.path.join(RAW_DIR, "emission_factors.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["fuel_type", "unit", "kg_co2_per_unit"])
    w.writerows(EMISSION_FACTORS)

# COMMAND ----------

# ---- Write the DIRTY readings file ----------------------------------------
# Problems we deliberately inject (the pipeline must fix each of them):
#   1. mixed date formats            2. fuel names in different case / spacing
#   3. facility_id lower-case/spaces 4. numbers with thousand separators ("1,234.5")
#   5. missing values ("", "N/A")    6. invalid values (negative, -999)
#   7. duplicate records             8. a few unknown facility ids (orphans)
def messy_date(d):
    r = random.random()
    if r < 0.70:
        return d.strftime("%Y-%m-%d")
    if r < 0.90:
        return d.strftime("%d/%m/%Y")
    return d.strftime("%d-%b-%Y")

def messy_fuel(f):
    r = random.random()
    if r < 0.60:
        return f
    if r < 0.75:
        return f.upper()
    if r < 0.85:
        return f.replace("_", " ").title()          # "Natural Gas"
    return f"  {f.replace('_', ' ')} "               # padded

def messy_qty(q):
    r = random.random()
    if r < 0.03:
        return ""
    if r < 0.05:
        return "N/A"
    if r < 0.07:
        return "-999"
    if r < 0.08:
        return str(-round(q, 1))
    if r < 0.20 and q >= 1000:
        return f"{q:,.1f}"                           # "1,234.5"
    return f"{q:.1f}"

rows = []
start, end = date(2025, 1, 1), date(2025, 12, 31)
rec = 1
d = start
while d <= end:
    for fac in facilities:
        for fuel in fac["fuels"]:
            lo, hi = QTY_RANGE[fuel]
            season = 1.2 if d.month in (12, 1, 2) else 1.0     # more fuel in winter
            qty = random.uniform(lo, hi) * season
            fid = fac["facility_id"]
            r = random.random()
            fid = fid.lower() if r < 0.05 else (f" {fid} " if r < 0.08 else fid)
            rows.append([f"R{rec:07d}", fid, messy_date(d), messy_fuel(fuel),
                         messy_qty(qty), UNIT[fuel],
                         random.choice(["", "", "", "manual entry", "sensor ok", "estimated"])])
            rec += 1
    d += timedelta(days=1)

# orphans + duplicates
for _ in range(15):
    rows.append([f"R{rec:07d}", "FAC_999", "2025-06-15", "coal", "40.0", "tonne", "unknown site"])
    rec += 1
rows += random.sample(rows, int(len(rows) * 0.02))          # 2% exact duplicates
random.shuffle(rows)

with open(os.path.join(RAW_DIR, "emissions_readings.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["record_id", "facility_id", "reading_date", "fuel_type",
                "fuel_quantity", "unit", "operator_note"])
    w.writerows(rows)

print(f"Wrote {len(rows):,} readings, {len(facilities)} facilities -> {RAW_DIR}")
