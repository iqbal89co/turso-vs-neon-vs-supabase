import os
import csv
import time
from dateutil import parser as dateparser
import libsql_client as libsql

# ------- CSV definitions --------
csv_files = [
    ("data/nutrient.csv", "nutrient"),
    ("data/food.csv", "food"),
    ("data/food_nutrient.csv", "food_nutrient")
]

# ------- DB schema (SQLite style for Turso) --------
CREATE_TABLES_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS nutrient (
    id INTEGER PRIMARY KEY,
    name TEXT,
    unit_name TEXT,
    nutrient_nbr REAL,
    rank INTEGER
);

CREATE TABLE IF NOT EXISTS food (
    fdc_id INTEGER PRIMARY KEY,
    data_type TEXT,
    description TEXT,
    food_category_id INTEGER,
    publication_date TEXT
);

CREATE TABLE IF NOT EXISTS food_nutrient (
    id INTEGER PRIMARY KEY,
    fdc_id INTEGER,
    nutrient_id INTEGER,
    amount REAL,
    data_points INTEGER,
    derivation_id INTEGER,
    min REAL,
    max REAL,
    median REAL,
    footnote TEXT,
    min_year_acquired INTEGER,
    FOREIGN KEY (fdc_id) REFERENCES food(fdc_id),
    FOREIGN KEY (nutrient_id) REFERENCES nutrient(id)
);
"""

# ------- Helpers --------
def _to_int(x): return int(float(x)) if x and str(x).strip() != "" else None
def _to_float(x): return float(x) if x and str(x).strip() != "" else None
def _to_text(x): return str(x).strip() if x and str(x).strip() != "" else None
def _to_iso_date(x):
    if not x or str(x).strip() == "":
        return None
    return dateparser.parse(str(x)).date().isoformat()

def read_csv(path):
    with open(path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield {k.lower(): v for k, v in row.items()}

# ------- Ingest functions --------
def ingest(c, path, table):
    rows = []
    for r in read_csv(path):
        if table == "nutrient":
            rows.append((
                _to_int(r.get("id")),
                _to_text(r.get("name")),
                _to_text(r.get("unit_name")),
                _to_float(r.get("nutrient_nbr")),
                _to_int(r.get("rank")),
            ))
        elif table == "food":
            rows.append((
                _to_int(r.get("fdc_id")),
                _to_text(r.get("data_type")),
                _to_text(r.get("description")),
                _to_int(r.get("food_category_id")),
                _to_iso_date(r.get("publication_date")),
            ))
        elif table == "food_nutrient":
            rows.append((
                _to_int(r.get("id")),
                _to_int(r.get("fdc_id")),
                _to_int(r.get("nutrient_id")),
                _to_float(r.get("amount")),
                _to_int(r.get("data_points")),
                _to_int(r.get("derivation_id")),
                _to_float(r.get("min")),
                _to_float(r.get("max")),
                _to_float(r.get("median")),
                _to_text(r.get("footnote")),
                _to_int(r.get("min_year_acquired")),
            ))

    if not rows:
        print(f"{table}: no rows found in {path}")
        return 0, 0.0

    placeholders = ",".join("?" * len(rows[0]))
    cols = ",".join(rows[0]._fields if hasattr(rows[0], "_fields") else [str(i) for i in range(len(rows[0]))])

    start = time.perf_counter()
    c.execute("BEGIN;")
    try:
        c.execute_many(
            f"INSERT OR REPLACE INTO {table} VALUES ({placeholders});",
            rows
        )
        c.execute("COMMIT;")
    except Exception:
        c.execute("ROLLBACK;")
        raise
    elapsed = time.perf_counter() - start
    return len(rows), elapsed
