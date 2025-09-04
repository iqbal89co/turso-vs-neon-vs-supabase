# ingest_turso_async.py
import os, csv, time, asyncio, sys
from dataclasses import dataclass
from typing import Iterable, Dict, Any, List, Optional
from dotenv import load_dotenv
from libsql_client import create_client, Statement

load_dotenv()

TURSO_URL = os.getenv("DATABASE_TURSO_URL")
TURSO_TOKEN = os.getenv("TURSO_AUTH_TOKEN")

# --- Windows fix for websockets/aiohttp ---
if sys.platform.startswith("win"):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# your CSV file paths
CSV_NUTRIENT = "data/nutrient.csv"
CSV_FOOD = "data/food.csv"
CSV_FOOD_NUTRIENT = "data/food_nutrient.csv"
BATCH_SIZE = 1000

DDL_SQL = [
    "PRAGMA foreign_keys = ON;",
    """
    CREATE TABLE IF NOT EXISTS nutrient (
        id INTEGER PRIMARY KEY,
        name TEXT,
        unit_name TEXT,
        nutrient_nbr REAL,
        rank INTEGER
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS food (
        fdc_id INTEGER PRIMARY KEY,
        data_type TEXT,
        description TEXT,
        food_category_id INTEGER,
        publication_date TEXT
    );
    """,
    """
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
]

@dataclass
class Timer:
    start: float
    def elapsed(self) -> float:
        return time.perf_counter() - self.start

def parse_num(x: str) -> Optional[float]:
    if x is None: return None
    x = str(x).strip()
    if x == "" or x.lower() == "null": return None
    try: return float(x)
    except ValueError: return None

def parse_int(x: str) -> Optional[int]:
    if x is None: return None
    x = str(x).strip()
    if x == "" or x.lower() == "null": return None
    try: return int(x)
    except ValueError:
        try: return int(float(x))
        except Exception: return None

def parse_text(x: Any) -> Optional[str]:
    if x is None: return None
    s = str(x).strip()
    return s or None

def load_csv_rows(path: str) -> Iterable[Dict[str, str]]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        import csv
        yield from csv.DictReader(f)

def chunked(iterable, size: int):
    batch = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch

async def exec_batch(client, sql: str, rows: List[List[Any]]):
    stmts = [Statement(sql, args=row) for row in rows]
    await client.batch(stmts)

async def ensure_schema(client):
    for stmt in DDL_SQL:
        await client.execute(stmt)

async def insert_nutrient(client, csv_path: str) -> int:
    sql = """
    INSERT INTO nutrient (id, name, unit_name, nutrient_nbr, rank)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(id) DO NOTHING;
    """
    total = 0
    for batch in chunked(load_csv_rows(csv_path), BATCH_SIZE):
        rows = [[
            parse_int(r.get("id")),
            parse_text(r.get("name")),
            parse_text(r.get("unit_name")),
            parse_num(r.get("nutrient_nbr")),
            parse_int(r.get("rank")),
        ] for r in batch]
        await exec_batch(client, sql, rows)
        total += len(rows)
    return total

async def insert_food(client, csv_path: str) -> int:
    sql = """
    INSERT INTO food (fdc_id, data_type, description, food_category_id, publication_date)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(fdc_id) DO NOTHING;
    """
    total = 0
    for batch in chunked(load_csv_rows(csv_path), BATCH_SIZE):
        rows = [[
            parse_int(r.get("fdc_id")),
            parse_text(r.get("data_type")),
            parse_text(r.get("description")),
            parse_int(r.get("food_category_id")),
            parse_text(r.get("publication_date")),  # keep as 'YYYY-MM-DD'
        ] for r in batch]
        await exec_batch(client, sql, rows)
        total += len(rows)
    return total

async def insert_food_nutrient(client, csv_path: str) -> int:
    sql = """
    INSERT INTO food_nutrient (
        id, fdc_id, nutrient_id, amount, data_points, derivation_id,
        min, max, median, footnote, min_year_acquired
    )
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
    ON CONFLICT(id) DO NOTHING;
    """
    total = 0
    for batch in chunked(load_csv_rows(csv_path), BATCH_SIZE):
        rows = [[
            parse_int(r.get("id")),
            parse_int(r.get("fdc_id")),
            parse_int(r.get("nutrient_id")),
            parse_num(r.get("amount")),
            parse_int(r.get("data_points")),
            parse_int(r.get("derivation_id")),
            parse_num(r.get("min")),
            parse_num(r.get("max")),
            parse_num(r.get("median")),
            parse_text(r.get("footnote")),
            parse_int(r.get("min_year_acquired")),
        ] for r in batch]
        await exec_batch(client, sql, rows)
        total += len(rows)
    return total

async def amain():
    if not TURSO_URL or not TURSO_TOKEN:
        raise RuntimeError("Missing TURSO_URL or TURSO_TOKEN")

    async with create_client(url=TURSO_URL, auth_token=TURSO_TOKEN) as client:
        await ensure_schema(client)

        print("Starting ingest...")
        grand = Timer(time.perf_counter())

        t = Timer(time.perf_counter())
        n_rows = await insert_nutrient(client, CSV_NUTRIENT)
        print(f"nutrient: {n_rows} rows in {t.elapsed():.2f}s")

        t = Timer(time.perf_counter())
        f_rows = await insert_food(client, CSV_FOOD)
        print(f"food: {f_rows} rows in {t.elapsed():.2f}s")

        t = Timer(time.perf_counter())
        fn_rows = await insert_food_nutrient(client, CSV_FOOD_NUTRIENT)
        print(f"food_nutrient: {fn_rows} rows in {t.elapsed():.2f}s")

        print("-" * 50)
        print(f"TOTAL: {n_rows + f_rows + fn_rows} rows in {grand.elapsed():.2f}s")

if __name__ == "__main__":
    asyncio.run(amain())
