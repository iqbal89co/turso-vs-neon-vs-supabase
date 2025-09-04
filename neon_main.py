import asyncio
import os
import time
from typing import Optional, List, Tuple

import pandas as pd
import logging

import psycopg
from psycopg import AsyncConnection
from psycopg.rows import tuple_row

from dotenv import load_dotenv

load_dotenv()

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class AsyncNeonDBImporter:
    def __init__(self, connection_string: str):
        """
        Initialize the Neon database importer.

        Args:
            connection_string (str): PostgreSQL connection string for Neon
                Format: postgresql://username:password@host:port/database?sslmode=require
        """
        self.connection_string = connection_string
        self.conn: Optional[AsyncConnection] = None

    async def connect(self):
        """Establish async connection to Neon database."""
        try:
            # row_factory not really needed, but set to tuple for consistent fetch behavior
            self.conn = await psycopg.AsyncConnection.connect(self.connection_string, row_factory=tuple_row)
            logger.info("Successfully connected to Neon database")
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            raise

    async def disconnect(self):
        """Close database connection."""
        if self.conn is not None and not self.conn.closed:
            await self.conn.close()
            logger.info("Database connection closed")

    async def create_tables(self):
        """Create tables if they don't exist."""
        create_tables_sql = """
        -- Create nutrient table
        CREATE TABLE IF NOT EXISTS nutrient (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255),
            unit_name VARCHAR(50),
            nutrient_nbr DECIMAL(10, 4),
            rank INTEGER
        );

        -- Create food table
        CREATE TABLE IF NOT EXISTS food (
            fdc_id INTEGER PRIMARY KEY,
            data_type VARCHAR(50),
            description TEXT,
            food_category_id INTEGER,
            publication_date DATE
        );

        -- Create food_nutrient table
        CREATE TABLE IF NOT EXISTS food_nutrient (
            id SERIAL PRIMARY KEY,
            fdc_id INTEGER,
            nutrient_id INTEGER,
            amount DECIMAL(10, 4),
            data_points INTEGER,
            derivation_id INTEGER,
            min DECIMAL(10, 4),
            max DECIMAL(10, 4),
            median DECIMAL(10, 4),
            footnote TEXT,
            min_year_acquired INTEGER,
            FOREIGN KEY (fdc_id) REFERENCES food(fdc_id),
            FOREIGN KEY (nutrient_id) REFERENCES nutrient(id)
        );
        """
        assert self.conn is not None, "Not connected"
        try:
            async with self.conn.cursor() as cur:
                await cur.execute(create_tables_sql)
            await self.conn.commit()
            logger.info("Tables created successfully")
        except Exception as e:
            logger.error(f"Failed to create tables: {e}")
            await self.conn.rollback()
            raise

    async def _read_csv_async(self, csv_file_path: str) -> pd.DataFrame:
        """Read CSV with pandas in a thread to avoid blocking the event loop."""
        logger.info(f"Reading CSV file: {csv_file_path}")
        df = await asyncio.to_thread(pd.read_csv, csv_file_path)
        # Replace NaNs with None for SQL NULL
        df = df.where(pd.notnull(df), None)
        return df

    @staticmethod
    def _prepare_values(df: pd.DataFrame) -> Tuple[List[str], List[Tuple]]:
        """Return sanitized column list and row tuples for insertion."""
        columns = df.columns.tolist()
        values: List[Tuple] = []
        for _, row in df.iterrows():
            row_values = []
            for val in row:
                # Normalize weird float values
                if val is None:
                    row_values.append(None)
                else:
                    s = str(val)
                    if s.lower() in ("inf", "-inf", "nan"):
                        row_values.append(None)
                    else:
                        row_values.append(val)
            values.append(tuple(row_values))
        return columns, values

    async def insert_csv_data(self, csv_file_path: str, table_name: str, batch_size: int = 1000) -> dict:
        """
        Insert data from CSV file into specified table with timing.

        Args:
            csv_file_path (str): Path to the CSV file
            table_name (str): Name of the target table
            batch_size (int): Number of rows to insert per batch

        Returns:
            dict: Statistics including timing and row count
        """
        start_time = time.perf_counter()

        # Validate table name
        valid_tables = ['food_nutrient', 'food', 'nutrient']
        if table_name not in valid_tables:
            raise ValueError(f"Table name must be one of: {valid_tables}")

        if not os.path.exists(csv_file_path):
            raise FileNotFoundError(f"CSV file not found: {csv_file_path}")

        assert self.conn is not None, "Not connected"

        try:
            # Read CSV (non-blocking)
            df = await self._read_csv_async(csv_file_path)
            total_rows = len(df)
            logger.info(f"Found {total_rows} rows in CSV file for table '{table_name}'")

            # Auto-increment 'id' columns should be excluded
            if table_name in ['food_nutrient', 'nutrient'] and 'id' in df.columns:
                df = df.drop(columns=['id'])

            columns, all_values = self._prepare_values(df)
            placeholders = ', '.join(['%s'] * len(columns))
            insert_sql = f"INSERT INTO {table_name} ({', '.join(columns)}) VALUES ({placeholders})"

            inserted_rows = 0
            batch_start_time = time.perf_counter()

            async with self.conn.cursor() as cur:
                for i in range(0, total_rows, batch_size):
                    batch = all_values[i:i + batch_size]
                    try:
                        await cur.executemany(insert_sql, batch)
                        inserted_rows += len(batch)

                        # Periodic progress log
                        if (i // batch_size) % 10 == 0 or i + batch_size >= total_rows:
                            elapsed = time.perf_counter() - batch_start_time
                            logger.info(
                                f"Inserted {inserted_rows}/{total_rows} rows "
                                f"({inserted_rows / max(total_rows,1) * 100:.1f}%) - {elapsed:.2f}s"
                            )

                    except Exception as batch_error:
                        logger.error(f"Batch error at rows {i}-{i+len(batch)-1}: {batch_error}")
                        logger.info("Falling back to row-by-row insertion for this batch...")

                        # Row-by-row fallback to isolate bad rows
                        for j, row_vals in enumerate(batch):
                            try:
                                await cur.execute(insert_sql, row_vals)
                                inserted_rows += 1
                            except Exception as row_error:
                                # Skip and log the problematic row
                                logger.warning(f"Skipping row {i + j}: {row_error}")
                                logger.debug(f"Problematic row data: {row_vals}")

                await self.conn.commit()

        except Exception as e:
            logger.error(f"Error inserting data: {e}")
            await self.conn.rollback()
            raise

        total_time = time.perf_counter() - start_time
        stats = {
            'table_name': table_name,
            'total_rows': total_rows,
            'inserted_rows': inserted_rows,
            'total_time_seconds': round(total_time, 2),
            'rows_per_second': round(inserted_rows / total_time if total_time > 0 else 0, 2),
            'batch_size': batch_size
        }

        logger.info("Data insertion completed:")
        logger.info(f"  Table: {table_name}")
        logger.info(f"  Rows inserted: {inserted_rows}")
        logger.info(f"  Total time: {stats['total_time_seconds']:.2f} seconds")
        logger.info(f"  Speed: {stats['rows_per_second']} rows/second")

        return stats


async def run_postgre():
    CONNECTION_STRING = os.getenv("DATABASE_NEON_URL")
    if not CONNECTION_STRING:
        raise RuntimeError("DATABASE_NEON_URL is not set")

    importer = AsyncNeonDBImporter(CONNECTION_STRING)

    try:
        await importer.connect()

        # Optional: create tables once
        # await importer.create_tables()

        csv_files = [
            ("data/nutrient.csv", "nutrient"),
            ("data/food.csv", "food"),
            ("data/food_nutrient.csv", "food_nutrient"),
        ]

        all_stats = []
        for path, table in csv_files:
            if os.path.exists(path):
                stats = await importer.insert_csv_data(path, table, batch_size=1000)
                all_stats.append(stats)
            else:
                logger.warning(f"CSV file not found: {path}")

        # Print summary
        print("\n" + "=" * 50)
        print("IMPORT SUMMARY")
        print("=" * 50)
        total_rows = sum(s['inserted_rows'] for s in all_stats)
        total_time = sum(s['total_time_seconds'] for s in all_stats)
        for s in all_stats:
            print(f"{s['table_name']:15} | {s['inserted_rows']:8} rows | {s['total_time_seconds']:6.2f}s | {s['rows_per_second']:8.2f} rows/s")
        print("-" * 50)
        print(f"{'TOTAL':15} | {total_rows:8} rows | {total_time:6.2f}s | {(total_rows/total_time if total_time > 0 else 0):8.2f} rows/s")

        # Save results to file
        os.makedirs("results", exist_ok=True)
        with open("results/neon.txt", "w") as f:
            f.write("\n" + "=" * 50 + "\n")
            f.write("IMPORT SUMMARY\n")
            f.write("=" * 50 + "\n")
            for s in all_stats:
                f.write(f"{s['table_name']:15} | {s['inserted_rows']:8} rows | {s['total_time_seconds']:6.2f}s | {s['rows_per_second']:8.2f} rows/s\n")
            f.write("-" * 50 + "\n")
            f.write(f"{'TOTAL':15} | {total_rows:8} rows | {total_time:6.2f}s | {(total_rows/total_time if total_time > 0 else 0):8.2f} rows/s\n")

    except Exception as e:
        logger.error(f"Script failed: {e}")
    finally:
        await importer.disconnect()


async def main():
    await run_postgre()


if __name__ == "__main__":
    import sys, asyncio
    if sys.platform.startswith("win"):
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
