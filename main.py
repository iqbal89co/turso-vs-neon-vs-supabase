from helpers.neon import NeonDBImporter
from helpers.sqlite import ingest, CREATE_TABLES_SQL, csv_files
import os
from dotenv import load_dotenv
from logging import getLogger
import libsql_client as libsql

load_dotenv()
logger = getLogger(__name__)

def run_postgre():
    CONNECTION_STRING = os.getenv("DATABASE_NEON_URL")
    
    # Initialize importer
    importer = NeonDBImporter(CONNECTION_STRING)
    
    try:
        # Connect to database
        importer.connect()
        
        # Create tables (optional - run once)
        # importer.create_tables()
        
        # Insert data from CSV files
        csv_files = [
            ("data/nutrient.csv", "nutrient"),
            ("data/food.csv", "food"),
            ("data/food_nutrient.csv", "food_nutrient")
        ]
        
        all_stats = []
        for csv_file, table_name in csv_files:
            if os.path.exists(csv_file):
                stats = importer.insert_csv_data(csv_file, table_name, batch_size=1000)
                all_stats.append(stats)
            else:
                logger.warning(f"CSV file not found: {csv_file}")
        
        # Print summary
        print("\n" + "="*50)
        print("IMPORT SUMMARY")
        print("="*50)
        total_rows = sum(stat['inserted_rows'] for stat in all_stats)
        total_time = sum(stat['total_time_seconds'] for stat in all_stats)
        
        for stat in all_stats:
            print(f"{stat['table_name']:15} | {stat['inserted_rows']:8} rows | {stat['total_time_seconds']:6.2f}s | {stat['rows_per_second']:8.2f} rows/s")
        
        print("-"*50)
        print(f"{'TOTAL':15} | {total_rows:8} rows | {total_time:6.2f}s | {total_rows/total_time if total_time > 0 else 0:8.2f} rows/s")
        
        # Save results to file
        with open("results/neon.txt", "w") as f:
            f.write("\n" + "="*50 + "\n")
            f.write("IMPORT SUMMARY\n")
            f.write("="*50 + "\n")
            total_rows = sum(stat['inserted_rows'] for stat in all_stats)
            total_time = sum(stat['total_time_seconds'] for stat in all_stats)
            
            for stat in all_stats:
                f.write(f"{stat['table_name']:15} | {stat['inserted_rows']:8} rows | {stat['total_time_seconds']:6.2f}s | {stat['rows_per_second']:8.2f} rows/s\n")
            
            f.write("-"*50 + "\n")
            f.write(f"{'TOTAL':15} | {total_rows:8} rows | {total_time:6.2f}s | {total_rows/total_time if total_time > 0 else 0:8.2f} rows/s\n")

        
    except Exception as e:
        logger.error(f"Script failed: {e}")
    finally:
        importer.disconnect()

def main():
    run_postgre()

if __name__ == "__main__":
    main()