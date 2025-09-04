import psycopg2
import pandas as pd
import time
import os
from typing import Optional
import logging

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class NeonDBImporter:
    def __init__(self, connection_string: str):
        """
        Initialize the Neon database importer.
        
        Args:
            connection_string (str): PostgreSQL connection string for Neon
                Format: postgresql://username:password@host:port/database?sslmode=require
        """
        self.connection_string = connection_string
        self.connection = None
    
    def connect(self):
        """Establish connection to Neon database."""
        try:
            self.connection = psycopg2.connect(self.connection_string)
            logger.info("Successfully connected to Neon database")
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            raise
    
    def disconnect(self):
        """Close database connection."""
        if self.connection:
            self.connection.close()
            logger.info("Database connection closed")
    
    def create_tables(self):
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
        
        try:
            with self.connection.cursor() as cursor:
                cursor.execute(create_tables_sql)
                self.connection.commit()
                logger.info("Tables created successfully")
        except Exception as e:
            logger.error(f"Failed to create tables: {e}")
            self.connection.rollback()
            raise
    
    def insert_csv_data(self, csv_file_path: str, table_name: str, batch_size: int = 1000) -> dict:
        """
        Insert data from CSV file into specified table with timing.
        
        Args:
            csv_file_path (str): Path to the CSV file
            table_name (str): Name of the target table
            batch_size (int): Number of rows to insert per batch
            
        Returns:
            dict: Statistics including timing and row count
        """
        start_time = time.time()
        
        # Validate table name
        valid_tables = ['food_nutrient', 'food', 'nutrient']
        if table_name not in valid_tables:
            raise ValueError(f"Table name must be one of: {valid_tables}")
        
        # Check if file exists
        if not os.path.exists(csv_file_path):
            raise FileNotFoundError(f"CSV file not found: {csv_file_path}")
        
        try:
            # Read CSV file
            logger.info(f"Reading CSV file: {csv_file_path}")
            df = pd.read_csv(csv_file_path)
            total_rows = len(df)
            logger.info(f"Found {total_rows} rows in CSV file")
            
            # Replace NaN values with None for proper NULL insertion
            df = df.where(pd.notnull(df), None)
            
            # Get column names and create insert query
            columns = df.columns.tolist()
            placeholders = ', '.join(['%s'] * len(columns))
            
            # Handle auto-increment ID columns
            if table_name in ['food_nutrient', 'nutrient'] and 'id' in columns:
                # Remove id column for auto-increment tables
                df = df.drop('id', axis=1)
                columns = df.columns.tolist()
                placeholders = ', '.join(['%s'] * len(columns))
            
            insert_query = f"""
                INSERT INTO {table_name} ({', '.join(columns)})
                VALUES ({placeholders})
            """
            
            # Insert data in batches
            inserted_rows = 0
            batch_start_time = time.time()
            
            with self.connection.cursor() as cursor:
                for i in range(0, total_rows, batch_size):
                    batch_df = df.iloc[i:i+batch_size]
                    values = []
                    
                    # Convert each row to tuple with proper type handling
                    for _, row in batch_df.iterrows():
                        row_values = []
                        for val in row:
                            if pd.isna(val) or val is None:
                                row_values.append(None)
                            elif isinstance(val, (int, float)) and str(val) in ['inf', '-inf', 'nan']:
                                row_values.append(None)
                            else:
                                row_values.append(val)
                        values.append(tuple(row_values))
                    
                    try:
                        cursor.executemany(insert_query, values)
                        inserted_rows += len(values)
                        
                        # Log progress
                        if i % (batch_size * 10) == 0:
                            elapsed = time.time() - batch_start_time
                            logger.info(f"Inserted {inserted_rows}/{total_rows} rows ({inserted_rows/total_rows*100:.1f}%) - {elapsed:.2f}s")
                    
                    except Exception as batch_error:
                        logger.error(f"Error in batch starting at row {i}: {batch_error}")
                        logger.info("Attempting row-by-row insertion for this batch...")
                        
                        # Try inserting row by row for this batch to identify problematic rows
                        for j, single_value in enumerate(values):
                            try:
                                cursor.execute(insert_query.replace('VALUES (%s)', 'VALUES %s'), (single_value,))
                                inserted_rows += 1
                            except Exception as row_error:
                                logger.warning(f"Skipping row {i+j}: {row_error}")
                                logger.debug(f"Problematic row data: {single_value}")
                
                self.connection.commit()
                
        except Exception as e:
            logger.error(f"Error inserting data: {e}")
            self.connection.rollback()
            raise
        
        end_time = time.time()
        total_time = end_time - start_time
        
        # Calculate statistics
        stats = {
            'table_name': table_name,
            'total_rows': total_rows,
            'inserted_rows': inserted_rows,
            'total_time_seconds': round(total_time, 2),
            'rows_per_second': round(inserted_rows / total_time if total_time > 0 else 0, 2),
            'batch_size': batch_size
        }
        
        logger.info(f"Data insertion completed:")
        logger.info(f"  Table: {table_name}")
        logger.info(f"  Rows inserted: {inserted_rows}")
        logger.info(f"  Total time: {total_time:.2f} seconds")
        logger.info(f"  Speed: {stats['rows_per_second']} rows/second")
        
        return stats