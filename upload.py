import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from datetime import datetime
import io
import time

load_dotenv()


def create_gated_schema_and_table(engine):
    """
    Create the 'gated' schema and 'asins' table if they don't exist.
    
    Table structure:
    - asin: Primary key (unique product identifier)
    - created_at: Timestamp when ASIN was first added (set once)
    - updated_at: Timestamp when ASIN was last updated (auto-updated on upsert)
    """
    try:
        with engine.connect() as connection:
            # Create schema if it doesn't exist
            connection.execute(text('CREATE SCHEMA IF NOT EXISTS "gated"'))
            connection.commit()
            print("✅ Schema 'gated' checked/created successfully")
            
            # Create asins table
            create_table_query = text('''
                CREATE TABLE IF NOT EXISTS "gated".asins (
                    asin VARCHAR(20) PRIMARY KEY,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            connection.execute(create_table_query)
            connection.commit()
            print("✅ Table 'gated.asins' checked/created successfully")
            
    except SQLAlchemyError as e:
        print(f"❌ Error creating schema/table: {e}")
        raise


def upsert_asins_from_csv(csv_file, engine, batch_size=50000):
    """
    Ultra-fast ASIN upload using PostgreSQL COPY and bulk upsert.
    
    - Uses COPY for lightning-fast bulk insert into temp table
    - Single bulk upsert from temp table to main table
    - Processes 200K+ ASINs in seconds instead of hours
    
    Args:
        csv_file (str): Path to the CSV file containing ASINs
        engine: SQLAlchemy engine
        batch_size (int): Number of ASINs per batch (default: 50000)
    """
    start_time = time.time()
    
    try:
        print(f"\n📖 Reading CSV file: {csv_file}")
        
        # Read ASINs from CSV - efficient chunked reading
        df = pd.read_csv(csv_file, header=None, names=['asin'], dtype=str)
        df['asin'] = df['asin'].str.strip().str.upper()
        
        # Remove duplicates and empty values
        df = df[df['asin'].notna() & (df['asin'] != '')]
        df = df.drop_duplicates(subset=['asin'])
        
        total_asins = len(df)
        print(f"📊 Found {total_asins:,} unique ASINs")
        
        # Calculate number of batches
        num_batches = (total_asins + batch_size - 1) // batch_size
        print(f"📦 Processing in {num_batches} batch(es) of {batch_size:,} ASINs each")
        
        total_inserted = 0
        total_updated = 0
        
        # Process in batches
        for batch_num in range(num_batches):
            batch_start = time.time()
            start_idx = batch_num * batch_size
            end_idx = min(start_idx + batch_size, total_asins)
            batch_df = df.iloc[start_idx:end_idx]
            
            print(f"\n🔄 Batch {batch_num + 1}/{num_batches}: Processing {len(batch_df):,} ASINs...")
            
            # Get raw connection for COPY command
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                
                # Create temporary table for this batch
                cursor.execute('''
                    CREATE TEMP TABLE temp_asins_upload (
                        asin VARCHAR(20)
                    ) ON COMMIT DROP
                ''')
                
                # Use COPY for ultra-fast bulk insert into temp table
                buffer = io.StringIO()
                batch_df.to_csv(buffer, index=False, header=False)
                buffer.seek(0)
                
                cursor.copy_expert(
                    'COPY temp_asins_upload (asin) FROM STDIN WITH CSV',
                    buffer
                )
                
                print(f"   ⚡ Bulk loaded {len(batch_df):,} ASINs to temp table")
                
                # Get counts before upsert
                cursor.execute('SELECT COUNT(*) FROM temp_asins_upload')
                temp_count = cursor.fetchone()[0]
                
                cursor.execute('''
                    SELECT COUNT(*) 
                    FROM temp_asins_upload t
                    WHERE EXISTS (
                        SELECT 1 FROM "gated".asins a 
                        WHERE a.asin = t.asin
                    )
                ''')
                existing_count = cursor.fetchone()[0]
                new_count = temp_count - existing_count
                
                # Perform bulk upsert
                cursor.execute('''
                    INSERT INTO "gated".asins (asin, created_at, updated_at)
                    SELECT asin, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                    FROM temp_asins_upload
                    ON CONFLICT (asin) 
                    DO UPDATE SET updated_at = CURRENT_TIMESTAMP
                ''')
                
                raw_conn.commit()
                
                total_inserted += new_count
                total_updated += existing_count
                
                batch_time = time.time() - batch_start
                rate = len(batch_df) / batch_time if batch_time > 0 else 0
                
                print(f"   ✅ Batch complete: {new_count:,} new, {existing_count:,} updated")
                print(f"   ⚡ Speed: {rate:,.0f} ASINs/second | Time: {batch_time:.2f}s")
                
            finally:
                cursor.close()
                raw_conn.close()
        
        elapsed = time.time() - start_time
        overall_rate = total_asins / elapsed if elapsed > 0 else 0
        
        print(f"\n{'='*70}")
        print(f"✅ ASIN Upload Complete!")
        print(f"{'='*70}")
        print(f"   📥 New ASINs inserted: {total_inserted:,}")
        print(f"   🔄 Existing ASINs updated: {total_updated:,}")
        print(f"   📊 Total ASINs processed: {total_asins:,}")
        print(f"   ⚡ Overall speed: {overall_rate:,.0f} ASINs/second")
        print(f"   ⏱️  Total time: {elapsed:.2f} seconds ({elapsed/60:.1f} minutes)")
        print(f"{'='*70}")
        
        return total_inserted, total_updated
        
    except FileNotFoundError:
        print(f"❌ Error: CSV file not found: {csv_file}")
        raise
    except Exception as e:
        print(f"❌ Error upserting ASINs: {e}")
        raise


def main():
    """
    Main function to upload ASINs from CSV to the gated.asins table.
    """
    print("🚀 Starting ASIN Upload to 'gated' schema")
    print("=" * 70)
    
    # Database configuration from .env
    db_config = {
        'server_name': os.getenv('DB_HOST'),
        'server_port': int(os.getenv('DB_PORT', 5432)),
        'username': os.getenv('DB_USER'),
        'password': os.getenv('DB_PASSWORD'),
        'database_name': os.getenv('DB_NAME'),
        'ssl_mode': os.getenv('SSL_MODE'),
        'endpoint_id': os.getenv('DB_ENDPOINT_ID')
    }
    
    # Validate configuration
    if not all([db_config['server_name'], db_config['username'], 
                db_config['password'], db_config['database_name']]):
        print("❌ Error: Missing database configuration in .env file")
        return
    
    # Create database connection string
    connection_string = (
        f"postgresql+psycopg2://{db_config['username']}:{db_config['password']}@"
        f"{db_config['server_name']}:{db_config['server_port']}/{db_config['database_name']}"
        f"?sslmode={db_config['ssl_mode']}&options=endpoint%3D{db_config['endpoint_id']}"
    )
    
    try:
        # Create engine
        engine = create_engine(connection_string)
        print("✅ Database connection established")
        
        # Create schema and table
        create_gated_schema_and_table(engine)
        
        # Upload ASINs from CSV
        csv_file = '/Users/Tirhak/Documents/Github/STK/Random/results_all arts and craft.csv'
        inserted, updated = upsert_asins_from_csv(csv_file, engine)
        
        print(f"\n✅ Upload completed successfully!")
        print(f"🕐 Finished at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        
    except Exception as e:
        print(f"\n❌ Upload failed: {e}")
        raise


if __name__ == "__main__":
    main()
