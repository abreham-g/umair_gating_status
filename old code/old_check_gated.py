import os
import time
import random
import urllib.parse
import argparse
from typing import Dict, Tuple, List, Set
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
import requests
import hashlib
import hmac
from datetime import datetime
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

load_dotenv()

# ================== BASE CLIENT ==================
class ProductionSPAPI:
    def __init__(self, profile: str = "tirhak"):
        """
        Initialize SP-API client with credentials from specified profile.
        
        Args:
            profile (str): Either 'tirhak' or 'umair' to select credential set
        """
        self.profile = profile.lower()
        
        if self.profile == "tirhak":
            self.client_id = os.getenv('TIRHAK_CLIENT_ID')
            self.client_secret = os.getenv('TIRHAK_CLIENT_SECRET')
            self.refresh_token = os.getenv('TIRHAK_REFRESH_TOKEN')
            self.aws_access_key = os.getenv('TIRHAK_AWS_ACCESS_KEY_ID')
            self.aws_secret_key = os.getenv('TIRHAK_AWS_SECRET_ACCESS_KEY')
            self.seller_id = os.getenv('TIRHAK_SELLER_ID')
        elif self.profile == "umair":
            self.client_id = os.getenv('UMAIR_CLIENT_ID')
            self.client_secret = os.getenv('UMAIR_CLIENT_SECRET')
            self.refresh_token = os.getenv('UMAIR_REFRESH_TOKEN')
            self.aws_access_key = os.getenv('UMAIR_AWS_ACCESS_KEY_ID')
            self.aws_secret_key = os.getenv('UMAIR_AWS_SECRET_ACCESS_KEY')
            self.seller_id = os.getenv('UMAIR_SELLER_ID')
        else:
            raise ValueError(f"Invalid profile '{profile}'. Must be 'tirhak' or 'umair'")

        self.endpoint = os.getenv('SP_API_ENDPOINT', 'https://sellingpartnerapi-na.amazon.com')
        self.marketplace_id = os.getenv('AMAZON_MARKETPLACE_ID', 'ATVPDKIKX0DER')
        self.region = 'us-east-1'
        
        # Token caching
        self._access_token = None
        self._token_expiry = 0
        self._token_lock = threading.Lock()
        
        self._validate_credentials()

    def _validate_credentials(self):
        required = {
            'client_id': self.client_id,
            'client_secret': self.client_secret,
            'refresh_token': self.refresh_token,
            'aws_access_key': self.aws_access_key,
            'aws_secret_key': self.aws_secret_key,
            'seller_id': self.seller_id
        }
        missing = [k for k, v in required.items() if not v]
        if missing:
            raise ValueError(f"Missing required credentials for profile '{self.profile}': {missing}")
        print(f"✅ Credentials validated for profile: {self.profile.upper()}")

    def get_access_token(self):
        with self._token_lock:
            # Return cached token if still valid (with 5-minute buffer)
            if self._access_token and time.time() < self._token_expiry - 300:
                return self._access_token
            
            # Fetch new token
            url = "https://api.amazon.com/auth/o2/token"
            payload = {
                'grant_type': 'refresh_token',
                'refresh_token': self.refresh_token,
                'client_id': self.client_id,
                'client_secret': self.client_secret
            }
            r = requests.post(url, data=payload, headers={'Content-Type': 'application/x-www-form-urlencoded'})
            r.raise_for_status()
            token_data = r.json()
            self._access_token = token_data['access_token']
            # Amazon tokens typically expire in 3600 seconds (1 hour)
            self._token_expiry = time.time() + token_data.get('expires_in', 3600)
            return self._access_token

    def _sign_request(self, method, url, headers, payload):
        parsed = urllib.parse.urlparse(url)
        host, path, query = parsed.netloc, parsed.path, parsed.query
        t = datetime.utcnow()
        amz_date = t.strftime('%Y%m%dT%H%M%SZ')
        date_stamp = t.strftime('%Y%m%d')

        canonical_headers_dict = {'host': host, 'x-amz-date': amz_date}
        if 'x-amz-access-token' in headers:
            canonical_headers_dict['x-amz-access-token'] = headers['x-amz-access-token']
        sorted_headers = sorted(canonical_headers_dict.items())
        canonical_headers = '\n'.join([f'{k}:{v}' for k, v in sorted_headers]) + '\n'
        signed_headers = ';'.join([k for k, _ in sorted_headers])

        payload_hash = hashlib.sha256((payload or '').encode('utf-8')).hexdigest()
        canonical_request = f'{method}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}'

        algorithm = 'AWS4-HMAC-SHA256'
        scope = f'{date_stamp}/{self.region}/execute-api/aws4_request'
        string_to_sign = f'{algorithm}\n{amz_date}\n{scope}\n{hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()}'

        def sign(key, msg):
            return hmac.new(key, msg.encode('utf-8'), hashlib.sha256).digest()

        k_date = sign(('AWS4' + self.aws_secret_key).encode('utf-8'), date_stamp)
        k_region = sign(k_date, self.region)
        k_service = sign(k_region, 'execute-api')
        k_signing = sign(k_service, 'aws4_request')
        signature = hmac.new(k_signing, string_to_sign.encode('utf-8'), hashlib.sha256).hexdigest()
        headers['x-amz-date'] = amz_date
        headers['Authorization'] = f'{algorithm} Credential={self.aws_access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}'
        return headers

    def make_request(self, endpoint_path, method='GET', payload='', params=None):
        access_token = self.get_access_token()
        url = f"{self.endpoint}{endpoint_path}"
        if params:
            url += "?" + urllib.parse.urlencode(params, doseq=True)

        headers = {
            'x-amz-access-token': access_token,
            'Content-Type': 'application/json',
            'User-Agent': 'GatingChecker/2.0'
        }
        signed = self._sign_request(method, url, headers, payload or '')

        r = requests.get(url, headers=signed) if method == 'GET' else requests.post(url, headers=signed, data=payload)
        if not r.ok:
            raise requests.HTTPError(f"{r.status_code} {r.reason}: {r.text}", response=r)
        return r.json() if r.text.strip() else {}

    def get_listings_restrictions(self, asin: str, condition_type: str = "new_new"):
        params = {
            "asin": asin,
            "sellerId": self.seller_id,
            "marketplaceIds": [self.marketplace_id],
            "conditionType": condition_type
        }
        return self.make_request("/listings/2021-08-01/restrictions", method="GET", params=params)

# ================== GATING CLASSIFICATION ==================
def classify_restrictions(resp: Dict) -> Tuple[str, str, str]:
    """
    Returns (status, reason_code, approval_link)
    status: UNGATED | SOFT_GATED | HARD_GATED | NOT_FOUND | ERROR
    """
    try:
        restrictions = resp.get("restrictions", [])
        if not restrictions:
            return ("UNGATED", "", "")
        r = restrictions[0]
        reasons = r.get("reasons", [])
        if not reasons:
            return ("HARD_GATED", "UNKNOWN", "")
        reason = reasons[0]
        code = (reason.get("reasonCode") or "").upper()
        links = reason.get("links") or []
        link = links[0].get("resource") if links else ""
        if code == "APPROVAL_REQUIRED":
            return ("SOFT_GATED", code, link)
        if code == "NOT_ELIGIBLE":
            return ("HARD_GATED", code, "")
        if code == "ASIN_NOT_FOUND":
            return ("NOT_FOUND", code, "")
        return ("HARD_GATED", code or "UNKNOWN", link)
    except Exception as e:
        return ("ERROR", f"PARSE_ERROR:{e}", "")

# ================== DATABASE OPERATIONS ==================
def get_db_engine():
    """Create and return SQLAlchemy engine for database connection."""
    connection_string = (
        f"postgresql+psycopg2://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@"
        f"{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
        f"?sslmode={os.getenv('SSL_MODE')}&options=endpoint%3D{os.getenv('DB_ENDPOINT_ID')}"
    )
    return create_engine(connection_string)

def create_results_table(engine, schema_name: str, table_name: str):
    """
    Create results table if it doesn't exist.
    
    Table structure:
    - asin: Primary key
    - status: UNGATED | SOFT_GATED | HARD_GATED | NOT_FOUND | ERROR
    - reason_code: Specific reason code from API
    - approval_link: Link to approval page (if soft gated)
    - checked_at: Timestamp when check was performed
    """
    try:
        with engine.connect() as connection:
            # Create schema if it doesn't exist
            connection.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}"'))
            connection.commit()
            
            create_table_query = text(f'''
                CREATE TABLE IF NOT EXISTS "{schema_name}".{table_name} (
                    asin VARCHAR(20) PRIMARY KEY,
                    status VARCHAR(20) NOT NULL,
                    reason_code VARCHAR(100),
                    approval_link TEXT,
                    checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            connection.execute(create_table_query)
            connection.commit()
            print(f"✅ Table '{schema_name}.{table_name}' checked/created successfully")
    except SQLAlchemyError as e:
        print(f"❌ Error creating table: {e}")
        raise

def read_asins_from_db(engine, schema_name: str, table_name: str) -> List[str]:
    """Read all ASINs from input table."""
    try:
        with engine.connect() as connection:
            query = text(f'SELECT asin FROM "{schema_name}".{table_name} ORDER BY asin')
            result = connection.execute(query)
            asins = [row[0].strip().upper() for row in result.fetchall()]
            return asins
    except SQLAlchemyError as e:
        print(f"❌ Error reading ASINs from database: {e}")
        raise

def read_processed_asins(engine, schema_name: str, table_name: str) -> Set[str]:
    """Read ASINs that have already been processed from results table."""
    try:
        with engine.connect() as connection:
            query = text(f'SELECT asin FROM "{schema_name}".{table_name}')
            result = connection.execute(query)
            return {row[0].strip().upper() for row in result.fetchall()}
    except SQLAlchemyError as e:
        # Table might not exist yet
        return set()

def upsert_result(engine, schema_name: str, table_name: str, asin: str, status: str, reason_code: str, approval_link: str):
    """Insert or update a single result in the database."""
    try:
        with engine.connect() as connection:
            upsert_query = text(f'''
                INSERT INTO "{schema_name}".{table_name} (asin, status, reason_code, approval_link, checked_at)
                VALUES (:asin, :status, :reason_code, :approval_link, CURRENT_TIMESTAMP)
                ON CONFLICT (asin) 
                DO UPDATE SET
                    status = EXCLUDED.status,
                    reason_code = EXCLUDED.reason_code,
                    approval_link = EXCLUDED.approval_link,
                    checked_at = CURRENT_TIMESTAMP
            ''')
            connection.execute(upsert_query, {
                'asin': asin,
                'status': status,
                'reason_code': reason_code,
                'approval_link': approval_link
            })
            connection.commit()
    except SQLAlchemyError as e:
        print(f"❌ Error upserting result for {asin}: {e}")

# ================== PROCESSING LOGIC ==================
def backoff_sleep(base_delay: float, attempt: int):
    """Exponential backoff with jitter."""
    sleep_s = min(10.0, (2 ** attempt) * base_delay) + random.uniform(0, base_delay)
    time.sleep(sleep_s)

def process_single_asin(api: ProductionSPAPI, asin: str, condition: str, base_delay: float, max_retries: int) -> Tuple[str, str, str, str]:
    """Process a single ASIN with retry logic. Returns (asin, status, reason_code, approval_link)"""
    attempt = 0
    while True:
        try:
            resp = api.get_listings_restrictions(asin=asin, condition_type=condition)
            status, code, link = classify_restrictions(resp)
            time.sleep(base_delay)  # polite throttle
            return (asin, status, code, link)
        except requests.HTTPError as e:
            status_code = e.response.status_code if e.response is not None else 0
            # Retry on throttling or transient server errors
            if status_code in (429, 500, 502, 503, 504) and attempt < max_retries:
                attempt += 1
                backoff_sleep(base_delay, attempt)
                continue
            # Permanent error: return error status
            time.sleep(base_delay)
            return (asin, "ERROR", f"HTTP_{status_code}", "")
        except Exception as e:
            if attempt < max_retries:
                attempt += 1
                backoff_sleep(base_delay, attempt)
                continue
            time.sleep(base_delay)
            return (asin, "ERROR", type(e).__name__, "")

def process_database(profile: str):
    """
    Main function to process ASINs from database.
    
    Args:
        profile (str): Either 'tirhak' or 'umair' to select credential set and output table
    """
    start_time = time.time()
    
    # Load configuration from environment
    condition = os.getenv('ASIN_CONDITION', 'new_new')
    base_delay = float(os.getenv('REQ_DELAY_SECONDS', '0.22'))
    max_retries = int(os.getenv('MAX_RETRIES', '6'))
    max_workers = int(os.getenv('MAX_WORKERS', '5'))
    
    # Load table configuration from environment
    schema_name = os.getenv('DB_SCHEMA', 'gated')
    input_table = os.getenv('INPUT_TABLE', 'asins')
    
    profile = profile.lower()
    # Get output table name based on profile
    if profile == 'tirhak':
        output_table = os.getenv('TIRHAK_OUTPUT_TABLE', 'tirhak')
    elif profile == 'umair':
        output_table = os.getenv('UMAIR_OUTPUT_TABLE', 'umair')
    else:
        raise ValueError(f"Invalid profile '{profile}'. Must be 'tirhak' or 'umair'")
    
    print(f"\n{'='*70}")
    print(f"🚀 Starting Gating Check - Profile: {profile.upper()}")
    print(f"{'='*70}")
    
    # Initialize API client
    api = ProductionSPAPI(profile=profile)
    
    # Initialize database
    engine = get_db_engine()
    print("✅ Database connection established")
    
    # Create results table
    create_results_table(engine, schema_name, output_table)
    
    # Read ASINs from input table
    asins = read_asins_from_db(engine, schema_name, input_table)
    if not asins:
        print(f"❌ No ASINs found in {schema_name}.{input_table} table")
        return
    
    # Read already processed ASINs
    processed = read_processed_asins(engine, schema_name, output_table)
    to_do = [a for a in asins if a not in processed]
    
    print(f"\n{'='*70}")
    print(f"📊 Processing Summary:")
    print(f"   📥 Total ASINs in database: {len(asins)}")
    print(f"   ⏭️  Already processed: {len(processed)}")
    print(f"   🚀 To check now: {len(to_do)}")
    print(f"   ⚙️  Max concurrent workers: {max_workers}")
    print(f"   ⏱️  Rate limit delay: {base_delay}s per request")
    print(f"   🔄 Max retries: {max_retries}")
    print(f"   📝 Condition type: {condition}")
    print(f"   📂 Input table: {schema_name}.{input_table}")
    print(f"   💾 Output table: {schema_name}.{output_table}")
    print(f"{'='*70}\n")
    
    if not to_do:
        print("✅ All ASINs already processed!")
        return
    
    completed_count = 0
    write_lock = threading.Lock()
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_asin = {
            executor.submit(process_single_asin, api, asin, condition, base_delay, max_retries): asin 
            for asin in to_do
        }
        
        # Process completed futures as they finish
        for future in as_completed(future_to_asin):
            asin, status, code, link = future.result()
            
            # Thread-safe write to database
            with write_lock:
                upsert_result(engine, schema_name, output_table, asin, status, code, link)
                completed_count += 1
                
                # Calculate progress
                elapsed = time.time() - start_time
                rate = completed_count / elapsed if elapsed > 0 else 0
                remaining = len(to_do) - completed_count
                eta_seconds = remaining / rate if rate > 0 else 0
                eta_min = int(eta_seconds / 60)
                
                print(f"[{completed_count}/{len(to_do)}] {asin}: {status}{' ('+code+')' if code else ''} | "
                      f"Rate: {rate:.2f}/s | ETA: {eta_min}m {int(eta_seconds % 60)}s")

    elapsed_total = time.time() - start_time
    print(f"\n{'='*70}")
    print(f"✅ Finished processing {len(to_do)} ASINs")
    print(f"⏱️  Total runtime: {int(elapsed_total / 60)}m {int(elapsed_total % 60)}s")
    print(f"📊 Average rate: {len(to_do) / elapsed_total:.2f} ASINs/second")
    print(f"💾 Results saved to: {schema_name}.{output_table}")
    print(f"{'='*70}\n")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description='Amazon Gating Checker - Database Version',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Check gating status using Tirhak credentials
  python check_gated_db.py --profile tirhak
  
  # Check gating status using Umair credentials
  python check_gated_db.py --profile umair
  
Input:  ASINs are read from table specified in INPUT_TABLE env variable
Output: Results saved to table specified in TIRHAK_OUTPUT_TABLE or UMAIR_OUTPUT_TABLE env variable
        """
    )
    parser.add_argument(
        '--profile',
        type=str,
        required=True,
        choices=['tirhak', 'umair'],
        help='SP-API credential profile to use (determines output table)'
    )
    
    args = parser.parse_args()
    
    try:
        process_database(profile=args.profile)
    except KeyboardInterrupt:
        print("\n\n⚠️  Process interrupted by user")
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        raise