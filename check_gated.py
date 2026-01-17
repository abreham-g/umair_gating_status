import os
import time
import random
import urllib.parse
import argparse
from typing import Dict, Tuple, List, Set
from concurrent.futures import ThreadPoolExecutor
import threading
from queue import Queue
import requests
from requests.adapters import HTTPAdapter
import hashlib
import hmac
from datetime import datetime
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from psycopg2.extras import execute_values

load_dotenv()

# ================== BASE CLIENT ==================
class ProductionSPAPI:
    def __init__(self, profile: str = "tirhak", pool_maxsize: int = 10, timeout_seconds: float = 30.0):
        """
        Initialize SP-API client with credentials from specified profile.
        
        Args:
            profile (str): Either 'tirhak' or 'umair' to select credential set
        """
        self.profile = profile.lower()
        self._pool_maxsize = int(pool_maxsize) if pool_maxsize and pool_maxsize > 0 else 10
        self._timeout_seconds = float(timeout_seconds) if timeout_seconds and timeout_seconds > 0 else 30.0
        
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

        self._session_local = threading.local()
        
        self._validate_credentials()

    def _get_session(self) -> requests.Session:
        sess = getattr(self._session_local, "session", None)
        if sess is None:
            sess = requests.Session()
            adapter = HTTPAdapter(pool_connections=self._pool_maxsize, pool_maxsize=self._pool_maxsize)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            self._session_local.session = sess
        return sess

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
            token_max_retries = int(os.getenv('TOKEN_MAX_RETRIES', '3'))
            token_retry_base_delay = float(os.getenv('TOKEN_RETRY_BASE_DELAY_SECONDS', '1.0'))

            last_exc: Exception = None
            for attempt in range(token_max_retries):
                try:
                    r = requests.post(
                        url,
                        data=payload,
                        headers={'Content-Type': 'application/x-www-form-urlencoded'},
                        timeout=self._timeout_seconds,
                    )
                    r.raise_for_status()
                    token_data = r.json()
                    self._access_token = token_data['access_token']
                    # Amazon tokens typically expire in 3600 seconds (1 hour)
                    self._token_expiry = time.time() + token_data.get('expires_in', 3600)
                    return self._access_token
                except Exception as e:
                    last_exc = e
                    if attempt < (token_max_retries - 1):
                        sleep_s = min(10.0, (2 ** attempt) * token_retry_base_delay)
                        time.sleep(sleep_s)
                        continue
                    raise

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

        session = self._get_session()
        r = session.request(
            method,
            url,
            headers=signed,
            data=None if method == 'GET' else payload,
            timeout=self._timeout_seconds,
        )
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
    pool_size = int(os.getenv('DB_POOL_SIZE', '5'))
    max_overflow = int(os.getenv('DB_MAX_OVERFLOW', '10'))
    pool_timeout = int(os.getenv('DB_POOL_TIMEOUT_SECONDS', '30'))
    pool_recycle = int(os.getenv('DB_POOL_RECYCLE_SECONDS', '1800'))
    return create_engine(
        connection_string,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout,
        pool_recycle=pool_recycle,
        pool_pre_ping=True,
    )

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
                CREATE TABLE IF NOT EXISTS "{schema_name}"."{table_name}" (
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

def get_asin_counts(engine, schema_name: str, input_table: str, output_table: str) -> Tuple[int, int, int]:
    """Return (total_input, total_processed, total_to_do) using DB-side counts."""
    with engine.connect() as connection:
        total_input = connection.execute(
            text(f'SELECT COUNT(*) FROM "{schema_name}"."{input_table}"')
        ).scalar_one()
        total_processed = connection.execute(
            text(f'SELECT COUNT(*) FROM "{schema_name}"."{output_table}"')
        ).scalar_one()
        total_to_do = connection.execute(
            text(
                f'''SELECT COUNT(*)
                    FROM "{schema_name}"."{input_table}" i
                    WHERE NOT EXISTS (
                        SELECT 1 FROM "{schema_name}"."{output_table}" o WHERE o.asin = i.asin
                    )'''
            )
        ).scalar_one()
        return int(total_input), int(total_processed), int(total_to_do)

def iter_unprocessed_asins_paged(engine, schema_name: str, input_table: str, output_table: str, page_size: int = 10000):
     page_size = int(page_size) if page_size and page_size > 0 else 10000
     last_asin = ""
     while True:
         with engine.connect() as connection:
             rows = connection.execute(
                 text(
                     f'''SELECT i.asin
                         FROM "{schema_name}"."{input_table}" i
                         WHERE i.asin > :last_asin
                         AND NOT EXISTS (
                             SELECT 1 FROM "{schema_name}"."{output_table}" o WHERE o.asin = i.asin
                         )
                         ORDER BY i.asin
                         LIMIT :limit
                     '''
                 ),
                 {"last_asin": last_asin, "limit": page_size},
             ).fetchall()

         if not rows:
             break

         for row in rows:
             asin = row[0].strip().upper()
             last_asin = asin
             yield asin

def upsert_results_batch_fast(raw_connection, schema_name: str, table_name: str, rows: List[Dict[str, str]]):
    """Insert or update multiple results using a single multi-row VALUES statement (faster than executemany)."""
    if not rows:
        return

    values = [
        (
            row.get('asin'),
            row.get('status'),
            row.get('reason_code'),
            row.get('approval_link'),
        )
        for row in rows
    ]

    query = f'''
        INSERT INTO "{schema_name}"."{table_name}" (asin, status, reason_code, approval_link, checked_at)
        VALUES %s
        ON CONFLICT (asin)
        DO UPDATE SET
            status = EXCLUDED.status,
            reason_code = EXCLUDED.reason_code,
            approval_link = EXCLUDED.approval_link,
            checked_at = CURRENT_TIMESTAMP
    '''

    with raw_connection.cursor() as cur:
        execute_values(
            cur,
            query,
            values,
            template='(%s,%s,%s,%s,CURRENT_TIMESTAMP)',
        )
    raw_connection.commit()

# ================== ETL CONFIG TABLE UPDATES ==================
def update_etl_config_table(engine, schema_name: str, table_name: str):
    """
    Update two ETL config tables simultaneously with different requirements:
    1. config.tirhak_keepa_download: Only update last_etl_run column for existing records
    2. config.tirhak_gating_config: Update both tablename and updated_at columns
    
    Args:
        engine: SQLAlchemy engine
        schema_name: Schema of the table that was processed
        table_name: Table that was processed (without schema prefix)
    """
    try:
        with engine.connect() as connection:
            current_time = datetime.utcnow()
            full_table_name = f'{schema_name}.{table_name}'
            
            print(f"\n{'='*70}")
            print("UPDATING ETL CONFIG TABLES")
            print(f"{'='*70}")
            
            # ================== UPDATE CONFIG.TIRHAK_KEEPA_DOWNLOAD ==================
            keepa_etl_table = os.getenv('ETL_CONFIG_TABLE', 'config.tirhak_keepa_download')
            try:
                if '.' in keepa_etl_table:
                    keepa_schema, keepa_table = keepa_etl_table.split('.', 1)
                else:
                    keepa_schema, keepa_table = 'config', keepa_etl_table
                
                # Check if table exists
                table_exists = connection.execute(text(f'''
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables 
                        WHERE table_schema = :schema 
                        AND table_name = :table
                    )
                '''), {'schema': keepa_schema, 'table': keepa_table}).scalar_one()
                
                if table_exists:
                    # Check if there are any records in the table
                    has_records = connection.execute(text(f'''
                        SELECT EXISTS (SELECT 1 FROM "{keepa_schema}"."{keepa_table}" LIMIT 1)
                    ''')).scalar_one()
                    
                    if has_records:
                        # Update only last_etl_run for the first existing record
                        update_keepa_query = text(f'''
                            UPDATE "{keepa_schema}"."{keepa_table}"
                            SET last_etl_run = :last_etl_run
                            WHERE id = (
                                SELECT id FROM "{keepa_schema}"."{keepa_table}" 
                                ORDER BY id 
                                LIMIT 1
                            );
                        ''')
                        
                        connection.execute(update_keepa_query, {
                            'last_etl_run': current_time
                        })
                        
                        print(f"✅ Updated {keepa_schema}.{keepa_table}")
                        print(f"   Updated column: last_etl_run = {current_time}")
                        print(f"   Note: Only updated the first existing record")
                    else:
                        print(f"⚠️  Table {keepa_schema}.{keepa_table} exists but has no records, skipping...")
                else:
                    print(f"⚠️  Table {keepa_schema}.{keepa_table} does not exist, skipping...")
                    
            except Exception as keepa_error:
                print(f"❌ Failed to update {keepa_etl_table}: {keepa_error}")
            # ================== UPDATE CONFIG.TIRHAK_KEEPA_DOWNLOAD ==================
            # ================== UPDATE CONFIG.TIRHAK_GATING_CONFIG ==================
            gating_etl_table = os.getenv('ETL_GATING_CONFIG_TABLE', 'config.umair_gating_config')
            try:
                if '.' in gating_etl_table:
                    gating_schema, gating_table = gating_etl_table.split('.', 1)
                else:
                    gating_schema, gating_table = 'config', gating_etl_table
                
                # Check if table exists
                table_exists = connection.execute(text(f'''
                    SELECT EXISTS (
                        SELECT FROM information_schema.tables 
                        WHERE table_schema = :schema 
                        AND table_name = :table
                    )
                '''), {'schema': gating_schema, 'table': gating_table}).scalar_one()
                
                if table_exists:
                    # Update or insert tablename and updated_at
                    update_gating_query = text(f'''
                        INSERT INTO "{gating_schema}"."{gating_table}" (tablename, updated_at)
                        VALUES (:tablename, :updated_at)
                        ON CONFLICT (tablename) 
                        DO UPDATE SET updated_at = EXCLUDED.updated_at;
                    ''')
                    
                    connection.execute(update_gating_query, {
                        'tablename': full_table_name,
                        'updated_at': current_time
                    })
                    
                    print(f"✅ Updated {gating_schema}.{gating_table}")
                    print(f"   Table: {full_table_name}")
                    print(f"   Updated columns: tablename = {full_table_name}, updated_at = {current_time}")
                else:
                    print(f"⚠️  Table {gating_schema}.{gating_table} does not exist, skipping...")
                    
            except Exception as gating_error:
                print(f"❌ Failed to update {gating_etl_table}: {gating_error}")
            
            connection.commit()
            
            print(f"\n📊 ETL Update Summary:")
            print(f"   • {keepa_etl_table}: Updated last_etl_run (first record only)")
            print(f"   • {gating_etl_table}: Updated tablename and updated_at")
            print(f"   • Timestamp: {current_time}")
            print(f"{'='*70}")
            
    except Exception as e:
        print(f"\n⚠️  Error updating ETL config tables: {e}")
        # Don't raise - we don't want to fail the main process

# ================== PROCESSING LOGIC ==================
def backoff_sleep(base_delay: float, attempt: int):
    """Exponential backoff with jitter."""
    sleep_s = min(10.0, (2 ** attempt) * base_delay) + random.uniform(0, base_delay)
    time.sleep(sleep_s)

class RateLimiter:
    def __init__(self, max_rps: float):
        self._min_interval = 1.0 / float(max_rps)
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self):
        while True:
            with self._lock:
                now = time.monotonic()
                wait_s = self._next_allowed - now
                if wait_s <= 0:
                    self._next_allowed = now + self._min_interval
                    return
            time.sleep(min(wait_s, 0.25))

def process_single_asin(
    api: ProductionSPAPI,
    asin: str,
    condition: str,
    base_delay: float,
    max_retries: int,
    rate_limiter: RateLimiter = None,
    metrics: Dict = None,
    metrics_lock: threading.Lock = None,
) -> Tuple[str, str, str, str]:
    """Process a single ASIN with retry logic. Returns (asin, status, reason_code, approval_link)"""
    if not asin or len(asin) != 10 or (not asin.isalnum()):
        if metrics is not None and metrics_lock is not None:
            with metrics_lock:
                metrics['http_other'] += 1
        return (asin or "", "ERROR", "INVALID_ASIN", "")

    attempt = 0
    while True:
        try:
            if rate_limiter is not None:
                rate_limiter.acquire()

            t0 = time.perf_counter()
            resp = api.get_listings_restrictions(asin=asin, condition_type=condition)
            status, code, link = classify_restrictions(resp)

            dt = time.perf_counter() - t0
            if metrics is not None and metrics_lock is not None:
                with metrics_lock:
                    metrics['api_calls'] += 1
                    metrics['api_seconds'] += dt
                    metrics['retries'] += attempt

            if rate_limiter is None:
                time.sleep(base_delay)  # polite throttle
            return (asin, status, code, link)
        except requests.HTTPError as e:
            status_code = e.response.status_code if e.response is not None else 0

            if metrics is not None and metrics_lock is not None:
                with metrics_lock:
                    metrics['http_errors'] += 1
                    if status_code == 429:
                        metrics['http_429'] += 1
                    elif status_code in (500, 502, 503, 504):
                        metrics['http_5xx'] += 1
                    else:
                        metrics['http_other'] += 1
            # Retry on throttling or transient server errors
            if status_code in (429, 500, 502, 503, 504) and attempt < max_retries:
                attempt += 1
                backoff_sleep(base_delay, attempt)
                continue
            # Permanent error: return error status
            time.sleep(base_delay)
            return (asin, "ERROR", f"HTTP_{status_code}", "")
        except Exception as e:
            if metrics is not None and metrics_lock is not None:
                with metrics_lock:
                    metrics['exceptions'] += 1
            if attempt < max_retries:
                attempt += 1
                backoff_sleep(base_delay, attempt)
                continue
            time.sleep(base_delay)
            return (asin, "ERROR", type(e).__name__, "")

def process_database(profile: str, limit: int = None):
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
    req_timeout = float(os.getenv('REQ_TIMEOUT_SECONDS', '30'))

    asin_fetch_size = int(os.getenv('ASIN_FETCH_SIZE', '10000'))
    db_batch_size = int(os.getenv('DB_UPSERT_BATCH_SIZE', '200'))
    db_flush_seconds = float(os.getenv('DB_UPSERT_FLUSH_SECONDS', '2'))
    log_every_n = int(os.getenv('LOG_EVERY_N', '1'))

    global_max_rps = float(os.getenv('GLOBAL_MAX_RPS', '0'))
    
    # Load table configuration from environment
    schema_name = (os.getenv('DB_SCHEMA', 'gated') or 'gated').strip().strip('"').lower()
    input_table = (os.getenv('INPUT_TABLE', 'asins') or 'asins').strip().strip('"').lower()
    
    profile = profile.lower()
    # Get output table name based on profile
    if profile == 'tirhak':
        output_table = os.getenv('TIRHAK_OUTPUT_TABLE', 'tirhak')
    elif profile == 'umair':
        output_table = os.getenv('UMAIR_OUTPUT_TABLE', 'umair')
    else:
        raise ValueError(f"Invalid profile '{profile}'. Must be 'tirhak' or 'umair'")

    output_table = (output_table or '').strip().strip('"').lower()
    
    print(f"\n{'='*70}")
    print(f"🚀 Starting Gating Check - Profile: {profile.upper()}")
    print(f"{'='*70}")
    
    # Initialize API client
    api = ProductionSPAPI(profile=profile, pool_maxsize=max(10, max_workers * 2), timeout_seconds=req_timeout)
    
    # Initialize database
    engine = get_db_engine()
    print("✅ Database connection established")
    
    # Create results table
    create_results_table(engine, schema_name, output_table)

    total_input, total_processed, total_to_do = get_asin_counts(engine, schema_name, input_table, output_table)
    if limit is not None and limit > 0:
        total_to_do = min(total_to_do, int(limit))
    
    print(f"\n{'='*70}")
    print(f"📊 Processing Summary:")
    print(f"   📥 Total ASINs in database: {total_input}")
    print(f"   ⏭️  Already processed: {total_processed}")
    print(f"   🚀 To check now: {total_to_do}")
    print(f"   ⚙️  Max concurrent workers: {max_workers}")
    print(f"   ⏱️  Rate limit delay: {base_delay}s per request")
    print(f"   🔄 Max retries: {max_retries}")
    print(f"   📝 Condition type: {condition}")
    print(f"   📂 Input table: {schema_name}.{input_table}")
    print(f"   💾 Output table: {schema_name}.{output_table}")
    
    # Show ETL config tables info
    keepa_etl_table = os.getenv('ETL_CONFIG_TABLE', 'config.tirhak_keepa_download')
    gating_etl_table = os.getenv('ETL_GATING_CONFIG_TABLE', 'config.umair_gating_config')
    print(f"   📋 ETL config tables:")
    print(f"       1. {keepa_etl_table} (update only last_etl_run)")
    print(f"       2. {gating_etl_table} (update tablename & updated_at)")
    print(f"{'='*70}\n")

    if total_to_do <= 0:
        print("✅ All ASINs already processed!")
        # Still update ETL config tables even if no work was done
        try:
            update_etl_config_table(engine, schema_name, output_table)
        except Exception as e:
            print(f"Note: Could not update ETL config tables: {e}")
        return

    work_q: Queue = Queue(maxsize=max_workers * 4)
    result_q: Queue = Queue(maxsize=max_workers * 8)
    stop_sentinel = object()

    writer_stats = {}

    metrics = {
        'api_calls': 0,
        'api_seconds': 0.0,
        'retries': 0,
        'http_errors': 0,
        'http_429': 0,
        'http_5xx': 0,
        'http_other': 0,
        'exceptions': 0,
        'db_flushes': 0,
        'db_seconds': 0.0,
        'db_rows': 0,
        'db_max_batch': 0,
        'db_errors': 0,
    }
    metrics_lock = threading.Lock()

    rate_limiter = RateLimiter(global_max_rps) if global_max_rps and global_max_rps > 0 else None
    stop_event = threading.Event()

    heartbeat_seconds = float(os.getenv('HEARTBEAT_SECONDS', '60'))
    stall_seconds = float(os.getenv('STALL_SECONDS', '600'))
    progress_state = {
        'last_progress_ts': time.time(),
        'completed_count': 0,
    }

    def writer_loop():
        completed_count = 0
        batch: List[Dict[str, str]] = []
        last_flush = time.time()
        raw_connection = engine.raw_connection()
        try:
            while True:
                item = result_q.get()
                if item is stop_sentinel:
                    result_q.task_done()
                    break

                asin, status, code, link = item
                batch.append(
                    {
                        'asin': asin,
                        'status': status,
                        'reason_code': code,
                        'approval_link': link,
                    }
                )
                completed_count += 1

                progress_state['last_progress_ts'] = time.time()
                progress_state['completed_count'] = completed_count

                if log_every_n <= 1 or (completed_count % log_every_n) == 0:
                    elapsed = time.time() - start_time
                    rate = completed_count / elapsed if elapsed > 0 else 0
                    remaining = total_to_do - completed_count
                    eta_seconds = remaining / rate if rate > 0 else 0
                    eta_min = int(eta_seconds / 60)
                    print(f"[{completed_count}/{total_to_do}] {asin}: {status}{' ('+code+')' if code else ''} | "
                          f"Rate: {rate:.2f}/s | ETA: {eta_min}m {int(eta_seconds % 60)}s")

                now = time.time()
                should_flush = (len(batch) >= db_batch_size) or (batch and (now - last_flush) >= db_flush_seconds)
                if should_flush:
                    try:
                        t_db0 = time.perf_counter()
                        upsert_results_batch_fast(raw_connection, schema_name, output_table, batch)
                        t_db1 = time.perf_counter()
                        with metrics_lock:
                            metrics['db_flushes'] += 1
                            metrics['db_seconds'] += (t_db1 - t_db0)
                            metrics['db_rows'] += len(batch)
                            metrics['db_max_batch'] = max(int(metrics['db_max_batch']), len(batch))
                    except Exception as e:
                        try:
                            raw_connection.rollback()
                        except Exception:
                            pass
                        try:
                            raw_connection.close()
                        except Exception:
                            pass
                        try:
                            raw_connection = engine.raw_connection()
                        except Exception:
                            pass
                        with metrics_lock:
                            metrics['db_errors'] += 1
                        print(f"❌ Error upserting batch (size={len(batch)}): {e}")
                        for row in batch:
                            try:
                                upsert_results_batch_fast(raw_connection, schema_name, output_table, [row])
                            except Exception as e2:
                                try:
                                    raw_connection.rollback()
                                except Exception:
                                    pass
                                try:
                                    raw_connection.close()
                                except Exception:
                                    pass
                                try:
                                    raw_connection = engine.raw_connection()
                                except Exception:
                                    pass
                                with metrics_lock:
                                    metrics['db_errors'] += 1
                                print(f"❌ Error upserting result for {row.get('asin')}: {e2}")
                    batch = []
                    last_flush = now

                result_q.task_done()

            if batch:
                try:
                    t_db0 = time.perf_counter()
                    upsert_results_batch_fast(raw_connection, schema_name, output_table, batch)
                    t_db1 = time.perf_counter()
                    with metrics_lock:
                        metrics['db_flushes'] += 1
                        metrics['db_seconds'] += (t_db1 - t_db0)
                        metrics['db_rows'] += len(batch)
                        metrics['db_max_batch'] = max(int(metrics['db_max_batch']), len(batch))
                except Exception as e:
                    try:
                        raw_connection.rollback()
                    except Exception:
                        pass
                    try:
                        raw_connection.close()
                    except Exception:
                        pass
                    try:
                        raw_connection = engine.raw_connection()
                    except Exception:
                        pass
                    with metrics_lock:
                        metrics['db_errors'] += 1
                    print(f"❌ Error upserting final batch (size={len(batch)}): {e}")

            writer_stats['completed_count'] = completed_count
        finally:
            try:
                raw_connection.close()
            except Exception:
                pass

    writer_thread = threading.Thread(target=writer_loop, daemon=True)
    writer_thread.start()

    def heartbeat_loop():
        auto_exit_on_stall = (os.getenv('AUTO_EXIT_ON_STALL', '1').strip().lower() in ('1', 'true', 'yes', 'y'))
        auto_exit_on_writer_dead = (os.getenv('AUTO_EXIT_ON_WRITER_DEAD', '1').strip().lower() in ('1', 'true', 'yes', 'y'))
        while not stop_event.is_set():
            time.sleep(max(1.0, heartbeat_seconds))
            now = time.time()
            last_ts = float(progress_state.get('last_progress_ts', now))
            completed = int(progress_state.get('completed_count', 0))
            elapsed = now - start_time
            rate = completed / elapsed if elapsed > 0 else 0.0
            stalled_for = now - last_ts
            try:
                work_q_size = work_q.qsize()
            except Exception:
                work_q_size = -1
            try:
                result_q_size = result_q.qsize()
            except Exception:
                result_q_size = -1

            with metrics_lock:
                db_errors = int(metrics.get('db_errors', 0))
                http_429 = int(metrics.get('http_429', 0))
                retries = int(metrics.get('retries', 0))

            warn = "" if stalled_for < stall_seconds else f" ⚠️ stalled_for={int(stalled_for)}s"
            print(
                f"[heartbeat] completed={completed}/{total_to_do} rate={rate:.2f}/s work_q={work_q_size} result_q={result_q_size} "
                f"db_errors={db_errors} http_429={http_429} retries={retries} writer_alive={writer_thread.is_alive()}{warn}"
            )

            if auto_exit_on_writer_dead and (not writer_thread.is_alive()) and (not stop_event.is_set()):
                print("[heartbeat] writer thread is dead; exiting for Railway restart")
                os._exit(2)

            if auto_exit_on_stall and stalled_for >= stall_seconds and (not stop_event.is_set()):
                print("[heartbeat] progress stalled; exiting for Railway restart")
                os._exit(3)

    heartbeat_thread = threading.Thread(target=heartbeat_loop, daemon=True)
    heartbeat_thread.start()

    def worker_loop():
        while True:
            asin = work_q.get()
            if asin is stop_sentinel:
                work_q.task_done()
                break
            if stop_event.is_set():
                work_q.task_done()
                continue
            result_q.put(
                process_single_asin(
                    api,
                    asin,
                    condition,
                    base_delay,
                    max_retries,
                    rate_limiter=rate_limiter,
                    metrics=metrics,
                    metrics_lock=metrics_lock,
                )
            )
            work_q.task_done()

    interrupted = False
    try:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            worker_futures = [executor.submit(worker_loop) for _ in range(max_workers)]

            submitted = 0
            for asin in iter_unprocessed_asins_paged(engine, schema_name, input_table, output_table, page_size=asin_fetch_size):
                if stop_event.is_set():
                    break
                if limit is not None and limit > 0 and submitted >= int(limit):
                    break
                work_q.put(asin)
                submitted += 1

            for _ in range(max_workers):
                work_q.put(stop_sentinel)

            if not stop_event.is_set():
                work_q.join()
            for f in worker_futures:
                f.result()
    except KeyboardInterrupt:
        interrupted = True
        stop_event.set()
        for _ in range(max_workers):
            work_q.put(stop_sentinel)
    finally:
        result_q.put(stop_sentinel)
        result_q.join()
        writer_thread.join()

    elapsed_total = time.time() - start_time
    print(f"\n{'='*70}")
    processed_now = int(writer_stats.get('completed_count', total_to_do))
    if interrupted:
        print(f"⚠️  Interrupted. Finished processing {processed_now} ASINs")
    else:
        print(f"✅ Finished processing {processed_now} ASINs")
    print(f"⏱️  Total runtime: {int(elapsed_total / 60)}m {int(elapsed_total % 60)}s")
    print(f"📊 Average rate: {processed_now / elapsed_total:.2f} ASINs/second")
    with metrics_lock:
        api_calls = int(metrics['api_calls'])
        api_seconds = float(metrics['api_seconds'])
        avg_api_ms = (api_seconds / api_calls * 1000.0) if api_calls > 0 else 0.0
        db_flushes = int(metrics['db_flushes'])
        db_seconds = float(metrics['db_seconds'])
        avg_db_ms = (db_seconds / db_flushes * 1000.0) if db_flushes > 0 else 0.0
        db_rows = int(metrics['db_rows'])
        avg_db_batch = (db_rows / db_flushes) if db_flushes > 0 else 0.0
        print(
            f"📈 Metrics: api_calls={api_calls} avg_api={avg_api_ms:.0f}ms retries={int(metrics['retries'])} "
            f"http_429={int(metrics['http_429'])} http_5xx={int(metrics['http_5xx'])} http_other={int(metrics['http_other'])} "
            f"exceptions={int(metrics['exceptions'])} db_errors={int(metrics['db_errors'])} db_flushes={db_flushes} avg_db_flush={avg_db_ms:.0f}ms "
            f"db_seconds={db_seconds:.1f}s avg_db_batch={avg_db_batch:.1f} max_db_batch={int(metrics['db_max_batch'])}"
        )
    print(f"💾 Results saved to: {schema_name}.{output_table}")
    
    # ===== UPDATE ETL CONFIG TABLES =====
    try:
        update_etl_config_table(engine, schema_name, output_table)
    except Exception as e:
        print(f"❌ Failed to update ETL config tables: {e}")
    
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

    parser.add_argument(
        '--limit',
        type=int,
        default=None,
        help='Optional: process only the first N unprocessed ASINs'
    )
    
    args = parser.parse_args()
    
    try:
        process_database(profile=args.profile, limit=args.limit)
    except KeyboardInterrupt:
        print("\n\n⚠️  Process interrupted by user")
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        raise