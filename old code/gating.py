import os
import csv
import json
import time
import random
import urllib.parse
from typing import Dict, Tuple, List, Set
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# ---- your original imports / class base ----
import requests
import hashlib
import hmac
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

# ================== BASE CLIENT (from your code, trimmed) ==================
class ProductionSPAPI:
    def __init__(self):
        self.client_id = os.getenv('PRODUCTION_CLIENT_ID')
        self.client_secret = os.getenv('PRODUCTION_CLIENT_SECRET')
        self.refresh_token = os.getenv('PRODUCTION_REFRESH_TOKEN')

        self.endpoint = os.getenv('PRODUCTION_SP_API_ENDPOINT', 'https://sellingpartnerapi-na.amazon.com')
        self.marketplace_id = os.getenv('AMAZON_MARKETPLACE_ID', 'ATVPDKIKX0DER')
        self.seller_id = os.getenv('SELLER_ID')  # REQUIRED

        self.aws_access_key = os.getenv('AWS_ACCESS_KEY_ID')
        self.aws_secret_key = os.getenv('AWS_SECRET_ACCESS_KEY')
        self.region = 'us-east-1'
        
        # Token caching
        self._access_token = None
        self._token_expiry = 0
        self._token_lock = threading.Lock()
        
        self._validate_credentials()

    def _validate_credentials(self):
        required = [
            'PRODUCTION_CLIENT_ID',
            'PRODUCTION_CLIENT_SECRET',
            'PRODUCTION_REFRESH_TOKEN',
            'AWS_ACCESS_KEY_ID',
            'AWS_SECRET_ACCESS_KEY',
            'SELLER_ID'
        ]
        missing = [k for k in required if not os.getenv(k)]
        if missing:
            raise ValueError(f"Missing required environment variables: {missing}")
        print("✅ Credentials validated")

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
            'User-Agent': 'GatingChecker/1.1'
        }
        signed = self._sign_request(method, url, headers, payload or '')

        r = requests.get(url, headers=signed) if method == 'GET' else requests.post(url, headers=signed, data=payload)
        if not r.ok:
            raise requests.HTTPError(f"{r.status_code} {r.reason}: {r.text}", response=r)
        return r.json() if r.text.strip() else {}

    # ---- NEW: Listings Restrictions ----
    def get_listings_restrictions(self, asin: str, condition_type: str = "new_new"):
        # marketplaceIds expects a list/array format
        params = {
            "asin": asin,
            "sellerId": self.seller_id,
            "marketplaceIds": [self.marketplace_id],  # Pass as list for proper encoding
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

# ================== CSV/JSON PIPELINE ==================
# ⚙️ CONFIGURE YOUR INPUT FILE HERE ⚙️
INPUT_FILE = r"C:\Users\Umair Ali\Desktop\SPAPI\results_all_auto.json"  # Change this to your file path

OUTPUT_CSV = os.getenv("ASIN_OUTPUT_CSV", "gating_results.csv")
CONDITION  = os.getenv("ASIN_CONDITION", "new_new")

# default ~4.5 req/sec to respect 5 rps limit; adjust if you have higher quota
BASE_DELAY = float(os.getenv("REQ_DELAY_SECONDS", "0.22"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "6"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "5"))  # Concurrent threads

def read_asins_from_json(path: str) -> List[str]:
    """
    Read ASINs from JSON file. Supports multiple formats:
    - List of ASINs: ["B001", "B002", ...]
    - List of objects with 'asin' field: [{"asin": "B001"}, {"asin": "B002"}, ...]
    - Dict with 'asins' key: {"asins": ["B001", "B002"]}
    - Dict with 'results' or 'data' key containing list of objects
    """
    with open(path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    
    asins: List[str] = []
    
    # Case 1: Direct list of strings
    if isinstance(data, list):
        for item in data:
            if isinstance(item, str):
                asins.append(item.strip().upper())
            elif isinstance(item, dict):
                # Try common field names
                asin = item.get('asin') or item.get('ASIN') or item.get('Asin')
                if asin:
                    asins.append(str(asin).strip().upper())
    
    # Case 2: Dict with ASINs in a key
    elif isinstance(data, dict):
        # Try common key names
        asin_list = (data.get('asins') or data.get('ASINs') or 
                     data.get('results') or data.get('data') or 
                     data.get('items') or [])
        
        if isinstance(asin_list, list):
            for item in asin_list:
                if isinstance(item, str):
                    asins.append(item.strip().upper())
                elif isinstance(item, dict):
                    asin = item.get('asin') or item.get('ASIN') or item.get('Asin')
                    if asin:
                        asins.append(str(asin).strip().upper())
    
    return asins

def read_asins_from_csv(path: str) -> List[str]:
    asins: List[str] = []
    with open(path, newline='', encoding='utf-8-sig') as f:
        reader = csv.reader(f)
        rows = list(reader)
        if not rows:
            return []
        header = [h.strip().lower() for h in rows[0]]
        asin_col = 0
        if 'asin' in header:
            asin_col = header.index('asin')
            data_rows = rows[1:]
        else:
            data_rows = rows  # assume first column is ASINs
        for r in data_rows:
            if not r:
                continue
            a = (r[asin_col] or "").strip().upper()
            if a:
                asins.append(a)
    return asins

def read_asins_from_file(path: str) -> List[str]:
    """Automatically detect file type and read ASINs"""
    if not os.path.exists(path):
        raise FileNotFoundError(f"Input file not found: {path}")
    
    ext = os.path.splitext(path)[1].lower()
    
    print(f"📂 Reading ASINs from: {path}")
    print(f"📄 File type: {ext}")
    
    if ext == '.json':
        asins = read_asins_from_json(path)
    elif ext in ['.csv', '.txt']:
        asins = read_asins_from_csv(path)
    else:
        raise ValueError(f"Unsupported file type: {ext}. Use .json, .csv, or .txt")
    
    # De-duplicate preserving order
    seen: Set[str] = set()
    unique = []
    for a in asins:
        if a and a not in seen:
            seen.add(a)
            unique.append(a)
    
    return unique

def read_processed_asins(path: str) -> Set[str]:
    done: Set[str] = set()
    if not os.path.exists(path):
        return done
    with open(path, newline='', encoding='utf-8') as f:
        for i, row in enumerate(csv.DictReader(f)):
            a = (row.get('asin') or '').strip().upper()
            if a:
                done.add(a)
    return done

def write_header_if_needed(path: str):
    if not os.path.exists(path):
        with open(path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=["asin","status","reason_code","approval_link"])
            writer.writeheader()

def backoff_sleep(base_delay: float, attempt: int):
    # exponential backoff with jitter
    sleep_s = min(10.0, (2 ** attempt) * base_delay) + random.uniform(0, base_delay)
    time.sleep(sleep_s)

def process_single_asin(api: ProductionSPAPI, asin: str) -> Tuple[str, str, str, str]:
    """Process a single ASIN with retry logic. Returns (asin, status, reason_code, approval_link)"""
    attempt = 0
    while True:
        try:
            resp = api.get_listings_restrictions(asin=asin, condition_type=CONDITION)
            status, code, link = classify_restrictions(resp)
            time.sleep(BASE_DELAY)  # polite throttle
            return (asin, status, code, link)
        except requests.HTTPError as e:
            status_code = e.response.status_code if e.response is not None else 0
            # Retry on throttling or transient server errors
            if status_code in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES:
                attempt += 1
                backoff_sleep(BASE_DELAY, attempt)
                continue
            # Permanent error: return error status
            time.sleep(BASE_DELAY)
            return (asin, "ERROR", f"HTTP_{status_code}", "")
        except Exception as e:
            if attempt < MAX_RETRIES:
                attempt += 1
                backoff_sleep(BASE_DELAY, attempt)
                continue
            time.sleep(BASE_DELAY)
            return (asin, "ERROR", type(e).__name__, "")

def process_csv():
    start_time = time.time()
    api = ProductionSPAPI()
    
    # Read ASINs from configured input file
    asins = read_asins_from_file(INPUT_FILE)
    
    if not asins:
        raise SystemExit(f"❌ No ASINs found in {INPUT_FILE}")

    processed = read_processed_asins(OUTPUT_CSV)
    to_do = [a for a in asins if a not in processed]

    print(f"\n{'='*60}")
    print(f"📥 Input ASINs: {len(asins)} (unique)")
    print(f"⏭️  Skipping already processed: {len(processed)}")
    print(f"🚀 To check now: {len(to_do)}")
    print(f"⚙️  Max concurrent workers: {MAX_WORKERS}")
    print(f"⏱️  Rate limit delay: {BASE_DELAY}s per request")
    print(f"{'='*60}\n")
    
    if not to_do:
        print("✅ All ASINs already processed!")
        return
    
    write_header_if_needed(OUTPUT_CSV)
    
    completed_count = 0
    write_lock = threading.Lock()
    
    with open(OUTPUT_CSV, 'a', newline='', encoding='utf-8') as f_out:
        writer = csv.DictWriter(f_out, fieldnames=["asin","status","reason_code","approval_link"])
        
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            # Submit all tasks
            future_to_asin = {executor.submit(process_single_asin, api, asin): asin for asin in to_do}
            
            # Process completed futures as they finish
            for future in as_completed(future_to_asin):
                asin, status, code, link = future.result()
                
                # Thread-safe write
                with write_lock:
                    writer.writerow({"asin": asin, "status": status, "reason_code": code, "approval_link": link})
                    f_out.flush()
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
    print(f"\n{'='*60}")
    print(f"✅ Finished processing {len(to_do)} ASINs")
    print(f"⏱️  Total runtime: {int(elapsed_total / 60)}m {int(elapsed_total % 60)}s")
    print(f"📊 Average rate: {len(to_do) / elapsed_total:.2f} ASINs/second")
    print(f"💾 Results saved to: {OUTPUT_CSV}")
    print(f"{'='*60}\n")

if __name__ == "__main__":
    process_csv()