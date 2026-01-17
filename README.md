# Amazon Gating Checker - Database Version

A production-ready tool to check Amazon product gating status using SP-API with PostgreSQL database integration.

## 🚀 Quick Start

### 1. Upload ASINs to Database
```bash
python upload.py
```
Reads ASINs from `asins_input.csv` and uploads them to `gated.asins` table.

### 2. Check Gating Status

**Using Tirhak credentials:**
```bash
python check_gated.py --profile tirhak
```
Results saved to `gated.tirhak` table.

**Using Umair credentials:**
```bash
python check_gated.py --profile umair
```
Results saved to `gated.umair` table.

### 3. Deploy to Railway

See [RAILWAY_DEPLOY.md](RAILWAY_DEPLOY.md) for complete deployment guide.

**Quick Deploy:**
1. Push to GitHub
2. Create Railway project from repo
3. Deploy two services with different start commands:
   - Service 1: `python check_gated.py --profile tirhak`
   - Service 2: `python check_gated.py --profile umair`

## 📊 Database Schema

### Input Table: `gated.asins`
| Column | Type | Description |
|--------|------|-------------|
| asin | VARCHAR(20) PRIMARY KEY | Amazon product identifier |
| created_at | TIMESTAMP | When ASIN was first added |
| updated_at | TIMESTAMP | Last update timestamp |

### Output Tables: `gated.tirhak` / `gated.umair`
| Column | Type | Description |
|--------|------|-------------|
| asin | VARCHAR(20) PRIMARY KEY | Amazon product identifier |
| status | VARCHAR(20) | UNGATED / SOFT_GATED / HARD_GATED / NOT_FOUND / ERROR |
| reason_code | VARCHAR(100) | Specific reason code from API |
| approval_link | TEXT | Link to approval page (if soft gated) |
| checked_at | TIMESTAMP | When check was performed |

## ⚙️ Configuration (.env)

### Database Settings
```env
DB_HOST=your_host
DB_PORT=5432
DB_USER=your_user
DB_PASSWORD=your_password
DB_NAME=your_database
SSL_MODE=require
DB_ENDPOINT_ID=your_endpoint_id
```

### Tirhak SP-API Credentials
```env
TIRHAK_CLIENT_ID=amzn1.application-oa2-client.xxx
TIRHAK_CLIENT_SECRET=amzn1.oa2-cs.v1.xxx
TIRHAK_REFRESH_TOKEN=Atzr|xxx
TIRHAK_AWS_ACCESS_KEY_ID=AKIAxxx
TIRHAK_AWS_SECRET_ACCESS_KEY=xxx
TIRHAK_SELLER_ID=A1xxx
```

### Umair SP-API Credentials
```env
UMAIR_CLIENT_ID=amzn1.application-oa2-client.xxx
UMAIR_CLIENT_SECRET=amzn1.oa2-cs.v1.xxx
UMAIR_REFRESH_TOKEN=Atzr|xxx
UMAIR_AWS_ACCESS_KEY_ID=AKIAxxx
UMAIR_AWS_SECRET_ACCESS_KEY=xxx
UMAIR_SELLER_ID=A2xxx
```

### Processing Settings
```env
ASIN_CONDITION=new_new          # Condition type to check
REQ_DELAY_SECONDS=0.22          # Delay between requests (~4.5 req/sec)
MAX_RETRIES=6                   # Max retry attempts for failed requests
MAX_WORKERS=5                   # Concurrent threads
```

### Database Table Configuration
```env
DB_SCHEMA=gated                 # Database schema name
INPUT_TABLE=asins               # Input table name (where ASINs are read from)
TIRHAK_OUTPUT_TABLE=tirhak      # Output table for Tirhak profile
UMAIR_OUTPUT_TABLE=umair        # Output table for Umair profile
```

## 🔄 Workflow

1. **Upload ASINs**: `upload.py` reads CSV and populates input table (configurable via `INPUT_TABLE`)
2. **Check Gating**: `check_gated_db.py` reads from input table and writes to profile-specific output table
3. **Resume Support**: Script automatically skips already-processed ASINs
4. **Upsert Logic**: Re-running updates timestamps without creating duplicates
5. **Flexible Tables**: All table names are configurable via environment variables

## 📝 Features

- ✅ **Database-driven**: No CSV files for processing
- ✅ **Multi-profile**: Support for multiple SP-API accounts
- ✅ **Configurable tables**: All table names via environment variables
- ✅ **Batch processing**: 10k ASINs per batch for optimal performance
- ✅ **Resume capability**: Automatically skips processed ASINs
- ✅ **Rate limiting**: Respects Amazon's 5 req/sec limit
- ✅ **Retry logic**: Exponential backoff for failed requests
- ✅ **Thread-safe**: Concurrent processing with proper locking
- ✅ **Progress tracking**: Real-time ETA and rate display
- ✅ **Upsert operations**: No duplicate entries

## 🎯 Gating Status Types

- **UNGATED**: Product can be listed without restrictions
- **SOFT_GATED**: Approval required (approval link provided)
- **HARD_GATED**: Not eligible to sell
- **NOT_FOUND**: ASIN not found in Amazon catalog
- **ERROR**: API error or processing failure

## 📦 Dependencies

```bash
pip install requests python-dotenv sqlalchemy psycopg2-binary
```

## 🔧 Legacy CSV Version

The original CSV-based script is still available as `check_gated.py` for backward compatibility.