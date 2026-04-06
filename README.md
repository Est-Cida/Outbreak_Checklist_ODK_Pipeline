# ODK → PostgreSQL Pipeline

Pulls questionnaire data from an ODK / ONA server, reshapes it, and loads three
weighted variants into PostgreSQL.  Optionally mirrors every artefact to AWS S3.

---

## Project layout

```
odk_pipeline/
├── .env.example          ← copy to .env and fill in credentials
├── requirements.txt
├── setup.sh              ← Linux/macOS first-time setup
├── setup.bat             ← Windows first-time setup
├── run.py                ← entry point (scheduler + CLI)
├── src/
│   └── pipeline.py       ← all ETL logic
├── logs/
│   └── pipeline.log      ← created automatically on first run
└── tmp/                  ← ODK cache CSV written here
```

---

## First-time setup

### Linux / macOS
```bash
bash setup.sh
cp .env.example .env
nano .env          # fill in credentials
```

### Windows
```bat
setup.bat
copy .env.example .env
notepad .env
```

---

## Configuration (`.env`)

| Variable | Description |
|---|---|
| `ODK_URL` | Full CSV export URL from ODK / ONA |
| `ODK_USERNAME` / `ODK_PASSWORD` | Basic-auth credentials (leave blank for public forms) |
| `ODK_PROXY_SERVER` / `ODK_PROXY_PORT` | Optional SOCKS5 proxy |
| `PG_HOST`, `PG_PORT`, `PG_DATABASE`, `PG_USER`, `PG_PASSWORD` | PostgreSQL connection |
| `S3_ENABLED` | `true` / `false` – upload artefacts to S3 |
| `S3_BUCKET` / `S3_FOLDER` / `S3_SUBFOLDER` | S3 path components |
| `AWS_PROFILE` | Named AWS credentials profile (leave blank for IAM role) |
| `CHECKLIST_NAME` | Prefix for the three PostgreSQL tables |
| `METRICS_FILE` | Path to the QuestionMetrics Excel workbook |
| `COUNTRY_MAP` | Path to `CountryMap.csv` (no header, two columns) |
| `PROVINCE_MAP` | Path to `ProvinceMap.csv` (has header: country, province_code, display_name) |
| `TEMP_FOLDER` | Directory for the local ODK cache CSV |
| `SCHEDULE_TIME` | Daily run time in `HH:MM` 24-h format (e.g. `02:30`) |

---

## PostgreSQL tables created

Given `CHECKLIST_NAME=Laboratory_WES_checklist` the pipeline creates:

| Table | Source worksheet |
|---|---|
| `Laboratory_WES_checklist_Data` | `Questions` |
| `Laboratory_WES_checklist_DataUnweighted` | `QuestionsUnweighted` |
| `Laboratory_WES_checklist_DataEqualWeight` | `QuestionsEqualWeight` |

Each table is **replaced** on every run (`if_exists="replace"`).  
A `_loaded_at` column (TIMESTAMPTZ, default NOW()) is added automatically.

---

## Running

### Run once (cron / Windows Task Scheduler)
```bash
.venv/bin/python run.py --once
```

### Start the built-in daily scheduler
```bash
.venv/bin/python run.py                     # uses SCHEDULE_TIME from .env
.venv/bin/python run.py --time 03:30        # override schedule time
```

The scheduler also runs the pipeline **immediately on startup** so you never
have to wait until the scheduled time for the first execution.

---

## Scheduling with cron (Linux)

```cron
# Run at 02:30 every day
30 2 * * * /path/to/odk_pipeline/.venv/bin/python /path/to/odk_pipeline/run.py --once >> /path/to/odk_pipeline/logs/cron.log 2>&1
```

## Scheduling with Windows Task Scheduler

1. Open **Task Scheduler** → *Create Basic Task*
2. Trigger: **Daily** at your preferred time
3. Action: **Start a program**
   - Program: `C:\path\to\odk_pipeline\.venv\Scripts\python.exe`
   - Arguments: `C:\path\to\odk_pipeline\run.py --once`
   - Start in: `C:\path\to\odk_pipeline`

---

## Fault tolerance

- If the ODK server is unreachable the pipeline automatically falls back to the
  last cached CSV (`tmp/ODK.<CHECKLIST_NAME>.csv`).
- When running from cache, S3 uploads are skipped automatically.
- A scheduler failure is logged but does not crash the process; the next
  scheduled run will proceed normally.
- All runs are logged to `logs/pipeline.log` (appended, not overwritten).

---

## QuestionMetrics workbook format

The workbook must contain three worksheets: `Questions`, `QuestionsUnweighted`,
`QuestionsEqualWeight`.  Each sheet must have at minimum these columns:

| Column | Description |
|---|---|
| `QuestionKey` | Must match the ODK column name (or its group prefix) |
| `QuestionID` | Numeric identifier |
| `Category` / `CategoryFrench` / `CategoryPortuguese` | Multilingual labels |
| `Question` / `QuestionFrench` / `QuestionPortuguese` | Multilingual question text |
| `CategoryCode`, `AffectsScore`, `Position` | Scoring metadata |
| `CategoryScore`, `CategoryWeight`, `QuestionScore`, `QuestionCategoryWeight` | Weighting |
