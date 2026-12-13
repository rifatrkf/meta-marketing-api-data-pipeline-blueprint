# Meta Marketing API Data Pipeline Blueprint

> **Disclaimer:** This repository is a *sanitized conceptual & architectural blueprint* created for AI Engineer and Growth Data Engineer portfolio demonstration. All code structures, schemas, and sample payloads are 100% sanitized and free from proprietary company logic, Non-Disclosure Agreement (NDA) protected details, API credentials, or real brand identifiers.

---

## Architecture Overview

This repository demonstrates a modular **Functional Extract-Load (EL)** pipeline paired with a four-layer **dbt (Raw → Staging → Intermediate → Marts)** transformation architecture. It bridges creative engagement telemetry from the **Meta Marketing API (Asynchronous Reporting)** with transactional order data from a **Shop / E-Commerce API** into a unified *Single Source of Truth* (SSOT).

![Meta Marketing API Data Pipeline Architecture](docs/images/architecture-diagram.png)

```mermaid
flowchart LR
    subgraph Extract ["1. Functional Extract (src/extract)"]
        A["Meta Marketing API<br/>(Async: POST -> Poll -> Stream)"]
        B["Pure Normalizer<br/>(Deterministic SHA-256 Keys)"]
    end

    subgraph Load ["2. Functional Load (src/load)"]
        C["GCS Data Lake<br/>(dt=YYYY-MM-DD/*.jsonl)"]
        D["BigQuery Raw Partition<br/>(WRITE_TRUNCATE Decorator)"]
    end

    subgraph dbt ["3. dbt Transformation Layers (dbt/models)"]
        E["RAW<br/>(Immutable Source Views)"]
        F["STAGING<br/>(Deduplication & Type Casting)"]
        G["INTERMEDIATE<br/>(Taxonomy Parser & Attribution)"]
        H["MARTS<br/>(fct_creative_funnel_performance)"]
    end

    subgraph BI ["4. BI & Decision Layer (T-1)"]
        I["Looker Studio<br/>(Creative Scorecards)"]
        J["Dynamic Google Sheets<br/>(Media Buying & Pacing)"]
    end

    A --> B --> C --> D --> E --> F --> G --> H
    H --> I
    H --> J
```

---

## Engineering Design & Business Logic

### 1. Functional Extract-Load Design (Stateless & Composable)
Rather than stateful OOP hierarchies, the ingestion pipeline is built with **pure, composable functions** separated into distinct responsibilities:
* **`src/extract/http_client.py`**: Stateless HTTP wrapper with exponential backoff and full jitter for `HTTP 429` and Meta rate-limit codes (`4`, `17`, `32`, `613`, `80004`).
* **`src/extract/meta_async_extractor.py`**: Implements Meta's official three-stage asynchronous report lifecycle (`POST /{account-id}/insights` → `GET /{report-run-id}` polling → `GET /{report-run-id}/insights` cursor pagination) to avoid synchronous HTTP timeouts on granular ad-level queries.
* **`src/extract/normalizer.py`**: Pure mapping functions converting nested Graph API `actions` arrays into typed dictionaries with deterministic `record_id` hashes.
* **`src/load/gcs_loader.py` & `src/load/bigquery_loader.py`**: Idempotent storage functions writing Hive-partitioned JSONL files (`dt=YYYY-MM-DD/`) and loading BigQuery date partitions via `WRITE_TRUNCATE` (`table$YYYYMMDD`).

### 2. Four-Layer dbt Analytics Architecture
Transformations inside `dbt/` follow a strict modular DAG:
1. **`raw/`**: Immutable 1:1 views over BigQuery raw tables (`raw_meta__creative_insights`, `raw_ecommerce__orders`) with source freshness checks.
2. **`staging/`**: Window-function deduplication (`ROW_NUMBER()` by latest `extracted_at_utc`), strict type casting, and uppercase/trimmed join key normalization (`stg_meta__creative_insights`, `stg_ecommerce__orders`).
3. **`intermediate/`**: Ephemeral business logic models parsing the creative naming taxonomy (`BRAND_OBJ_PRODUCT_ANGLE_HOOKTYPE_EDITOR_DATE`) and aggregating attributed orders (`int_creative__taxonomy_enriched`, `int_creative__orders_attributed`).
4. **`marts/`**: Partitioned and clustered incremental fact table (`fct_creative_funnel_performance`) with a 3-day lookback window to capture T-1 attribution stabilization.

### 3. Why a T-1 (1-Day Delay) Refresh Cadence?
1. **Learning Phase & Delivery Stabilization:** Meta's auction pacing algorithm calibrates impression delivery and spend across the full 24-hour cycle; intraday metrics exhibit high variance before daily settlement.
2. **Attribution Window Maturation:** E-commerce conversions frequently occur hours after an initial click or view (`1-day view / 7-day click` attribution). A T-1 schedule ensures order logs have matured before joining.
3. **Cost Efficiency & Idempotency:** Daily partition processing (`dt=YYYY-MM-DD`) avoids redundant API calls and enables safe atomic overwrites during backfills.

### 4. Controllable Input Metrics vs. Dependent Output Metrics
* **Controllable Input Metrics (Creative & Auction Levers):**
  * **Creative Velocity:** Volume of new angles and hooks launched per week.
  * **Spend & CPM:** Budget allocation and auction reach cost per 1,000 impressions.
  * **Hook Rate (`3s Video Views / Impressions`):** Thumb-stopping effectiveness in the first 3 seconds.
  * **6s Focus Rate (`6s Video Views / Impressions`):** Early narrative retention following the initial hook.
  * **CTR (`Link Clicks / Impressions`):** Call-to-Action clarity and offer relevance.
* **Dependent Output Metrics (Downstream Business Outcomes):**
  * **CVR (`Attributed Orders / Link Clicks`):** Landing page conversion efficiency.
  * **CPA & Net ROAS (`Net Revenue / Ad Spend`):** Acquisition cost efficiency and net return on ad spend.

---

## Repository Structure

```text
meta-marketing-api-data-pipeline-blueprint/
├── config/
│   └── naming_convention_schema.yml                  # Campaign & creative naming taxonomy standard
├── dbt/
│   ├── dbt_project.yml                               # dbt multi-layer materialization & schema config
│   └── models/
│       ├── raw/
│       │   ├── sources.yml                           # BigQuery source definitions & freshness checks
│       │   ├── raw_meta__creative_insights.sql       # Raw Meta Ads view
│       │   └── raw_ecommerce__orders.sql             # Raw E-Commerce orders view
│       ├── staging/
│       │   ├── stg_meta__creative_insights.sql       # Deduplicated & type-cast Meta Ads staging view
│       │   └── stg_ecommerce__orders.sql             # Filtered & normalized paid orders staging view
│       ├── intermediate/
│       │   ├── int_creative__taxonomy_enriched.sql   # Naming convention token parser & ad rollup
│       │   └── int_creative__orders_attributed.sql   # Daily creative-level attributed order rollup
│       └── marts/
│           ├── marts.yml                             # Data quality tests & column documentation
│           └── fct_creative_funnel_performance.sql   # Final incremental mart with funnel & ROAS KPIs
├── docs/
│   └── images/
│       └── .gitkeep                                  # Place `architecture-diagram.png` here
├── scripts/
│   └── init_staged_commits.sh                        # Natural ordered Git commit history generator
├── src/
│   ├── extract/
│   │   ├── http_client.py                            # Pure functional HTTP client with backoff + jitter
│   │   ├── meta_async_extractor.py                   # Meta Async Report API (POST -> Poll -> Stream)
│   │   └── normalizer.py                             # Pure schema normalization & SHA-256 key builder
│   ├── load/
│   │   ├── gcs_loader.py                             # Idempotent Local / GCS Hive-partitioned JSONL loader
│   │   └── bigquery_loader.py                        # Idempotent BigQuery `WRITE_TRUNCATE` partition loader
│   └── pipeline/
│       └── run_el_pipeline.py                        # Functional Extract -> Load CLI orchestrator
├── .env.example                                      # Environment variable template
├── .gitignore                                        # Exclusion rules for secrets, caches, and outputs
├── requirements.txt                                  # Python dependencies
└── README.md                                         # Architecture documentation & quickstart guide
```

---

## Quickstart: Local Simulation & Git Push

### 1. Run Local Functional Extract-Load Simulation (`--dry-run`)
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env

python -m src.pipeline.run_el_pipeline \
  --account-id act_000000000000000 \
  --date 2026-12-13 \
  --dry-run \
  --output-dir ./sample_output/raw/meta_ads
```

### 2. Generate Natural Ordered Commits & Push to GitHub
```bash
chmod +x scripts/init_staged_commits.sh
./scripts/init_staged_commits.sh

gh repo create meta-marketing-api-data-pipeline-blueprint --public --source=. --remote=origin --push
```
