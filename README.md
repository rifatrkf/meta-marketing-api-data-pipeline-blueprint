# Meta Marketing API Data Pipeline Blueprint

> **Disclaimer:** This repository is a *sanitized conceptual & architectural blueprint* created for AI Engineer and Growth Data Engineer portfolio demonstration. All code structures, schemas, and sample payloads are 100% sanitized and free from proprietary company logic, Non-Disclosure Agreement (NDA) protected details, API credentials, or real brand identifiers.

---

## Architecture Overview

This pipeline ingests ad delivery, creative video engagement, and conversion attribution telemetry from the **Meta Marketing API (Asynchronous Reporting)** into a unified *Single Source of Truth* (SSOT) on Google Cloud. It enables Growth, Creative Strategy, and Performance Marketing teams to quantify how creative iterations impact acquisition efficiency and downstream conversion performance.

![Meta Marketing API Data Pipeline Architecture](docs/images/architecture-diagram.png)

---

## Architecture & Business Logic

### 1. Why Meta Asynchronous Report API?
Per official **Meta Marketing API Insights Best Practices**, querying granular Ad/Creative-level breakdowns with video engagement actions and multiple attribution windows is computationally heavy and prone to HTTP timeouts when requested synchronously (`GET /{account-id}/insights`). Therefore, the extractor implements Meta's official three-stage asynchronous lifecycle:
1. **Job Creation (`POST /{ad-account-id}/insights`):** Submits query parameters to schedule an asynchronous report job on Meta's servers and obtains a `report_run_id`.
2. **Status Polling (`GET /{report-run-id}`):** Polls `async_status` and `async_percent_completion` until the job reaches `Job Completed` (gracefully handling `Job Failed`, `Job Skipped`, and timeouts).
3. **Paginated Retrieval (`GET /{report-run-id}/insights`):** Streams completed report rows via cursor-based pagination (`paging.next`).

### 2. Why a T-1 (1-Day Delay) Refresh Cadence?
The pipeline runs on a **T-1** daily batch schedule (ingesting complete data through `D-1` 23:59 ad account timezone) rather than real-time streaming for three core reasons:
1. **Learning Phase & Delivery Stabilization:** Meta's auction pacing algorithm continuously calibrates impression delivery and spend throughout the day; intraday metrics exhibit high variance before daily settlement.
2. **Attribution Window Maturation:** E-commerce conversions frequently occur hours after an initial ad click or view (`1-day view / 7-day click` attribution). A T-1 cadence ensures Meta Pixel / Conversions API attribution logs have matured and aligned with ad clicks.
3. **Cost Efficiency & Idempotency:** Date-partitioned daily batches (`dt=YYYY-MM-DD`) minimize redundant API calls, avoid rate-limit pressure, and support idempotent atomic overwrites per date partition.

### 3. Connecting Controllable Input Metrics to Dependent Output Metrics
To prevent media buying decisions driven solely by vanity metrics, the data model separates KPIs into two causal layers:

- **Controllable Input Metrics (Levers Controlled by Creative & Media Teams):**
  - **Creative Velocity (Video Volume):** Number of new creative concepts, angles, and hooks shipped per week.
  - **Spend & CPM (*Cost Per Mille*):** Budget allocation and auction reach cost per 1,000 impressions.
  - **Hook Rate (`3s Video Views / Impressions`):** Measures the thumb-stopping power of the opening 3 seconds.
  - **6s View Focus Rate (`6s Video Views / Impressions`):** Measures early narrative retention immediately following the initial hook.
  - **CTR (*Link Click-Through Rate*):** Measures Call-to-Action (CTA) clarity and offer relevance to drive outbound landing page traffic.
- **Dependent Output Metrics (Downstream Business Outcomes):**
  - **CVR (*Conversion Rate*):** Percentage of outbound link clicks converting into attributed orders.
  - **CPA (*Cost Per Acquisition*) & Net ROAS (*Return on Ad Spend*):** Acquisition cost efficiency and net conversion value divided by ad spend.
  - **SKU-Level Sales:** Direct attribution of unit sales per product SKU back to individual creative variants via standardized naming tags.

---

## Repository Structure

```text
meta-marketing-api-data-pipeline-blueprint/
├── config/
│   └── naming_convention_schema.yml             # Standardized campaign & creative naming taxonomy
├── docs/
│   └── images/
│       └── architecture-diagram.png             # End-to-end cloud architecture diagram
├── models/
│   └── marts/
│       └── fct_creative_funnel_performance.sql  # Incremental dbt/SQL mart for creative funnel KPIs
├── scripts/
│   └── init_staged_commits.sh                   # Automated natural ordered Git commit generator
├── src/
│   └── extractors/
│       ├── __init__.py
│       └── meta_ads_extractor.py                # Meta Async Report API Python extractor + dry-run
├── .env.example                                 # Environment variable template
├── .gitignore                                   # Exclusion rules for secrets, caches, and local data
├── requirements.txt                             # Python dependencies
└── README.md                                    # Architecture documentation & quickstart guide
```

---

## Local Simulation & Natural Git Commit History

### 1. Setup & Run Local Async Report Simulation (`--dry-run`)
```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env

python -m src.extractors.meta_ads_extractor \
  --account-id act_000000000000000 \
  --date 2026-12-13 \
  --dry-run \
  --output-dir ./sample_output
```

### 2. Initialize Chronological Commits & Push to GitHub
Run the included helper script to generate a clean, natural commit history across architectural layers:
```bash
chmod +x scripts/init_staged_commits.sh
./scripts/init_staged_commits.sh

# Create your public GitHub repository and push via GitHub CLI
gh repo create meta-marketing-api-data-pipeline-blueprint --public --source=. --remote=origin --push
```