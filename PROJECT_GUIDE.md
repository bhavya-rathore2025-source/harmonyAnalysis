# HarmonyAnalysis — Complete Project Guide & Decision Log

A plain-English reference for how the **HarmonyAnalysis** SEO pipeline works for **`harmonybreath.com`**, why each technical choice was made, and what is currently in progress.

---

## 1. What This Project Does (Big Picture)

HarmonyAnalysis automatically pulls organic search performance data from **Google Search Console** and **Bing Webmaster Tools**, cleans and enriches it in **Databricks**, and feeds **Power BI** dashboards to answer:
- How much traffic comes from **Google vs. Bing**?
- Which **breathing techniques** (e.g., `box-breathing`, `wim-hof`, `4-7-8-breathing`) and **languages** (`en`, `es`, `de`, `fr`, `it`, `pt`, `ja`) get the most impressions and clicks?
- Which keywords are sitting on **Page 2 of Google (positions 10–20)** with high impressions so we can push them to Page 1?

---

## 2. End-to-End Architecture

```text
[ config/config.yaml ]  (Target domain, lookback_days, brand keywords)
          │
          ▼
1. Bronze Ingestion (notebooks/00_extract_api_to_raw.py)
   ├── Google Search Console API ──▶ raw_google_search
   ├── Bing GetQueryStats API    ──▶ raw_bing_search
   └── Bing GetPageStats API     ──▶ raw_bing_page_search
          │
          ▼
2. Silver Cleaning & Enrichment (notebooks/01_clean_and_transform.sql)
   ├── silver_google_search      (normalized path, language, technique)
   ├── silver_bing_page_search   (normalized path, language, technique, spike filtered)
   ├── silver_bing_search        (keywords, spike filtered)
   └── google_latest / bing_latest / bing_latest_page  (MAX(date) snapshots)
          │
          ▼
3. Gold Summaries (notebooks/Basic Calculations.ipynb)
   ├── technique_summary         (Google + Bing totals by technique)
   └── language_summary          (Google + Bing totals by language)
          │
          ▼
4. Power BI Semantic Model & Dashboards (power_bi/)
   ├── _Measures (DAX), Dim_Date, Dim_Page
   └── 3-Page Report Suite (Currently Building)
```

All Databricks tables live in Unity Catalog under **`harmony_catalog.seo_analytics`**, orchestrated sequentially by the **`Data Refresh`** Databricks Job:
`FetchData` (`00_extract_api_to_raw`) $\rightarrow$ `TransformData` (`01_clean_and_transform`) $\rightarrow$ `Summary_Tables` (`Basic Calculations`).

---

## 3. Power BI Model Tables Explained (`_Measures`, `Dim_Date`, `Dim_Page`)

In Power BI, these three special tables glue the report together so visuals from Google and Bing work seamlessly side-by-side:

| Table | What it is | Why we use it |
| :--- | :--- | :--- |
| **`_Measures`** | An empty holder table containing all DAX formulas from [`power_bi/measures.dax`](power_bi/measures.dax) (Clicks, Impressions, CTR, Weighted Avg Position, MoM %, Striking Distance Flag, etc.). | Keeps every metric organized in one folder at the top of the Data pane instead of scattering formulas across 6 different tables. |
| **`Dim_Date`** | A shared calendar table (`Date`, `Year`, `Month Number`, `Month Name`, `Quarter`) spanning the min–max dates across your data, linked to `silver_google_search[date]`, `silver_bing_page_search[date]`, and `silver_bing_search[date]`. | **1.** Lets a single date slicer filter both Google and Bing simultaneously.<br>**2.** Required for time-intelligence DAX like `DATEADD(..., -1, MONTH)` (Month-over-Month %). |
| **`Dim_Page`** | A shared page/content lookup table created in Power BI (listing unique pages/techniques/languages) linked to Google and Bing page tables. | Lets a single `technique` or `language` slicer filter both Google and Bing charts together instead of needing separate slicers for each search engine. |

*(Tip: In `01_clean_and_transform.sql`, Google `page` currently omits the leading `/`—e.g. `box-breathing`—while Bing `parse_url` keeps it—e.g. `/box-breathing`. Keep this in mind if joining `Dim_Page` directly on `page`.)*

---

## 4. Key Design Decisions ("Why We Did This Instead of That")

### Why Databricks Notebooks instead of local Python scripts?
- Earlier local ETL scripts (`src/` and `run_local_pipeline.py`) were removed so ingestion, transformation, and scheduling run 100% in the cloud via Databricks Serverless Jobs—no need to manually run scripts on a laptop.

### Why keep Bronze (`raw_*`) separate from Silver (`silver_*`)?
- `raw_*` stores exact API responses. When we needed to filter out a data anomaly (like the Nov 2026 Bing bot spike) or adjust URL parsing, we only had to re-run Silver (`01_clean_and_transform.sql`) without re-calling external APIs or losing original data.

### Why Google has `query = NULL` rows (the 2-stream trick)
- Google Search Console hides rare/private queries when querying `["date", "query", "page"]`. If you only kept revealed queries, your total clicks would be too low.
- **Alternative rejected**: Dropping null queries (loses real traffic) or maintaining two separate Google tables (causes confusion and double-counting).
- **What we did**: `00_extract_api_to_raw.py` pulls both `["date", "query", "page"]` and `["date", "page"]`, subtracts revealed totals from page totals, and inserts the remainder as `query = NULL` in `raw_google_search`.
  - Result: **100% accurate site clicks/impressions in one table**, while `[Google Weighted Avg Position]` in `measures.dax` filters out `NULL` queries so those placeholder rows don't skew keyword rankings.

### Why Bing has TWO tables (`silver_bing_search` vs. `silver_bing_page_search`)
- Unlike Google, Bing Webmaster API cannot return `(date, query, page)` together in one endpoint:
  - `GetQueryStats` $\rightarrow$ **`silver_bing_search`** gives **keyword** metrics (`query`), without URL/`language`/`technique`.
  - `GetPageStats` $\rightarrow$ **`silver_bing_page_search`** gives **100% page-level** traffic (`page`), with `language` and `technique` parsed from the URL.
- **Why executive totals use `silver_bing_page_search`**: Summing keyword stats misses hidden queries; `GetPageStats` captures total Bing traffic accurately.

### Why `lookback_days` switches between `overwrite` and Delta `MERGE` (instead of `append`)
- **Why not `append`?** Search engines revise the last few days of data (and GSC has a ~2-day lag). Blindly appending overlapping 7-day pulls creates duplicate rows.
- **Why not always `overwrite`?** Once older dates age out of API windows (especially Bing's rolling window), overwriting wipes out older history.
- **What we did**: Controlled by `lookback_days` in [`config/config.yaml`](config/config.yaml):
  - **`lookback_days > 7`** (currently `64` for full backfill/cleaning): Runs full Delta **`overwrite`**.
  - **`lookback_days <= 7`** (e.g., `7` for daily scheduled runs): Runs Delta **`MERGE`** (updates matching recent rows, inserts new days, and keeps all older history untouched).

### Why we filtered the Nov 2026 Bing spike with `(date == "2026-11-20") & (impressions > 500)`
- Bing Webmaster Tools recorded a sudden ~7.6K bot/scraper impression spike on Nov 15–16 for `スクエア呼吸法の効果` (`box-breathing`, `0.01%` CTR).
- Because Bing's API aggregates into **weekly Friday-ending buckets**, Nov 15–16 landed under **`2026-11-20`**.
- **Alternatives rejected**:
  - Dropping the top 1 row dynamically (would delete legitimate #1 traffic on future runs).
  - Dropping all of `2026-11-20` (would delete normal traffic from other keywords/techniques that week).
- **What we did**: Filtered `~((col("date").cast("string") == "2026-11-20") & (col("impressions") > 500))` in `01_clean_and_transform.sql` for both Bing Silver tables, leaving Bronze `raw_*` untouched.

### Why `Data Refresh` uses a Time Schedule (not a Table-Update Trigger)
- In Databricks Jobs, a trigger on `raw_*` table updates will not fire on its own to call external APIs—and if `FetchData` writes to `raw_*`, a job-level table trigger can re-trigger itself. A daily time-based **Schedule** is the right fit for API ingestion.

### Why Gold summary tables (`technique_summary`, `language_summary`) exist
- `Basic Calculations.ipynb` uses `CREATE OR REPLACE TABLE` with `UNION ALL` (keeping identical column order across Google and Bing branches) to pre-aggregate totals by `technique` and `language` for fast, clean Power BI charts.

### Why `*_latest` snapshot tables exist (and why Google = 1 day vs. Bing = 7 days)
- `01_clean_and_transform.sql` builds three single-date snapshot tables (`google_latest`, `bing_latest`, `bing_latest_page`) filtered to `MAX(date)`.
- They are intentionally **disconnected from `Dim_Date`** in Power BI so "Latest Pulse" KPI cards always show the newest numbers even when a user filters the page with a `Dim_Date` slicer.
- **Important cadence difference**:
  - **`google_latest`** holds **1 day** of data (the newest day available after Google's ~2-day lag).
  - **`bing_latest` / `bing_latest_page`** holds **7 days (1 week)** of data (because Bing's API groups stats into weekly Friday-ending buckets).
  - Do **not** add `Latest Google` + `Latest Bing` together or label Bing as "Latest 24h"—label them **"Latest Day (Google)"** and **"Latest Week (Bing)"**, and use the main Silver tables with `Dim_Date` (Week or Month) for apples-to-apples comparisons.

---

## 5. Currently Working On: Power BI Dashboard Suite (Pages 1–3)

Data ingestion, cleaning, anomaly filtering, and DAX measures are in place. Current focus is building the **3-page Power BI visual layer**:

### Page 1: Executive Overview (Traffic & Trends) — *In Progress*
*Answers: "How is the site performing overall, and how do Google & Bing compare?"*
- **New Card Visual (Top KPI Row)**: `[Total Search Clicks]` (with `[Total Clicks MoM %]` reference label), `[Total Search Impressions]`, `[Blended CTR]`, `[Most Popular Technique Name]`.
- **Line Chart**: `Dim_Date[Date]` (drilled to Week/Month since Bing is weekly) vs. `[Google Clicks]` & `[Bing Page Clicks]`.
- **Stacked / Clustered Bar Charts**: Top `technique` and `language` split by `Source` (Google vs. Bing), filtering out non-content routes (`about`, `terms`, `privacy`, `#` anchors).
- **Donut Chart**: Google vs. Bing Click Share (`[Google Clicks]` vs. `[Bing Page Clicks]`).
- **Slicers**: `Dim_Date[Date]` range slider + `language` dropdown (synced across pages).

### Page 2: SEO Opportunities (Google Search Console Deep Dive) — *Planned*
*Answers: "Which keywords are almost on Page 1 and worth optimizing?"*
- **Scatter Chart (Striking Distance Matrix)**: X-axis = `[Google Weighted Avg Position]` (1–30), Y-axis = `[Google Impressions]`, Size = `[Google Clicks]`, Details = `silver_google_search[query]` (excluding `NULL` queries). Targets bubbles at positions **10–20** with high impressions.
- **Keyword Table with Conditional Formatting**: `query`, `page`, `[Google Impressions]` (data bars), `[Google Clicks]`, `[Google CTR]` (color scale), `[Google Weighted Avg Position]`, `[Google Striking Distance Flag]`.
- **Privacy Gap Visual**: `[Google Revealed Keyword Clicks]` vs. `[Google Anonymized Clicks]` (`[Google Anonymized Traffic %]`).

### Page 3: Content & Language Strategy — *Planned*
*Answers: "Which breathing techniques and languages should we expand next?"*
- **Matrix Heatmap**: Rows = `technique`, Columns = `language`, Values = Impressions / Clicks with background color gradient.
- **Line and Stacked Column (Combo) Chart**: X-axis = `technique`, Columns = `[Google Impressions]`, Line = `[Google CTR]` (spots high-impression pages with weak titles/meta descriptions).

---

## 6. Small Cleanup Backlog (Optional Future Improvements)
1. **Switch to incremental daily runs**: Change `lookback_days` in [`config/config.yaml`](config/config.yaml) from `64` to `7` (so `Data Refresh` uses Delta `MERGE` instead of full `overwrite`) once satisfied with historical data.
2. **Unify `page` slashes**: Use `parse_url(page, 'PATH')` for Google too in [`notebooks/01_clean_and_transform.sql`](notebooks/01_clean_and_transform.sql) so Google and Bing `page` strings match identically (with leading `/`) when filtering via `Dim_Page`.
3. **Load remaining DAX measures**: Copy the rest of the formulas from [`power_bi/measures.dax`](power_bi/measures.dax) into `_Measures` as you build Pages 1–3 (and hide/delete the empty placeholder `Column` in `_Measures`).
4. **Add Brand vs. Non-Brand tagging**: Implement `brand_keywords` from `config.yaml` inside `01_clean_and_transform.sql` if you want a Brand vs. Non-Brand donut chart later.
5. **GSC Pagination**: Add a `startRow` loop in [`notebooks/00_extract_api_to_raw.py`](notebooks/00_extract_api_to_raw.py) if site traffic ever exceeds `25,000` rows per pull.
