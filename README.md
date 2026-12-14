# Tech & Data Job Market Intelligence Pipeline

An end-to-end **Data Engineering & Data Analytics** pipeline that collects live Tech & Data job postings from multiple public sources, cleans and normalizes them in **Python**, loads them into a normalized **3NF SQL Server** database, analyzes skill demand and salary trends with **T-SQL & Python EDA**, and delivers an interactive **Excel & Power Query** executive dashboard.

## Architecture (ETL Pipeline)

```text
[Public Job APIs & XML/HTML Feeds]
        │  1. Extract (Python: requests + BeautifulSoup + Rate Limiting)
        ▼
[data/raw/]  (Immutable raw JSON/CSV snapshots)
        │  2. Transform (Pandas + Regex Skill Extraction + Normalization)
        ▼
[data/processed/]  (Clean relational CSVs: companies, jobs, skills, job_skills)
        │  3. Load (pyodbc -> SQL Server Express 3NF Database)
        ▼
[SQL Server (SSMS)]  (Analytical T-SQL: CTEs, Window Functions, Self-Join Co-occurrence)
        │  4. Analyze & Visualize
        ▼
[Python Storytelling EDA Notebook]  +  [Excel & Power Query Interactive Dashboard]
```

## Tech Stack
- **Data Extraction:** Python (`requests`, `BeautifulSoup4`)
- **Data Cleaning & EDA:** `pandas`, `numpy`, `matplotlib`, `seaborn`
- **Database & SQL:** Microsoft SQL Server Express (`SSMS`), T-SQL (`3NF`, `CTEs`, `Window Functions`, `Self-Joins`), `pyodbc`
- **BI & Reporting:** Microsoft Excel & Power Query

## Project Structure
- `data/raw/` — Raw unmodified extracted snapshots (gitignored)
- `data/processed/` — Cleaned & normalized tables ready for SQL Server
- `src/` — Python extraction & SQL Server loading scripts (`01_extract_jobs.py`, `02_load_sqlserver.py`)
- `sql/` — T-SQL DDL schema (`01_create_schema.sql`) & analytical queries (`02_analytical_queries.sql`)
- `notebooks/` — Data Cleaning & 3NF Prep (`01_data_cleaning.ipynb`) + Storytelling EDA Notebook (`02_job_market_eda.ipynb`)
- `dashboard/` — Excel & Power Query interactive dashboard
- `assets/` — Visuals, ERD diagram, and presentation slides

---
*Built step-by-step by **Ahmed Amir** (CS & AI Student).*
