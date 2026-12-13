"""
Stage 2 — TRANSFORM (Data Cleaning, Normalization, Skill Extraction & 3NF Split)
================================================================================
Reads the immutable raw snapshot (`data/raw/raw_jobs_latest.json`) and performs
7 production-grade transformation steps:
  1. Deduplication (removes exact source duplicates + cross-query company/title overlaps)
  2. Date Standardization (unifies Unix timestamps, ISO-8601, RFC-2822, and YYYY-MM-DD)
  3. Work Mode & Market Segment Normalization ('OnSite' -> 'On-site', Egypt/MENA detection)
  4. Seniority Normalization + Title Fallback Inference (Entry / Mid / Senior / Lead / Manager)
  5. Role Classification (`normalized_role` + `is_data_ai_role` flag)
  6. Salary Currency Normalization to Annual USD + Outlier Guardrails
  7. HTML Cleaning & Word-Boundary Regex Skill Extraction (45+ Tech & Data skills)

Output (4 Normalized 3NF Tables saved to `data/processed/` — ready for SQL Server):
  - companies.csv   (company_id, company_name)
  - jobs.csv        (job_id, company_id, ..., salary_mid_usd, posted_date, ...)
  - skills.csv      (skill_id, skill_name, skill_category)
  - job_skills.csv  (job_id, skill_id)  <-- Many-to-Many Junction Table!
"""

import html
import json
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_FILE = PROJECT_ROOT / "data" / "raw" / "raw_jobs_latest.json"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# 1. Exchange Rates (Approximate Annual Reference Rates -> USD)
#    Used ONLY to compare salaries on a single currency scale (USD).
# ---------------------------------------------------------------------------
FX_TO_USD: dict[str, float] = {
    "USD": 1.00,
    "EUR": 1.08,
    "GBP": 1.27,
    "CAD": 0.72,
    "AUD": 0.65,
    "NZD": 0.60,
    "CHF": 1.13,
    "SGD": 0.75,
    "AED": 0.272,
    "SAR": 0.267,
    "EGP": 0.020,
    "INR": 0.012,
    "PLN": 0.25,
    "CZK": 0.043,
    "MXN": 0.050,
    "BRL": 0.17,
    "PHP": 0.017,
    "ZAR": 0.055,
    "RON": 0.22,
    "TRY": 0.029,
    "HKD": 0.128,
    "CNY": 0.138,
    "ILS": 0.27,
    "COP": 0.00023,
    "PKR": 0.0036,
    "TWD": 0.031,
    "NPR": 0.0074,
    "LKR": 0.0034,
    "MUR": 0.022,
}


# ---------------------------------------------------------------------------
# 2. Curated Tech & Data Skill Taxonomy (Regex Patterns with Word Boundaries)
#    Format: (Canonical Skill Name, Category, Compiled Regex Pattern)
# ---------------------------------------------------------------------------
SKILL_DEFINITIONS: list[tuple[str, str, str]] = [
    # Programming Languages
    ("Python", "Programming", r"\bpython\b"),
    ("R", "Programming", r"(?<![a-zA-Z0-9])r(?:\s+programming|\s+studio|\s+language|(?=[,/]\s*(?:python|sql|sas|spss|tableau)))\b|\brstudio\b"),
    ("JavaScript", "Programming", r"\bjavascript\b|\bjs\b"),
    ("TypeScript", "Programming", r"\btypescript\b"),
    ("Java", "Programming", r"\bjava\b(?!\s*script)"),
    ("C++", "Programming", r"(?<!\w)c\+\+(?!\w)"),
    ("C#", "Programming", r"(?<!\w)c#(?!\w)|\bcsharp\b"),
    ("Scala", "Programming", r"\bscala\b"),
    ("Go", "Programming", r"\bgolang\b|\bgo\s+(?:developer|engineer|programming)\b"),
    ("Bash / Shell", "Programming", r"\bbash\b|\bshell\s+script"),
    # Databases & SQL
    ("SQL", "Databases & SQL", r"\bsql\b|\bt-sql\b|\bpl/sql\b"),
    ("SQL Server", "Databases & SQL", r"\bsql\s+server\b|\bmssql\b|\bssms\b"),
    ("PostgreSQL", "Databases & SQL", r"\bpostgres(?:ql)?\b"),
    ("MySQL", "Databases & SQL", r"\bmysql\b"),
    ("Oracle", "Databases & SQL", r"\boracle\b"),
    ("MongoDB", "Databases & SQL", r"\bmongodb\b"),
    ("Snowflake", "Databases & SQL", r"\bsnowflake\b"),
    ("BigQuery", "Databases & SQL", r"\bbigquery\b"),
    ("Redshift", "Databases & SQL", r"\bredshift\b"),
    ("NoSQL", "Databases & SQL", r"\bnosql\b"),
    # BI & Visualization
    ("Excel", "BI & Visualization", r"\bexcel\b|\bpower\s+query\b|\bpivot\s+table"),
    ("Power BI", "BI & Visualization", r"\bpower\s*bi\b|\bdax\b"),
    ("Tableau", "BI & Visualization", r"\btableau\b"),
    ("Looker", "BI & Visualization", r"\blooker\b"),
    ("Google Sheets", "BI & Visualization", r"\bgoogle\s+sheets\b"),
    ("Matplotlib / Seaborn", "BI & Visualization", r"\bmatplotlib\b|\bseaborn\b|\bplotly\b"),
    # Data Engineering & Big Data
    ("ETL / Data Pipelines", "Data Engineering", r"\betl\b|\belt\b|\bdata\s+pipeline"),
    ("Apache Spark", "Data Engineering", r"\bspark\b|\bpyspark\b"),
    ("Apache Airflow", "Data Engineering", r"\bairflow\b"),
    ("dbt", "Data Engineering", r"\bdbt\b"),
    ("Kafka", "Data Engineering", r"\bkafka\b"),
    ("Databricks", "Data Engineering", r"\bdatabricks\b"),
    ("Data Warehousing", "Data Engineering", r"\bdata\s+warehous|\bstar\s+schema\b"),
    # Python Data & AI / Machine Learning
    ("Pandas", "AI & Machine Learning", r"\bpandas\b"),
    ("NumPy", "AI & Machine Learning", r"\bnumpy\b"),
    ("Scikit-learn", "AI & Machine Learning", r"\bscikit-?learn\b|\bsklearn\b"),
    ("Machine Learning", "AI & Machine Learning", r"\bmachine\s+learning\b|\bml\s+model"),
    ("Deep Learning", "AI & Machine Learning", r"\bdeep\s+learning\b|\bneural\s+network"),
    ("PyTorch", "AI & Machine Learning", r"\bpytorch\b"),
    ("TensorFlow", "AI & Machine Learning", r"\btensorflow\b|\bkeras\b"),
    ("LLMs / GenAI", "AI & Machine Learning", r"\bllm\b|\bllms\b|\bgenerative\s+ai\b|\bgenai\b|\bopenai\b|\blangchain\b|\brag\b"),
    ("NLP", "AI & Machine Learning", r"\bnlp\b|\bnatural\s+language\s+processing\b"),
    ("Statistics / A/B Testing", "AI & Machine Learning", r"\bstatistics\b|\bstatistical\b|\ba/b\s+test|\bhypothesis\s+test"),
    # Cloud & DevOps
    ("AWS", "Cloud & DevOps", r"\baws\b|\bamazon\s+web\s+services\b"),
    ("Azure", "Cloud & DevOps", r"\bazure\b"),
    ("GCP", "Cloud & DevOps", r"\bgcp\b|\bgoogle\s+cloud\b"),
    ("Docker", "Cloud & DevOps", r"\bdocker\b"),
    ("Kubernetes", "Cloud & DevOps", r"\bkubernetes\b|\bk8s\b"),
    ("Git / GitHub", "Cloud & DevOps", r"\bgit\b|\bgithub\b|\bgitlab\b"),
    ("CI/CD", "Cloud & DevOps", r"\bci/cd\b|\bgithub\s+actions\b|\bjenkins\b"),
    ("APIs / REST", "Cloud & DevOps", r"\brest\s*api\b|\bapis?\b|\bgraphql\b"),
]

COMPILED_SKILLS = [
    (idx, name, cat, re.compile(pattern, re.IGNORECASE))
    for idx, (name, cat, pattern) in enumerate(SKILL_DEFINITIONS, start=1)
]


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------
def strip_html(raw_html: str) -> str:
    """Convert raw HTML description into clean plain text quickly."""
    if not raw_html:
        return ""
    text = html.unescape(str(raw_html))
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def parse_posted_date(raw_val) -> str | None:
    """Unify 5 different date formats (Unix, ISO-8601, RFC-2822, YYYY-MM-DD) -> YYYY-MM-DD."""
    if raw_val is None or raw_val == "":
        return None

    # Case 1: Unix timestamp (int/float or numeric string)
    if isinstance(raw_val, (int, float)):
        try:
            return datetime.fromtimestamp(raw_val, tz=timezone.utc).strftime("%Y-%m-%d")
        except (OSError, ValueError, OverflowError):
            return None

    s = str(raw_val).strip()
    if s.isdigit():
        try:
            return datetime.fromtimestamp(int(s), tz=timezone.utc).strftime("%Y-%m-%d")
        except (OSError, ValueError, OverflowError):
            return None

    # Case 2: ISO-8601 (e.g., 2026-12-12T13:00:09+00:00 or 2026-12-13T15:28:07.751Z or 2026-09-27)
    try:
        iso_clean = s.replace("Z", "+00:00")
        return datetime.fromisoformat(iso_clean).strftime("%Y-%m-%d")
    except ValueError:
        pass

    # Case 3: RFC-2822 (e.g., Wed, 09 Dec 2026 15:54:32 +0000)
    try:
        return parsedate_to_datetime(s).strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        pass

    # Case 4: Fallback regex YYYY-MM-DD inside string
    m = re.search(r"\d{4}-\d{2}-\d{2}", s)
    return m.group(0) if m else None


def normalize_work_mode(raw_mode: str | None, location: str | None, is_remote: bool) -> str:
    """Standardize work mode into exactly 3 clean values: Remote, Hybrid, On-site."""
    combined = f"{raw_mode or ''} {location or ''}".lower()
    if "hybrid" in combined:
        return "Hybrid"
    if is_remote or "remote" in combined or "anywhere" in combined or "worldwide" in combined:
        return "Remote"
    return "On-site"


def normalize_market_segment(raw_segment: str | None, location: str | None) -> str:
    """Detect Egypt/MENA vs Europe/Global vs Global Remote consistently."""
    loc = (location or "").lower()
    mena_keywords = [
        "egypt", "cairo", "giza", "alexandria", "maadi", "smart village",
        "saudi", "riyadh", "jeddah", "ksa",
        "uae", "dubai", "abu dhabi", "emirates",
        "qatar", "doha", "kuwait", "bahrain", "oman", "jordan", "amman", "mena", "middle east",
    ]
    if raw_segment == "Egypt/MENA" or any(k in loc for k in mena_keywords):
        return "Egypt/MENA"
    if raw_segment == "Europe/Global":
        return "Europe/Global"
    return "Global Remote"


def normalize_seniority(raw_seniority: str | None, title: str) -> str:
    """Standardize seniority into 5 clean levels using raw field + job title fallback."""
    text = f"{raw_seniority or ''} {title or ''}".lower()

    if any(k in text for k in ["intern", "internship", "graduate", "trainee", "entry", "junior", "jr.", "jr ", "associate", "fresh"]):
        return "Entry / Junior"
    if any(k in text for k in ["vp", "vice president", "director", "head of", "chief", "cxo", "cto", "cdo", "executive"]):
        return "Director / Executive"
    if any(k in text for k in ["manager", "lead", "principal", "staff", "architect"]):
        return "Lead / Manager"
    if any(k in text for k in ["senior", "sr.", "sr ", "iii", "iv"]):
        return "Senior"
    if any(k in text for k in ["mid", "intermediate", "ii", "specialist", "experienced"]):
        return "Mid-Level"
    return "Unspecified"


def classify_role(title: str) -> tuple[str, int]:
    """Map noisy job titles into canonical roles and return (normalized_role, is_data_ai_role)."""
    t = (title or "").lower()

    if any(k in t for k in ["analytics engineer"]):
        return "Analytics Engineer", 1
    if any(k in t for k in ["data engineer", "etl engineer", "etl developer", "big data", "data platform", "database engineer", "data warehouse"]):
        return "Data Engineer", 1
    if any(k in t for k in ["machine learning", "ml engineer", "ai engineer", "llm", "genai", "deep learning", "nlp", "computer vision", "mlops", "artificial intelligence"]):
        return "AI / ML Engineer", 1
    if any(k in t for k in ["data scientist", "applied scientist", "research scientist", "quantitative"]):
        return "Data Scientist", 1
    if any(k in t for k in ["business intelligence", "bi analyst", "bi developer", "power bi", "tableau", "looker", "reporting analyst"]):
        return "BI Developer / Analyst", 1
    if any(k in t for k in ["data analyst", "analytics analyst", "product analyst", "marketing analyst", "business analyst", "insights analyst", "crm analyst", "financial analyst", "operations analyst", "data specialist"]):
        return "Data / Business Analyst", 1
    if any(k in t for k in ["software", "backend", "frontend", "full stack", "fullstack", "developer", "devops", "cloud", "sre", "qa ", "quality assurance", "tester", "ios", "android", "mobile"]):
        return "Software / Cloud Engineer", 0
    if any(k in t for k in ["product manager", "project manager", "scrum", "delivery manager"]):
        return "Product / Project Mgmt", 0
    return "Other Tech & Business", 0


def normalize_salary_to_usd(
    s_min, s_max, currency: str | None
) -> tuple[float | None, float | None, float | None, str | None]:
    """Convert raw salaries into Annual USD with sanity guardrails ($10k - $600k)."""
    if not currency:
        return None, None, None, None

    curr = str(currency).strip().upper()
    rate = FX_TO_USD.get(curr)
    if rate is None:
        return None, None, None, curr

    def to_float(v):
        try:
            val = float(v)
            return val if val > 0 else None
        except (TypeError, ValueError):
            return None

    vmin = to_float(s_min)
    vmax = to_float(s_max)
    if vmin is None and vmax is None:
        return None, None, None, curr

    # Convert to USD
    usd_min = round(vmin * rate, 2) if vmin is not None else None
    usd_max = round(vmax * rate, 2) if vmax is not None else None

    # Fix inverted min/max if source swapped them
    if usd_min and usd_max and usd_min > usd_max:
        usd_min, usd_max = usd_max, usd_min

    # Compute midpoint
    if usd_min and usd_max:
        usd_mid = round((usd_min + usd_max) / 2, 2)
    else:
        usd_mid = usd_min or usd_max

    # Guardrail: filter out hourly rates (< $10,000/yr) or obvious data-entry errors (> $600,000/yr)
    if usd_mid is None or usd_mid < 10_000 or usd_mid > 600_000:
        return None, None, None, curr

    return usd_min, usd_max, usd_mid, curr


# ---------------------------------------------------------------------------
# Main Transformation Pipeline
# ---------------------------------------------------------------------------
def main() -> None:
    print("=" * 72)
    print("  STAGE 2: DATA CLEANING, NORMALIZATION & 3NF TRANSFORMATION")
    print("=" * 72)

    if not RAW_FILE.exists():
        raise FileNotFoundError(f"Raw data file not found: {RAW_FILE}. Run Stage 1 first!")

    with open(RAW_FILE, "r", encoding="utf-8") as f:
        raw_records = json.load(f)

    print(f"[1/6] Loaded {len(raw_records):,} raw records from {RAW_FILE.name}")

    # -----------------------------------------------------------------------
    # Step 1: Deduplication
    # -----------------------------------------------------------------------
    seen_source_ids: set[tuple[str, str]] = set()
    seen_company_title: set[tuple[str, str]] = set()
    unique_records: list[dict] = []

    for rec in raw_records:
        title = (rec.get("title") or "").strip()
        company = (rec.get("company") or "Unknown").strip()
        if not title:
            continue

        src_key = (rec.get("source", ""), str(rec.get("source_job_id") or ""))
        ct_key = (company.lower(), title.lower())

        if src_key in seen_source_ids or ct_key in seen_company_title:
            continue

        seen_source_ids.add(src_key)
        seen_company_title.add(ct_key)
        unique_records.append(rec)

    removed_dups = len(raw_records) - len(unique_records)
    print(f"[2/6] Deduplication: removed {removed_dups:,} duplicates -> {len(unique_records):,} unique jobs remain")

    # -----------------------------------------------------------------------
    # Step 2: Build Normalized 3NF Tables (companies, jobs, skills, job_skills)
    # -----------------------------------------------------------------------
    company_to_id: dict[str, int] = {}
    companies_rows: list[dict] = []
    jobs_rows: list[dict] = []
    job_skills_rows: list[dict] = []

    print("[3/6] Normalizing fields, currencies, dates & extracting 51 skills...")
    for job_id, rec in enumerate(unique_records, start=1):
        company_name = (rec.get("company") or "Unknown").strip()
        company_key = company_name.lower()
        if company_key not in company_to_id:
            cid = len(company_to_id) + 1
            company_to_id[company_key] = cid
            companies_rows.append(
                {
                    "company_id": cid,
                    "company_name": company_name[:200],
                }
            )
        company_id = company_to_id[company_key]

        title = (rec.get("title") or "").strip()
        location = (rec.get("location") or "Unspecified").strip()
        work_mode = normalize_work_mode(rec.get("work_mode_raw"), location, bool(rec.get("is_remote")))
        market_segment = normalize_market_segment(rec.get("market_segment"), location)
        seniority_level = normalize_seniority(rec.get("seniority_raw"), title)
        normalized_role, is_data_ai_role = classify_role(title)
        posted_date = parse_posted_date(rec.get("posted_at_raw"))

        usd_min, usd_max, usd_mid, orig_curr = normalize_salary_to_usd(
            rec.get("salary_min"), rec.get("salary_max"), rec.get("salary_currency")
        )

        # Clean HTML description + combine with title & tags for accurate skill extraction
        desc_plain = strip_html(rec.get("description_html") or "")
        tags_text = " ".join(str(t) for t in (rec.get("tags_raw") or []))
        full_search_text = f"{title} {tags_text} {desc_plain}"

        matched_skills = 0
        for skill_id, _skill_name, _cat, pattern in COMPILED_SKILLS:
            if pattern.search(full_search_text):
                job_skills_rows.append({"job_id": job_id, "skill_id": skill_id})
                matched_skills += 1

        jobs_rows.append(
            {
                "job_id": job_id,
                "company_id": company_id,
                "source": rec.get("source"),
                "market_segment": market_segment,
                "title": title[:300],
                "normalized_role": normalized_role,
                "is_data_ai_role": is_data_ai_role,
                "seniority_level": seniority_level,
                "work_mode": work_mode,
                "employment_type": (rec.get("employment_type") or "Unspecified")[:100],
                "location": location[:250],
                "salary_min_usd": usd_min,
                "salary_max_usd": usd_max,
                "salary_mid_usd": usd_mid,
                "original_currency": orig_curr,
                "posted_date": posted_date,
                "skills_count": matched_skills,
                "job_url": (rec.get("job_url") or "")[:500],
            }
        )

    skills_rows = [
        {"skill_id": sid, "skill_name": name, "skill_category": cat}
        for sid, name, cat, _pat in COMPILED_SKILLS
    ]

    # -----------------------------------------------------------------------
    # Step 3: Convert to DataFrames & Save 4 Clean 3NF CSVs
    # -----------------------------------------------------------------------
    df_companies = pd.DataFrame(companies_rows)
    df_jobs = pd.DataFrame(jobs_rows)
    df_skills = pd.DataFrame(skills_rows)
    df_job_skills = pd.DataFrame(job_skills_rows)

    print("[4/6] Writing 4 normalized 3NF tables to data/processed/...")
    df_companies.to_csv(PROCESSED_DIR / "companies.csv", index=False, encoding="utf-8-sig")
    df_jobs.to_csv(PROCESSED_DIR / "jobs.csv", index=False, encoding="utf-8-sig")
    df_skills.to_csv(PROCESSED_DIR / "skills.csv", index=False, encoding="utf-8-sig")
    df_job_skills.to_csv(PROCESSED_DIR / "job_skills.csv", index=False, encoding="utf-8-sig")

    # -----------------------------------------------------------------------
    # Step 4: Data Quality Audit Summary
    # -----------------------------------------------------------------------
    print("\n[5/6] DATA QUALITY & COVERAGE SUMMARY:")
    print(f"  - companies.csv   : {len(df_companies):,} unique companies")
    print(f"  - jobs.csv        : {len(df_jobs):,} clean unique jobs")
    print(f"  - skills.csv      : {len(df_skills):,} standardized skills across {df_skills['skill_category'].nunique()} categories")
    print(f"  - job_skills.csv  : {len(df_job_skills):,} job-to-skill links (avg {len(df_job_skills)/len(df_jobs):.1f} skills/job)")

    print("\n[6/6] QUICK BREAKDOWN:")
    print("  Market Segments:")
    for seg, cnt in df_jobs["market_segment"].value_counts().items():
        print(f"    * {seg:16s}: {cnt:,}")

    print("  Role Categories:")
    for role, cnt in df_jobs["normalized_role"].value_counts().items():
        print(f"    * {role:26s}: {cnt:,}")

    print("  Work Modes:")
    for wm, cnt in df_jobs["work_mode"].value_counts().items():
        print(f"    * {wm:12s}: {cnt:,}")

    valid_sal = df_jobs["salary_mid_usd"].notna().sum()
    print(f"  Valid Annual USD Salaries: {valid_sal:,} jobs (Median = ${df_jobs['salary_mid_usd'].median():,.0f}/yr)")

    top_skills = (
        df_job_skills.merge(df_skills, on="skill_id")["skill_name"]
        .value_counts()
        .head(10)
    )
    print("  Top 10 Most In-Demand Skills:")
    for sk, cnt in top_skills.items():
        print(f"    * {sk:22s}: {cnt:,} jobs")

    print("\n" + "=" * 72)
    print("  STAGE 2 COMPLETE! Clean 3NF tables are ready for SQL Server.")
    print("=" * 72)


if __name__ == "__main__":
    main()
