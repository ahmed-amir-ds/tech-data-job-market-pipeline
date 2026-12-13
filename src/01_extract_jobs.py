"""
Stage 1 — EXTRACT (Multi-Source Global + Egypt & MENA Job Market Collector)
===========================================================================
Collects 7,500+ live Tech & Data job postings from 6 legitimate, open sources:
  1. Himalayas Search API (JSON + Pagination — Data/AI + Egypt/MENA queries, salaries & seniority)
  2. Arbeitnow API (JSON + Pagination — Remote & On-site mix across 25 pages)
  3. RemoteOK API (JSON — Tech tags & USD salary ranges)
  4. Jobicy API (JSON — Remote tech/data jobs by industry)
  5. WeWorkRemotely RSS Feed (BeautifulSoup XML/HTML Scraping!)
  6. Direct Egypt & MENA Tech Company ATS APIs (Official Public Careers APIs):
     - Workable: Robusta (Egypt), Integrant (Egypt), Foodics (MENA/KSA), Salla (KSA)
     - Ashby: Thndr (Egypt)
     - Greenhouse: Careem (Egypt/MENA), Tamara (KSA/UAE)
     - SmartRecruiters: DeliveryHero / Talabat (Egypt & Dubai)

Rule (Immutable Raw Layer):
  This script ONLY extracts and saves raw records into `data/raw/`.
  All cleaning, deduplication, currency normalization, and skill extraction
  happen in Stage 2 (`02_transform_jobs.py`).
"""

import html
import json
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

import requests
from bs4 import BeautifulSoup, XMLParsedAsHTMLWarning

# Silence BeautifulSoup XML-with-html.parser warning cleanly
warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "TechDataJobMarketResearch/1.0 (+https://github.com/ahmed-amir-ds)"
    ),
    "Accept": "application/json, text/html, application/xml;q=0.9, */*;q=0.8",
}

REQUEST_TIMEOUT = 20
RATE_LIMIT_SECONDS = 0.35
MAX_RETRIES = 2

# Connection Pooling: reuse TCP/TLS connections across 250+ requests (2x-3x faster!)
SESSION = requests.Session()
SESSION.headers.update(HEADERS)


# ---------------------------------------------------------------------------
# Helper: Safe HTTP GET with Polite 429 Backoff
# ---------------------------------------------------------------------------
def safe_get(url: str, params: dict | None = None) -> requests.Response | None:
    """Send a polite HTTP GET request using Connection Pooling + 429 Backoff."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT)
            if response.status_code == 200:
                return response
            if response.status_code == 429:
                wait_sec = 5 * attempt
                print(f"  [RATE LIMIT 429] Waiting {wait_sec}s before retry ({attempt}/{MAX_RETRIES})...")
                time.sleep(wait_sec)
                continue
            print(f"  [WARN] HTTP {response.status_code} for {url}")
            return None
        except requests.RequestException as exc:
            if attempt < MAX_RETRIES:
                time.sleep(2)
                continue
            print(f"  [ERROR] Request failed for {url}: {exc}")
            return None
    return None


# ---------------------------------------------------------------------------
# Source 1: Himalayas Search API (Data/AI + Egypt & MENA Queries)
# ---------------------------------------------------------------------------
def extract_himalayas(queries: list[str], pages_per_query: int = 20) -> list[dict]:
    """Fetch targeted Data, AI, and Egypt/MENA roles from Himalayas search API."""
    print(f"\n[1/6] Extracting from Himalayas API ({len(queries)} queries x up to {pages_per_query} pages)...")
    records: list[dict] = []
    base_url = "https://himalayas.app/jobs/api/search"

    for q_idx, query in enumerate(queries, start=1):
        query_count = 0
        # Use fewer pages for region-specific queries that naturally have ~30-60 results
        max_p = 4 if query in {"egypt", "cairo", "dubai", "saudi", "mena"} else pages_per_query

        for page in range(1, max_p + 1):
            resp = safe_get(base_url, params={"q": query, "page": page})
            if not resp:
                break

            try:
                payload = resp.json()
            except ValueError:
                break

            jobs = payload.get("jobs", [])
            if not jobs:
                break

            for job in jobs:
                locations = job.get("locationRestrictions") or []
                location_str = ", ".join(locations) if locations else "Worldwide / Remote"

                seniority_list = job.get("seniority") or []
                seniority_str = ", ".join(seniority_list) if seniority_list else None

                records.append(
                    {
                        "source": "Himalayas",
                        "market_segment": "Egypt/MENA" if query in {"egypt", "cairo", "dubai", "saudi", "mena"} else "Global",
                        "source_job_id": job.get("guid") or job.get("applicationLink"),
                        "search_query": query,
                        "title": job.get("title"),
                        "company": job.get("companyName"),
                        "location": location_str,
                        "is_remote": True,
                        "work_mode_raw": "Remote",
                        "employment_type": job.get("employmentType"),
                        "seniority_raw": seniority_str,
                        "salary_min": job.get("minSalary"),
                        "salary_max": job.get("maxSalary"),
                        "salary_currency": job.get("currency"),
                        "tags_raw": job.get("categories") or [],
                        "posted_at_raw": job.get("pubDate"),
                        "job_url": job.get("applicationLink") or job.get("guid"),
                        "description_html": job.get("description") or job.get("excerpt") or "",
                    }
                )
                query_count += 1

            time.sleep(RATE_LIMIT_SECONDS)

        print(f"  ({q_idx}/{len(queries)}) Query '{query}': collected {query_count} postings (Running total: {len(records):,})")

    print(f"  [OK] Himalayas total raw records: {len(records):,}")
    return records


# ---------------------------------------------------------------------------
# Source 2: Arbeitnow API (Remote + On-site Mix!)
# ---------------------------------------------------------------------------
def extract_arbeitnow(max_pages: int = 25) -> list[dict]:
    """Fetch Remote and On-site tech/business jobs from Arbeitnow public API."""
    print(f"\n[2/6] Extracting from Arbeitnow API (up to {max_pages} pages — Remote & On-site)...")
    records: list[dict] = []
    base_url = "https://www.arbeitnow.com/api/job-board-api"

    for page in range(1, max_pages + 1):
        resp = safe_get(base_url, params={"page": page})
        if not resp:
            break

        try:
            payload = resp.json()
        except ValueError:
            break

        jobs = payload.get("data", [])
        if not jobs:
            break

        for job in jobs:
            is_remote = bool(job.get("remote"))
            job_types = job.get("job_types") or []

            records.append(
                {
                    "source": "Arbeitnow",
                    "market_segment": "Europe/Global",
                    "source_job_id": job.get("slug"),
                    "search_query": "general_board",
                    "title": job.get("title"),
                    "company": job.get("company_name"),
                    "location": job.get("location"),
                    "is_remote": is_remote,
                    "work_mode_raw": "Remote" if is_remote else "On-site",
                    "employment_type": ", ".join(job_types) if job_types else None,
                    "seniority_raw": None,
                    "salary_min": None,
                    "salary_max": None,
                    "salary_currency": None,
                    "tags_raw": job.get("tags") or [],
                    "posted_at_raw": job.get("created_at"),
                    "job_url": job.get("url"),
                    "description_html": job.get("description") or "",
                }
            )

        if page % 5 == 0 or page == 1:
            print(f"  -> Reached page {page}/{max_pages}: running Arbeitnow total = {len(records):,}")

        if not payload.get("links", {}).get("next"):
            break
        time.sleep(RATE_LIMIT_SECONDS)

    print(f"  [OK] Arbeitnow total raw records: {len(records):,}")
    return records


# ---------------------------------------------------------------------------
# Source 3: RemoteOK API (JSON — Tech Tags + USD Salaries)
# ---------------------------------------------------------------------------
def extract_remoteok() -> list[dict]:
    """Fetch live remote tech jobs from RemoteOK public JSON API."""
    print("\n[3/6] Extracting from RemoteOK API (JSON)...")
    records: list[dict] = []
    resp = safe_get("https://remoteok.com/api")
    if not resp:
        return records

    try:
        payload = resp.json()
    except ValueError:
        return records

    for job in payload[1:]:
        if not isinstance(job, dict) or not job.get("position"):
            continue

        s_min = job.get("salary_min") or None
        s_max = job.get("salary_max") or None

        records.append(
            {
                "source": "RemoteOK",
                "market_segment": "Global",
                "source_job_id": str(job.get("id") or job.get("slug")),
                "search_query": "remoteok_feed",
                "title": job.get("position"),
                "company": job.get("company"),
                "location": job.get("location") or "Worldwide / Remote",
                "is_remote": True,
                "work_mode_raw": "Remote",
                "employment_type": "Full Time",
                "seniority_raw": None,
                "salary_min": s_min if s_min and s_min > 0 else None,
                "salary_max": s_max if s_max and s_max > 0 else None,
                "salary_currency": "USD" if (s_min or s_max) else None,
                "tags_raw": job.get("tags") or [],
                "posted_at_raw": job.get("date") or job.get("epoch"),
                "job_url": job.get("url") or job.get("apply_url"),
                "description_html": job.get("description") or "",
            }
        )

    print(f"  [OK] RemoteOK total raw records: {len(records):,}")
    time.sleep(RATE_LIMIT_SECONDS)
    return records


# ---------------------------------------------------------------------------
# Source 4: Jobicy API (JSON — Remote Jobs by Tech/Data Industries)
# ---------------------------------------------------------------------------
def extract_jobicy() -> list[dict]:
    """Fetch remote tech & data jobs from Jobicy v2 public API."""
    print("\n[4/6] Extracting from Jobicy API (JSON)...")
    records: list[dict] = []
    base_url = "https://jobicy.com/api/v2/remote-jobs"

    for industry in ["data-science", "dev", "business", "engineering", "supporting"]:
        resp = safe_get(base_url, params={"count": 50, "industry": industry})
        if not resp:
            continue

        try:
            payload = resp.json()
        except ValueError:
            continue

        jobs = payload.get("jobs", [])
        for job in jobs:
            j_types = job.get("jobType") or []
            j_ind = job.get("jobIndustry") or []

            records.append(
                {
                    "source": "Jobicy",
                    "market_segment": "Global",
                    "source_job_id": str(job.get("id") or job.get("jobSlug")),
                    "search_query": industry,
                    "title": job.get("jobTitle"),
                    "company": job.get("companyName"),
                    "location": job.get("jobGeo") or "Worldwide / Remote",
                    "is_remote": True,
                    "work_mode_raw": "Remote",
                    "employment_type": ", ".join(j_types) if isinstance(j_types, list) else str(j_types),
                    "seniority_raw": job.get("jobLevel"),
                    "salary_min": job.get("annualSalaryMin") or job.get("salaryMin"),
                    "salary_max": job.get("annualSalaryMax") or job.get("salaryMax"),
                    "salary_currency": job.get("salaryCurrency"),
                    "tags_raw": j_ind if isinstance(j_ind, list) else [str(j_ind)],
                    "posted_at_raw": job.get("pubDate"),
                    "job_url": job.get("url"),
                    "description_html": job.get("jobDescription") or job.get("jobExcerpt") or "",
                }
            )

        print(f"  -> Industry '{industry}': collected {len(jobs)} postings")
        time.sleep(RATE_LIMIT_SECONDS)

    print(f"  [OK] Jobicy total raw records: {len(records):,}")
    return records


# ---------------------------------------------------------------------------
# Source 5: WeWorkRemotely RSS Feed (BeautifulSoup XML/HTML Scraping!)
# ---------------------------------------------------------------------------
def extract_weworkremotely() -> list[dict]:
    """Scrape job listings from WeWorkRemotely XML/HTML RSS feed using BeautifulSoup."""
    print("\n[5/6] Scraping WeWorkRemotely Feed (BeautifulSoup XML/HTML)...")
    records: list[dict] = []
    resp = safe_get("https://weworkremotely.com/remote-jobs.rss")
    if not resp:
        return records

    soup = BeautifulSoup(resp.text, "html.parser")
    items = soup.find_all("item")

    for item in items:
        raw_title = item.find("title").get_text(strip=True) if item.find("title") else ""
        if ":" in raw_title:
            company_part, title_part = raw_title.split(":", 1)
            company = company_part.strip()
            title = title_part.strip()
        else:
            company = "Unknown"
            title = raw_title

        region = item.find("region").get_text(strip=True) if item.find("region") else "Worldwide / Remote"
        country = item.find("country").get_text(strip=True) if item.find("country") else ""
        location = f"{region} ({country})" if country and country != region else region

        job_type = item.find("type").get_text(strip=True) if item.find("type") else "Full-Time"
        category = item.find("category").get_text(strip=True) if item.find("category") else ""
        skills_text = item.find("skills").get_text(strip=True) if item.find("skills") else ""
        tags = [t.strip() for t in skills_text.split(",") if t.strip()]
        if category:
            tags.append(category)

        pub_date = item.find("pubdate").get_text(strip=True) if item.find("pubdate") else None
        guid = item.find("guid").get_text(strip=True) if item.find("guid") else None
        desc = item.find("description").get_text() if item.find("description") else ""

        records.append(
            {
                "source": "WeWorkRemotely",
                "market_segment": "Global",
                "source_job_id": guid or raw_title,
                "search_query": "wwr_rss",
                "title": title,
                "company": company,
                "location": location,
                "is_remote": True,
                "work_mode_raw": "Remote",
                "employment_type": job_type,
                "seniority_raw": None,
                "salary_min": None,
                "salary_max": None,
                "salary_currency": None,
                "tags_raw": tags,
                "posted_at_raw": pub_date,
                "job_url": guid,
                "description_html": desc,
            }
        )

    print(f"  [OK] WeWorkRemotely total raw records: {len(records):,}")
    return records


# ---------------------------------------------------------------------------
# Source 6: Direct Egypt & MENA Tech Company ATS APIs!
# (Workable, Ashby, Greenhouse, SmartRecruiters — Official Public Careers APIs)
# ---------------------------------------------------------------------------
def extract_egypt_mena_ats() -> list[dict]:
    """Extract live jobs directly from Egypt & MENA tech companies' official ATS APIs."""
    print("\n[6/6] Extracting from Direct Egypt & MENA Tech Company ATS APIs...")
    records: list[dict] = []

    # 6A. Workable Official Public Careers API (Robusta, Integrant, Foodics, Salla)
    workable_boards = [
        ("robusta", "Robusta Studio"),
        ("integrant", "Integrant"),
        ("foodics", "Foodics"),
        ("salla", "Salla"),
    ]
    for slug, company_name in workable_boards:
        resp = safe_get(f"https://apply.workable.com/api/v1/widget/accounts/{slug}", params={"details": "true"})
        if not resp:
            continue
        jobs = resp.json().get("jobs", [])
        for job in jobs:
            city = job.get("city") or ""
            country = job.get("country") or ""
            loc = ", ".join(p for p in [city, country] if p) or "Egypt / MENA"
            is_remote = bool(job.get("telecommuting"))
            tags = [t for t in [job.get("department"), job.get("function"), job.get("industry")] if t]

            records.append(
                {
                    "source": "Direct_ATS_Workable",
                    "market_segment": "Egypt/MENA",
                    "source_job_id": f"workable_{slug}_{job.get('shortcode')}",
                    "search_query": f"ats_{slug}",
                    "title": job.get("title"),
                    "company": company_name,
                    "location": loc,
                    "is_remote": is_remote,
                    "work_mode_raw": "Remote" if is_remote else "On-site",
                    "employment_type": job.get("employment_type") or "Full-time",
                    "seniority_raw": job.get("experience"),
                    "salary_min": None,
                    "salary_max": None,
                    "salary_currency": None,
                    "tags_raw": tags,
                    "posted_at_raw": job.get("published_on") or job.get("created_at"),
                    "job_url": job.get("url") or job.get("application_url"),
                    "description_html": job.get("description") or "",
                }
            )
        print(f"  -> [Workable] {company_name}: collected {len(jobs)} postings")
        time.sleep(RATE_LIMIT_SECONDS)

    # 6B. Ashby Official Public Careers API (Thndr — Egypt!)
    for slug, company_name in [("thndr", "Thndr")]:
        resp = safe_get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}")
        if not resp:
            continue
        jobs = resp.json().get("jobs", [])
        for job in jobs:
            workplace = job.get("workplaceType") or ("Remote" if job.get("isRemote") else "On-site")
            tags = [t for t in [job.get("department"), job.get("team")] if t]
            records.append(
                {
                    "source": "Direct_ATS_Ashby",
                    "market_segment": "Egypt/MENA",
                    "source_job_id": f"ashby_{slug}_{job.get('id')}",
                    "search_query": f"ats_{slug}",
                    "title": job.get("title"),
                    "company": company_name,
                    "location": job.get("location") or "Cairo, Egypt",
                    "is_remote": bool(job.get("isRemote")),
                    "work_mode_raw": workplace,
                    "employment_type": job.get("employmentType"),
                    "seniority_raw": None,
                    "salary_min": None,
                    "salary_max": None,
                    "salary_currency": None,
                    "tags_raw": tags,
                    "posted_at_raw": job.get("publishedAt"),
                    "job_url": job.get("jobUrl") or job.get("applyUrl"),
                    "description_html": job.get("descriptionHtml") or job.get("descriptionPlain") or "",
                }
            )
        print(f"  -> [Ashby] {company_name}: collected {len(jobs)} postings")
        time.sleep(RATE_LIMIT_SECONDS)

    # 6C. Greenhouse Official Public Careers API (Careem, Tamara)
    for slug, company_name in [("careem", "Careem"), ("tamara", "Tamara")]:
        resp = safe_get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs", params={"content": "true"})
        if not resp:
            continue
        jobs = resp.json().get("jobs", [])
        for job in jobs:
            loc_obj = job.get("location") or {}
            loc_name = loc_obj.get("name") if isinstance(loc_obj, dict) else str(loc_obj)
            depts = [d.get("name") for d in (job.get("departments") or []) if d.get("name")]
            is_remote = "remote" in (loc_name or "").lower()
            raw_content = html.unescape(job.get("content") or "")

            records.append(
                {
                    "source": "Direct_ATS_Greenhouse",
                    "market_segment": "Egypt/MENA",
                    "source_job_id": f"gh_{slug}_{job.get('id')}",
                    "search_query": f"ats_{slug}",
                    "title": job.get("title"),
                    "company": company_name,
                    "location": loc_name or "MENA",
                    "is_remote": is_remote,
                    "work_mode_raw": "Remote" if is_remote else "On-site",
                    "employment_type": "Full-time",
                    "seniority_raw": None,
                    "salary_min": None,
                    "salary_max": None,
                    "salary_currency": None,
                    "tags_raw": depts,
                    "posted_at_raw": job.get("updated_at") or job.get("first_published"),
                    "job_url": job.get("absolute_url"),
                    "description_html": raw_content,
                }
            )
        print(f"  -> [Greenhouse] {company_name}: collected {len(jobs)} postings")
        time.sleep(RATE_LIMIT_SECONDS)

    # 6D. SmartRecruiters Official Public API (DeliveryHero / Talabat — Egypt & Dubai!)
    for region_q in ["Egypt", "Dubai", "Saudi"]:
        resp = safe_get(
            "https://api.smartrecruiters.com/v1/companies/DeliveryHero/postings",
            params={"limit": 100, "q": region_q},
        )
        if not resp:
            continue
        jobs = resp.json().get("content", [])
        for job in jobs:
            loc_obj = job.get("location") or {}
            full_loc = loc_obj.get("fullLocation") or loc_obj.get("city") or region_q
            if loc_obj.get("hybrid"):
                work_mode = "Hybrid"
            elif loc_obj.get("remote"):
                work_mode = "Remote"
            else:
                work_mode = "On-site"

            exp_obj = job.get("experienceLevel") or {}
            dept_obj = job.get("department") or {}
            func_obj = job.get("function") or {}
            emp_obj = job.get("typeOfEmployment") or {}
            tags = [t for t in [dept_obj.get("label"), func_obj.get("label")] if t]

            records.append(
                {
                    "source": "Direct_ATS_SmartRecruiters",
                    "market_segment": "Egypt/MENA",
                    "source_job_id": f"sr_dh_{job.get('id')}",
                    "search_query": f"talabat_{region_q.lower()}",
                    "title": job.get("name"),
                    "company": "Delivery Hero / Talabat",
                    "location": full_loc,
                    "is_remote": bool(loc_obj.get("remote")),
                    "work_mode_raw": work_mode,
                    "employment_type": emp_obj.get("label"),
                    "seniority_raw": exp_obj.get("label"),
                    "salary_min": None,
                    "salary_max": None,
                    "salary_currency": None,
                    "tags_raw": tags,
                    "posted_at_raw": job.get("releasedDate"),
                    "job_url": f"https://jobs.smartrecruiters.com/DeliveryHero/{job.get('id')}",
                    "description_html": "",
                }
            )
        print(f"  -> [SmartRecruiters] DeliveryHero/Talabat ({region_q}): collected {len(jobs)} postings")
        time.sleep(RATE_LIMIT_SECONDS)

    print(f"  [OK] Egypt & MENA Direct ATS total raw records: {len(records):,}")
    return records


# ---------------------------------------------------------------------------
# Main Pipeline Runner
# ---------------------------------------------------------------------------
def main() -> None:
    started_at = datetime.now(timezone.utc)
    print("=" * 72)
    print("  STAGE 1: GLOBAL + EGYPT/MENA MULTI-SOURCE JOB EXTRACTION PIPELINE")
    print("=" * 72)

    himalayas_queries = [
        # Targeted Data & AI roles
        "data analyst",
        "data scientist",
        "data engineer",
        "business intelligence",
        "machine learning",
        "analytics engineer",
        "ai engineer",
        "sql",
        "python",
        "power bi",
        # Egypt & MENA targeted queries
        "egypt",
        "cairo",
        "dubai",
        "saudi",
        "mena",
    ]

    all_records: list[dict] = []
    all_records.extend(extract_himalayas(queries=himalayas_queries, pages_per_query=20))
    all_records.extend(extract_arbeitnow(max_pages=25))
    all_records.extend(extract_remoteok())
    all_records.extend(extract_jobicy())
    all_records.extend(extract_weworkremotely())
    all_records.extend(extract_egypt_mena_ats())

    # Stamp extraction metadata on every record
    extracted_iso = started_at.isoformat()
    for rec in all_records:
        rec["extracted_at"] = extracted_iso

    # Save immutable dated snapshot + latest pointer
    date_tag = started_at.strftime("%Y%m%d")
    dated_path = RAW_DIR / f"raw_jobs_{date_tag}.json"
    latest_path = RAW_DIR / "raw_jobs_latest.json"

    for path in (dated_path, latest_path):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(all_records, f, ensure_ascii=False, indent=2)

    elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
    print("\n" + "=" * 72)
    print(f"  EXTRACTION COMPLETE in {elapsed:.1f}s")
    print(f"  Total raw postings collected: {len(all_records):,}")
    print(f"  Saved to: {dated_path}")
    print(f"  Also updated: {latest_path}")
    print("=" * 72)


if __name__ == "__main__":
    main()
