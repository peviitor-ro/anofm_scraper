import random
import time
from concurrent.futures import ThreadPoolExecutor

import requests

from utils import GetCounty, get_token, main, remove_company, remove_diacritics

_counties = GetCounty()
BASE_URL = "https://jobs.workable.com"
START_URL = f"{BASE_URL}/api/v1/jobs?location=Romania"
REQUEST_DELAY_MIN = 1
REQUEST_DELAY_MAX = 2.5
MAX_FETCH_RETRIES = 3
REQUEST_TIMEOUT = (10, 60)
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json",
}


def fetch_page(session, page_url, page):
    for attempt in range(1, MAX_FETCH_RETRIES + 1):
        try:
            print(f"Fetching workable page {page} (attempt {attempt}/{MAX_FETCH_RETRIES}): {page_url}")
            response = session.get(page_url, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            return response
        except requests.exceptions.RequestException as error:
            if attempt == MAX_FETCH_RETRIES:
                print(f"Failed to fetch workable page {page}: {error}")
                return None
            delay = random.uniform(REQUEST_DELAY_MIN, REQUEST_DELAY_MAX) * attempt
            print(f"Request failed for workable page {page}: {error}. Retrying in {delay:.2f} second(s)...")
            time.sleep(delay)


def normalize_counties(city_name):
    county_values = _counties.get_county(city_name) or []
    if isinstance(county_values, list):
        return county_values
    return [county_values] if county_values else []


def parse_job(job):
    title = remove_diacritics(job.get("title") or "")
    if not title:
        return None

    company_data = job.get("company") or {}
    company = remove_diacritics(company_data.get("title") or "") or "Workable"
    logo = company_data.get("image")

    location = job.get("location") or {}
    city = location.get("city") or ""
    cities = [remove_diacritics(city)] if city else []
    counties = normalize_counties(city) if city else []

    remote = []
    workplace = (job.get("workplace") or "").lower()
    locations = job.get("locations") or []
    normalized_text = remove_diacritics(" ".join([title] + [str(item) for item in locations])).lower()
    if workplace == "remote" or "remote" in normalized_text or "telemunca" in normalized_text:
        remote = ["remote"]
        if not cities:
            cities = ["remote"]

    job_data = {
        "job_title": title,
        "job_link": job.get("url") or "",
        "country": "Romania",
        "city": cities,
        "county": counties,
        "company": company,
        "source": "WORKABLE",
        "remote": remote,
    }
    if job.get("created"):
        job_data["date"] = job.get("created")

    return company, logo, job_data


def scrape_jobs(start_url=START_URL):
    companies = {}
    seen_links = set()
    visited_urls = set()
    page_url = start_url
    page = 1
    session = requests.Session()
    session.headers.update(HEADERS)

    while page_url and page_url not in visited_urls:
        visited_urls.add(page_url)
        print(f"Scraping workable page {page}: {page_url}")

        response = fetch_page(session, page_url, page)
        if response is None:
            print(f"Stopping workable pagination after repeated fetch failures on page {page}.")
            break

        try:
            data = response.json()
        except ValueError:
            print(f"Invalid JSON on page {page}. Stopping.")
            break

        jobs = data.get("jobs") or []
        print(f"Found {len(jobs)} jobs on page {page}")

        if not jobs:
            print(f"No jobs found on page {page}. Stopping.")
            break

        page_jobs = 0
        for job in jobs:
            parsed = parse_job(job)
            if not parsed:
                continue
            company, logo, job_data = parsed
            if not job_data["job_link"] or job_data["job_link"] in seen_links:
                continue
            seen_links.add(job_data["job_link"])

            if company not in companies:
                companies[company] = {"name": company, "logo": logo, "jobs": []}
            if not companies[company].get("logo") and logo:
                companies[company]["logo"] = logo
            companies[company]["jobs"].append(job_data)
            page_jobs += 1

        print(f"Parsed {page_jobs} new jobs on page {page}")

        next_page_token = data.get("nextPageToken")
        if not next_page_token:
            break

        next_url = f"{BASE_URL}/api/v1/jobs?location=Romania&pageToken={next_page_token}"
        if next_url == page_url:
            break
        page_url = next_url
        page += 1

        delay = random.uniform(REQUEST_DELAY_MIN, REQUEST_DELAY_MAX)
        print(f"Sleeping {delay:.2f} second(s) before next workable page...")
        time.sleep(delay)

    return companies


TOKEN = get_token()
companies = scrape_jobs()


def start(jobs):
    if jobs.get("jobs"):
        main(jobs.get("jobs"), TOKEN)


total_jobs = sum(len(company["jobs"]) for company in companies.values())
print(f"Total workable jobs parsed: {total_jobs}")

for company_name, jobs in companies.items():
    if len(jobs.get("jobs", [])) > 1000:
        print(f"{company_name} has more than 1000 jobs. Removing existing company before publish...")
        remove_company(company_name, TOKEN)

MAX_WORKERS = 5
with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
    for company_id, jobs in companies.items():
        executor.submit(start, jobs)