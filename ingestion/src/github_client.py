import os
import time
from datetime import timedelta
from pathlib import Path

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from transformer import parse_time
from urllib3.util.retry import Retry

# Find the repository root directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load variables from the root .env file
load_dotenv(PROJECT_ROOT / ".env")


API_BASE_URL = "https://api.github.com"

OWNER = os.getenv("GITHUB_OWNER", "freeCodeCamp")
REPO = os.getenv("GITHUB_REPO", "freeCodeCamp")


# Retry temporary GitHub API failures.
retry_policy = Retry(
    total=3,
    backoff_factor=2,
    status_forcelist=[500, 502, 503, 504],
    allowed_methods={"GET"},
    respect_retry_after_header=True,
    raise_on_status=False,
)
SESSION = requests.Session()
SESSION.mount("https://api.github.com/", HTTPAdapter(max_retries=retry_policy))


def github_get(url, **kwargs):

    max_retries = 3

    for attempt in range(max_retries + 1):
        try:
            response = SESSION.get(url, **kwargs)

        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as error:
            if attempt == max_retries:
                raise

            wait_seconds = 5 * (2**attempt)

            print(
                f"Network error: {type(error).__name__}. "
                f"Retrying in {wait_seconds}s "
                f"({attempt + 1}/{max_retries})."
            )

            time.sleep(wait_seconds)
            continue

        if response.status_code not in (403, 429):
            return response

        remaining = response.headers.get("X-RateLimit-Remaining")

        reset = response.headers.get("X-RateLimit-Reset")

        retry_after = response.headers.get("Retry-After")

        error_message = response.text.lower()

        is_rate_limited = (
            response.status_code == 429
            or remaining == "0"
            or "rate limit" in error_message
        )

        if not is_rate_limited:
            return response

        if attempt == max_retries:
            return response

        # COMPUTE WAIT TIME: HONOR Retry-After FIRST
        if retry_after is not None:
            try:
                wait_seconds = max(1, float(retry_after))
            except ValueError:
                wait_seconds = 60 * (2**attempt)

        elif remaining == "0" and reset:
            wait_seconds = max(1, int(reset) - time.time() + 2)

        else:
            wait_seconds = 60 * (2**attempt)

        print(
            f"GitHub rate limit reached. "
            f"Waiting {wait_seconds:.0f}s "
            f"before retry {attempt + 1}/{max_retries}."
        )

        time.sleep(wait_seconds)

    return response


def get_headers():

    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not token:
        raise RuntimeError("GITHUB_TOKEN is missing. Check your .env file.")

    return {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2026-03-10",
        "User-Agent": "suivi-qualite-cicd",
    }


def get_rate_limit(response):

    return {
        "limit": response.headers.get("X-RateLimit-Limit"),
        "remaining": response.headers.get("X-RateLimit-Remaining"),
        "reset": response.headers.get("X-RateLimit-Reset"),
        "has_next": "next" in response.links,
    }


def list_workflow_runs(per_page=5, page=1, created=None):

    url = f"{API_BASE_URL}/repos/{OWNER}/{REPO}/actions/runs"

    params = {"per_page": per_page, "page": page}

    if created is not None:
        params["created"] = created

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def list_workflow_run_jobs(run_id, attempt_number, per_page=100, page=1):

    url = (
        f"{API_BASE_URL}/repos/{OWNER}/{REPO}/actions/"
        f"runs/{run_id}/attempts/{attempt_number}/jobs"
    )

    params = {"per_page": per_page, "page": page}

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def list_deployments(per_page=5, page=1):

    url = f"{API_BASE_URL}/repos/{OWNER}/{REPO}/deployments"

    params = {"per_page": per_page, "page": page}

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def list_deployment_statuses(deployment_id, per_page=10, page=1):

    url = f"{API_BASE_URL}/repos/{OWNER}/{REPO}/deployments/{deployment_id}/statuses"

    params = {"per_page": per_page, "page": page}

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def get_workflow_run_attempt(run_id, attempt_number):

    url = (
        f"{API_BASE_URL}/repos/{OWNER}/{REPO}/actions/"
        f"runs/{run_id}/attempts/{attempt_number}"
    )

    response = github_get(url, headers=get_headers(), timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def fetch_run_by_id(run_id):
    owner = OWNER
    repo = REPO

    url = f"https://api.github.com/repos/{owner}/{repo}/actions/runs/{run_id}"

    response = github_get(
        url,
        headers=get_headers(),
        timeout=30,
    )
    response.raise_for_status()

    run = response.json()

    if run["id"] != run_id:
        raise RuntimeError("Wrong GitHub run ID")

    return run


def collect_runs_between(start, end):
    """
    Discover runs by UTC creation date.
    Validate every day's pagination before continuing.
    """
    current_day = start.date()
    last_day = end.date()
    all_runs = {}

    while current_day <= last_day:
        day_text = current_day.isoformat()

        page = 1
        expected = None
        day_runs = {}

        while True:
            data, metadata = list_workflow_runs(
                per_page=100,
                page=page,
                created=f"{day_text}..{day_text}",
            )

            reported = data.get("total_count")

            if not isinstance(reported, int) or reported < 0:
                raise RuntimeError(f"{day_text}: invalid total_count")

            if reported >= 1000:
                raise RuntimeError(
                    f"{day_text}: split this day into smaller "
                    "time windows before continuing"
                )

            if expected is None:
                expected = reported
            elif reported != expected:
                raise RuntimeError(f"{day_text}: total_count changed during pagination")

            batch = data.get("workflow_runs")

            if not isinstance(batch, list):
                raise TypeError(f"{day_text}: invalid workflow_runs")

            for run in batch:
                created_at = parse_time(run["created_at"])

                if created_at.date() != current_day:
                    raise RuntimeError(
                        f"{day_text}: GitHub returned a run from another day"
                    )

                if run["id"] in day_runs:
                    raise RuntimeError(f"{day_text}: overlapping workflow pages")
                day_runs[run["id"]] = run

            if not metadata["has_next"]:
                break

            page += 1

            if page > 10:
                raise RuntimeError(f"{day_text}: unexpected pagination")

        if len(day_runs) != expected:
            raise RuntimeError(
                f"{day_text}: expected {expected}, received {len(day_runs)}"
            )

        print(
            f"{day_text}: {len(day_runs)} runs collected",
            flush=True,
        )

        for run in day_runs.values():
            created_at = parse_time(run["created_at"])

            if start <= created_at <= end:
                all_runs[run["id"]] = run

        current_day += timedelta(days=1)

    return list(all_runs.values())


MAX_PAGES = 100


def get_all_statuses(deployment_id):

    statuses = []
    page = 1

    while True:
        batch, metadata = list_deployment_statuses(
            deployment_id=deployment_id,
            per_page=100,
            page=page,
        )

        statuses.extend(batch)

        if not metadata["has_next"]:
            break

        page += 1

    return statuses


def discover_deployments(start, scan_start):
    """
    Scan deployment pages until records are older
    than the requested cutoff.

    Fail if the observed newest-first ordering changes.
    """
    discovered = {}
    seen_ids = set()
    previous_created = None

    for page in range(1, MAX_PAGES + 1):
        batch, metadata = list_deployments(
            per_page=100,
            page=page,
        )

        if not isinstance(batch, list):
            raise TypeError("Invalid GitHub deployments response")

        if not batch and metadata["has_next"]:
            raise RuntimeError("Empty page with additional pages reported")

        reached_cutoff = False

        for deployment in batch:
            deployment_id = deployment["id"]
            created_at = parse_time(deployment["created_at"])

            # Prevent unnoticed pagination overlap.
            if deployment_id in seen_ids:
                raise RuntimeError(f"Duplicate deployment ID: {deployment_id}")

            seen_ids.add(deployment_id)

            # We observed newest-first API ordering.
            # Abort rather than silently skip records
            # if the ordering is different.
            if previous_created is not None and created_at > previous_created:
                raise RuntimeError(
                    "Deployment ordering changed. Cannot safely stop at cutoff."
                )

            previous_created = created_at

            if created_at < start:
                reached_cutoff = True

            if start <= created_at <= scan_start:
                discovered[deployment_id] = deployment

        print(f"Page {page}: {len(batch)} deployments")

        if reached_cutoff or not metadata["has_next"]:
            return discovered

    raise RuntimeError(
        "Deployment page safety limit reached. Watermark was not advanced."
    )


def iter_jobs(run_id, attempt):
    page = 1
    while True:
        data, metadata = list_workflow_run_jobs(
            run_id, attempt, per_page=100, page=page
        )
        yield from data["jobs"]
        if not metadata["has_next"]:
            return
        page += 1
