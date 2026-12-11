
import argparse
import hashlib
import html
import json
import os
import re
import sys

from datetime import datetime, timezone
from typing import Optional

import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from sqlalchemy import (
    create_engine,
    String,
    Text,
    DateTime,
    ForeignKey,
    Integer,
    JSON,
    UniqueConstraint,
    select,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg://lmi:change-me@localhost:5432/labor_market",
)

GREENHOUSE_API = "https://boards-api.greenhouse.io/v1/boards"


# ---------------------------------------------------------
# Database models
# ---------------------------------------------------------

class Base(DeclarativeBase):
    pass


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[int] = mapped_column(primary_key=True)

    source: Mapped[str] = mapped_column(
        String(50), default="greenhouse"
    )
    board_token: Mapped[str] = mapped_column(String(255))
    external_id: Mapped[str] = mapped_column(String(100))

    company_name: Mapped[Optional[str]] = mapped_column(
        String(255), nullable=True
    )
    title: Mapped[str] = mapped_column(String(500))
    location: Mapped[Optional[str]] = mapped_column(
        String(500), nullable=True
    )

    job_url: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True
    )

    published_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    source_updated_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    description_html: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True
    )
    description_text: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True
    )

    content_hash: Mapped[Optional[str]] = mapped_column(
        String(64), nullable=True
    )

    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True)
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True)
    )

    __table_args__ = (
        UniqueConstraint(
            "source",
            "board_token",
            "external_id",
            name="uq_job_source_external_id",
        ),
    )


class JobSnapshot(Base):
    __tablename__ = "job_snapshots"

    id: Mapped[int] = mapped_column(primary_key=True)

    job_id: Mapped[int] = mapped_column(
        ForeignKey("jobs.id"), index=True
    )

    content_hash: Mapped[str] = mapped_column(String(64))
    description_html: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True
    )
    description_text: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True
    )

    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True)
    )

    __table_args__ = (
        UniqueConstraint(
            "job_id",
            "content_hash",
            name="uq_snapshot_job_content",
        ),
    )


class SearchRun(Base):
    __tablename__ = "search_runs"

    id: Mapped[int] = mapped_column(primary_key=True)

    search_terms: Mapped[list] = mapped_column(JSON)
    board_tokens: Mapped[list] = mapped_column(JSON)

    jobs_examined: Mapped[int] = mapped_column(
        Integer, default=0
    )
    matches_found: Mapped[int] = mapped_column(
        Integer, default=0
    )

    errors: Mapped[list] = mapped_column(JSON, default=list)

    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True)
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class SearchMatch(Base):
    __tablename__ = "search_matches"

    id: Mapped[int] = mapped_column(primary_key=True)

    search_run_id: Mapped[int] = mapped_column(
        ForeignKey("search_runs.id"), index=True
    )
    job_id: Mapped[int] = mapped_column(
        ForeignKey("jobs.id"), index=True
    )
    matched_term: Mapped[str] = mapped_column(String(255))

    __table_args__ = (
        UniqueConstraint(
            "search_run_id",
            "job_id",
            "matched_term",
            name="uq_search_match",
        ),
    )


# ---------------------------------------------------------
# Database initialization
# ---------------------------------------------------------

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)

SessionLocal = sessionmaker(
    bind=engine,
    expire_on_commit=False,
)


def initialize_database():
    Base.metadata.create_all(engine)
    print("Database tables ready.")


# ---------------------------------------------------------
# HTTP client
# ---------------------------------------------------------

def create_http_session():

    session = requests.Session()

    retries = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )

    adapter = HTTPAdapter(max_retries=retries)

    session.mount("https://", adapter)

    session.headers.update({
        "User-Agent": "LaborMarketIntelligence/0.1"
    })

    return session


http = create_http_session()


# ---------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------

def parse_datetime(value):

    if not value:
        return None

    try:
        return datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except (ValueError, AttributeError):
        return None


def clean_html(raw_html):

    if not raw_html:
        return ""

    # Greenhouse descriptions may be HTML-entity encoded.
    # Decode repeatedly, but don't loop indefinitely.
    decoded = raw_html

    for _ in range(3):
        updated = html.unescape(decoded)

        if updated == decoded:
            break

        decoded = updated

    soup = BeautifulSoup(decoded, "html.parser")

    # Remove non-content elements.
    for element in soup(["script", "style", "noscript"]):
        element.decompose()

    return soup.get_text(separator=" ", strip=True)


def make_content_hash(description):

    normalized = re.sub(r"\s+", " ", description or "").strip()

    return hashlib.sha256(
        normalized.encode("utf-8")
    ).hexdigest()


def normalize_term(term):

    return re.sub(
        r"\s+", " ", term.casefold()
    ).strip()


# ---------------------------------------------------------
# Greenhouse API
# ---------------------------------------------------------

def get_board_info(board_token):

    url = f"{GREENHOUSE_API}/{board_token}"

    response = http.get(url, timeout=30)
    response.raise_for_status()

    return response.json()


def fetch_board_jobs(board_token):

    url = f"{GREENHOUSE_API}/{board_token}/jobs"

    response = http.get(
        url,
        params={"content": "true"},
        timeout=60,
    )

    response.raise_for_status()

    data = response.json()

    return data.get("jobs", [])


# ---------------------------------------------------------
# Search matching
# ---------------------------------------------------------

def find_matching_terms(
    job,
    search_terms,
    search_description=False,
):

    title = normalize_term(job.get("title", ""))

    description = ""

    if search_description:
        description = normalize_term(
            clean_html(job.get("content", ""))
        )

    matches = []

    for term in search_terms:

        normalized = normalize_term(term)

        if not normalized:
            continue

        if normalized in title:
            matches.append(term)

        elif search_description and normalized in description:
            matches.append(term)

    return list(dict.fromkeys(matches))


# ---------------------------------------------------------
# Persistence
# ---------------------------------------------------------

def save_job(
    db,
    board_token,
    company_name,
    raw_job,
):
    now = datetime.now(timezone.utc)

    external_id = str(raw_job["id"])

    title = raw_job.get("title") or "Untitled"

    location = (
        raw_job.get("location") or {}
    ).get("name")

    description_html = raw_job.get("content") or ""
    description_text = clean_html(description_html)

    content_hash = make_content_hash(description_text)

    job = db.scalar(
        select(Job).where(
            Job.source == "greenhouse",
            Job.external_id == external_id,
        )
    )

    if job is None:

        job = Job(
            source="greenhouse",
            board_token=board_token,
            external_id=external_id,
            first_seen_at=now,
            last_seen_at=now,
            title=title,
        )

        db.add(job)
        db.flush()

    previous_hash = job.content_hash

    job.board_token = board_token
    job.company_name = (
        raw_job.get("company_name") or company_name
    )
    job.title = title
    job.location = location
    job.job_url = raw_job.get("absolute_url")

    # Do not mistake updated_at for the original publication date.
    job.published_at = parse_datetime(
        raw_job.get("first_published")
    )

    job.source_updated_at = parse_datetime(
        raw_job.get("updated_at")
    )

    job.description_html = description_html
    job.description_text = description_text
    job.content_hash = content_hash
    job.last_seen_at = now

    if previous_hash != content_hash:

        snapshot_exists = db.scalar(
            select(JobSnapshot.id).where(
                JobSnapshot.job_id == job.id,
                JobSnapshot.content_hash == content_hash,
            )
        )

        if snapshot_exists is None:

            snapshot = JobSnapshot(
                job_id=job.id,
                content_hash=content_hash,
                description_html=description_html,
                description_text=description_text,
                observed_at=now,
            )

            db.add(snapshot)

    db.flush()

    return job


def record_search_match(
    db,
    search_run_id,
    job_id,
    matched_term,
):

    existing = db.scalar(
        select(SearchMatch.id).where(
            SearchMatch.search_run_id == search_run_id,
            SearchMatch.job_id == job_id,
            SearchMatch.matched_term == matched_term,
        )
    )

    if existing is None:

        db.add(
            SearchMatch(
                search_run_id=search_run_id,
                job_id=job_id,
                matched_term=matched_term,
            )
        )


# ---------------------------------------------------------
# Collection orchestration
# ---------------------------------------------------------

def collect(
    board_tokens,
    search_terms,
    search_description=False,
):

    initialize_database()

    with SessionLocal() as db:

        run = SearchRun(
            search_terms=search_terms,
            board_tokens=board_tokens,
            started_at=datetime.now(timezone.utc),
            errors=[],
        )

        db.add(run)
        db.commit()
        db.refresh(run)

        for board_token in board_tokens:

            # Avoid accidental URL injection or malformed tokens.
            if not re.fullmatch(
                r"[A-Za-z0-9_-]+", board_token
            ):
                run.errors = run.errors + [{
                    "board": board_token,
                    "error": "Invalid board token",
                }]
                continue

            print(f"\nFetching board: {board_token}")

            try:

                board_info = get_board_info(board_token)

                company_name = (
                    board_info.get("name") or board_token
                )

                jobs = fetch_board_jobs(board_token)

                print(
                    f"  Company: {company_name}"
                )
                print(
                    f"  Retrieved: {len(jobs)} postings"
                )

                run.jobs_examined += len(jobs)

                for raw_job in jobs:

                    matches = find_matching_terms(
                        raw_job,
                        search_terms,
                        search_description,
                    )

                    if not matches:
                        continue

                    job = save_job(
                        db,
                        board_token,
                        company_name,
                        raw_job,
                    )

                    for term in matches:

                        record_search_match(
                            db,
                            run.id,
                            job.id,
                            term,
                        )

                    run.matches_found += 1

                    print(
                        f"  MATCH: {raw_job.get('title')} "
                        f"({', '.join(matches)})"
                    )

                db.commit()

            except requests.RequestException as exc:

                db.rollback()

                run.errors = run.errors + [{
                    "board": board_token,
                    "error": str(exc),
                }]

                print(
                    f"  ERROR fetching {board_token}: {exc}",
                    file=sys.stderr,
                )

            except Exception:

                db.rollback()
                raise

        run.completed_at = datetime.now(timezone.utc)

        db.commit()

        print("\n-----------------------------")
        print(f"Search run ID: {run.id}")
        print(f"Jobs examined: {run.jobs_examined}")
        print(f"Matches found: {run.matches_found}")
        print(f"Errors: {len(run.errors)}")
        print("-----------------------------")

        if run.errors:
            print(json.dumps(run.errors, indent=2))


# ---------------------------------------------------------
# Command-line interface
# ---------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Collect public Greenhouse job postings"
    )

    parser.add_argument(
        "--boards",
        nargs="+",
        required=True,
        help="Greenhouse board tokens",
    )

    parser.add_argument(
        "--terms",
        nargs="+",
        required=True,
        help="Job title search terms",
    )

    parser.add_argument(
        "--search-description",
        action="store_true",
        help="Also match terms inside job descriptions",
    )

    args = parser.parse_args()

    collect(
        board_tokens=args.boards,
        search_terms=args.terms,
        search_description=args.search_description,
    )


if __name__ == "__main__":
    main()

