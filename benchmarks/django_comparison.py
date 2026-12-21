"""Django ORM against sqldataclass and the SQLAlchemy ORM: memory and time for 100k rows, 20 fields, PostgreSQL.

Run from the repository root; Django is not a project dependency::

    SQLDATACLASS_PG_URL=postgresql+psycopg://user@host:5432/dbname \
    uv run --with django python -m benchmarks.django_comparison

Every approach is measured with the helpers of ``benchmarks.readme_tables`` (tracemalloc retained and
peak, median time, peak RSS rise in a fresh subprocess). Django reads the same table as sqldataclass
(``bench_cmp_sdc``, unmanaged model). Every process configures Django and opens both connections
before measuring, so imports and connection state are the same for all approaches.
"""

from __future__ import annotations

import gc
import os
import platform
import subprocess
import sys
from urllib.parse import urlsplit

import django
import sqlalchemy
from django.conf import settings
from django.db import connection as django_connection
from django.db import models
from sqlalchemy import create_engine, text

from benchmarks.readme_tables import (
    BATCH_SIZE,
    ROW_COUNT,
    Approach,
    batched_approaches,
    loading_approaches,
    max_rss_bytes,
    median_milliseconds,
    seeded_postgres_engine,
    traced_bytes,
)

POSTGRES_URL = os.environ["SQLDATACLASS_PG_URL"]
URL_PARTS = urlsplit(POSTGRES_URL.replace("postgresql+psycopg", "postgresql"))
settings.configure(
    DEBUG=False,
    USE_TZ=True,
    INSTALLED_APPS=[],
    DATABASES={
        "default": {
            "ENGINE": "django.db.backends.postgresql",
            "NAME": URL_PARTS.path.lstrip("/"),
            "USER": URL_PARTS.username or "",
            "PASSWORD": URL_PARTS.password or "",
            "HOST": URL_PARTS.hostname or "",
            "PORT": str(URL_PARTS.port or ""),
        }
    },
)
django.setup()


class DjangoRow(models.Model):
    """The benchmark row as a Django model on the existing ``bench_cmp_sdc`` table."""

    id = models.IntegerField(primary_key=True)
    name = models.CharField(max_length=255)
    value = models.FloatField()
    category = models.CharField(max_length=255)
    f1 = models.FloatField()
    f2 = models.FloatField()
    f3 = models.FloatField()
    f4 = models.FloatField()
    f5 = models.FloatField()
    f6 = models.FloatField()
    f7 = models.FloatField()
    f8 = models.FloatField()
    f9 = models.FloatField()
    f10 = models.FloatField()
    f11 = models.FloatField()
    f12 = models.FloatField()
    f13 = models.FloatField()
    f14 = models.FloatField()
    f15 = models.FloatField()
    f16 = models.FloatField()

    class Meta:
        app_label = "bench"
        db_table = "bench_cmp_sdc"
        managed = False


def django_approaches() -> list[Approach]:
    """Django's ways to load the whole result: model instances, dicts, tuples, server-side cursor."""
    return [
        ("Django ORM `objects.all()`", lambda: list(DjangoRow.objects.all())),
        ("Django ORM `.values()` (dicts)", lambda: list(DjangoRow.objects.values())),
        ("Django ORM `.values_list()` (tuples)", lambda: list(DjangoRow.objects.values_list())),
        (
            f"Django ORM `.iterator(chunk_size={BATCH_SIZE:,})`",
            lambda: list(DjangoRow.objects.all().iterator(chunk_size=BATCH_SIZE)),
        ),
    ]


def all_approaches() -> list[Approach]:
    """The README's loading approaches, ``load_all(stream=True)``, then Django's."""
    engine = create_engine(POSTGRES_URL)
    streamed = [approach for approach in batched_approaches(engine) if "stream=True" in approach[0]]
    return loading_approaches(engine) + streamed + django_approaches()


def open_connections() -> None:
    """Open the SQLAlchemy and the Django connection with one small query each."""
    with create_engine(POSTGRES_URL).connect() as conn:
        conn.execute(text("SELECT * FROM bench_cmp_sdc LIMIT 1")).all()
    list(DjangoRow.objects.all()[:1])


def rss_child(approach_index: int) -> None:
    """Run one approach once and print the peak RSS before and after it."""
    open_connections()
    _, build = all_approaches()[approach_index]
    gc.collect()
    before = max_rss_bytes()
    result = build()
    after = max_rss_bytes()
    assert len(result) == ROW_COUNT
    print(before, after)


def rss_rise(approach_index: int) -> tuple[int, int]:
    """Peak RSS rise per row and peak RSS of a fresh process running one approach."""
    output = subprocess.run(
        [sys.executable, "-m", "benchmarks.django_comparison", "--rss-child", str(approach_index)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    before, after = (int(value) for value in output.split())
    return round((after - before) / ROW_COUNT), after


def main() -> None:
    """Print one table: tracemalloc retained and peak, whole-process peak and time per approach."""
    print(
        f"Python {platform.python_version()}, Django {django.__version__}, SQLAlchemy {sqlalchemy.__version__}, "
        f"{platform.machine()}, PostgreSQL {django_connection.cursor().connection.info.server_version}\n"
    )
    seeded_postgres_engine(POSTGRES_URL)
    open_connections()
    print("| Approach | Retained B/row | Peak B/row | Whole process B/row | Process peak | Time |")
    print("|---|---:|---:|---:|---:|---:|")
    for approach_index, (label, build) in enumerate(all_approaches()):
        retained, peak, length = traced_bytes(build)
        assert length == ROW_COUNT
        rss_per_row, process_peak = rss_rise(approach_index)
        print(
            f"| {label} | {round(retained / ROW_COUNT):,} | {round(peak / ROW_COUNT):,} | {rss_per_row:,} | "
            f"{process_peak / 1_000_000:,.0f} MB | {median_milliseconds(build):,.0f} ms |",
            flush=True,
        )


if __name__ == "__main__":
    if sys.argv[1:2] == ["--rss-child"]:
        rss_child(int(sys.argv[2]))
    else:
        main()
