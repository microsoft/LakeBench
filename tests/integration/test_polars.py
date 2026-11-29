"""
Integration tests: all benchmarks with the Polars engine.

Run with:
    uv sync --group dev --extra polars --extra tpcds_datagen --extra tpch_datagen
    uv run pytest tests/integration/test_tpc_polars.py -v -s
"""

import json
import os
from pathlib import Path

import pytest

from tests.integration.conftest import expected_workload, report_and_assert, run_benchmark

polars = pytest.importorskip("polars", reason="requires lakebench[polars] extra")
pytest.importorskip("deltalake", reason="requires lakebench[polars] extra")


def write_outcomes(benchmark, rows, exception):
    directory = os.environ.get("POLARS_OUTCOME_DIR")
    if not directory:
        return
    target = Path(directory)
    target.mkdir(parents=True, exist_ok=True)
    fields = ("phase", "sub_phase", "test_item", "iteration", "success", "error_message")
    outcome = {
        "benchmark": benchmark,
        "polars_version": polars.__version__,
        "run_exception": str(exception) if exception is not None else None,
        "results": [{key: row.get(key) for key in fields} for row in rows],
    }
    (target / f"{benchmark}.json").write_text(json.dumps(outcome, indent=2) + "\n")


def check_query_baseline(results, benchmark):
    baseline = json.loads(Path(__file__).with_name("polars_known_failures.json").read_text())
    known = set(baseline[benchmark])
    failures = {row["test_item"] for row in results if row["phase"] == "Query" and not row["success"]}
    regressions = sorted(failures - known)
    improvements = sorted(known - failures)
    assert not regressions and not improvements, (
        f"{benchmark} on Polars {polars.__version__}: regressions={regressions}, "
        f"newly passing={improvements}. Verify the outcomes before updating the baseline."
    )


def _engine(tmp_path, name):
    from lakebench.engines import Polars

    return Polars(schema_or_working_directory_uri=str(tmp_path / name))


@pytest.mark.integration
def test_tpch_polars(tpch_parquet_dir, tmp_path):
    from lakebench.benchmarks import TPCH

    results, exc = run_benchmark(_engine(tmp_path, "tpch"), TPCH, tpch_parquet_dir, "load_and_query", scale_factor=0.1)
    write_outcomes("TPC-H", results, exc)
    report_and_assert(
        results, "TPC-H", "Polars", exc, expected_results=expected_workload(TPCH, "load_and_query"), min_pass_rate=0.0
    )

    check_query_baseline(results, "TPC-H")


@pytest.mark.integration
def test_tpcds_polars(tpcds_parquet_dir, tmp_path):
    from lakebench.benchmarks import TPCDS

    results, exc = run_benchmark(
        _engine(tmp_path, "tpcds"), TPCDS, tpcds_parquet_dir, "load_and_query", scale_factor=0.1
    )
    write_outcomes("TPC-DS", results, exc)
    report_and_assert(
        results, "TPC-DS", "Polars", exc, expected_results=expected_workload(TPCDS, "load_and_query"), min_pass_rate=0.0
    )

    check_query_baseline(results, "TPC-DS")


@pytest.mark.integration
def test_clickbench_polars(clickbench_parquet_dir, tmp_path):
    from lakebench.benchmarks import ClickBench

    results, exc = run_benchmark(_engine(tmp_path, "clickbench"), ClickBench, clickbench_parquet_dir, "load_and_query")
    write_outcomes("ClickBench", results, exc)
    report_and_assert(
        results,
        "ClickBench",
        "Polars",
        exc,
        expected_results=expected_workload(ClickBench, "load_and_query"),
        min_pass_rate=0.0,
    )

    check_query_baseline(results, "ClickBench")


@pytest.mark.integration
def test_eltbench_polars(tpcds_parquet_dir, tmp_path):
    from lakebench.benchmarks import ELTBench

    results, exc = run_benchmark(_engine(tmp_path, "eltbench"), ELTBench, tpcds_parquet_dir, "light", scale_factor=0.1)
    write_outcomes("ELTBench", results, exc)
    report_and_assert(
        results, "ELTBench", "Polars", exc, expected_results=expected_workload(ELTBench, "light"), min_pass_rate=1.0
    )


@pytest.mark.parametrize("query,success,expected", [("q1", False, "regressions"), ("q29", True, "newly passing")])
def test_clickbench_baseline_detects_a_changed_query(query, success, expected):
    rows = [
        {"test_item": f"q{i}", "phase": "Query", "success": i not in (29, 36, 43)}
        for i in range(1, 44)
    ]
    check_query_baseline(rows, "ClickBench")
    next(row for row in rows if row["test_item"] == query)["success"] = success
    with pytest.raises(AssertionError, match=rf"{expected}=\['{query}'\]"):
        check_query_baseline(rows, "ClickBench")
