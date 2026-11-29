from unittest.mock import Mock

import pytest

from lakebench.benchmarks.base import BaseBenchmark
from lakebench.engines.base import BaseEngine
from lakebench.engines.databricks_sql_warehouse import DatabricksSQLWarehouse


def test_delta_result_scale_round_trip(tmp_path):
    delta = pytest.importorskip("deltalake")
    engine = BaseEngine.__new__(BaseEngine)
    engine.storage_options = {}
    uri = str(tmp_path / "results")
    for n, value in enumerate([1, 0.1, 0.25, None]):
        engine._append_results_to_delta(uri, [{"iteration": n, "scale_factor": value}], BaseBenchmark.RESULT_SCHEMA)
    stored = delta.DeltaTable(uri).to_pyarrow_table(columns=["iteration", "scale_factor"]).sort_by("iteration")
    assert str(stored.schema.field("scale_factor").type) == "double"
    assert stored.column("scale_factor").to_pylist() == [1.0, 0.1, 0.25, None]


def test_delta_legacy_scale_refuses_all_appends(tmp_path):
    delta = pytest.importorskip("deltalake")
    import pyarrow as pa

    engine = BaseEngine.__new__(BaseEngine)
    engine.storage_options = {}
    uri = str(tmp_path / "legacy")
    delta.write_deltalake(uri, pa.table({"scale_factor": pa.array([1], type=pa.int32())}))
    for scale in (0.1, 1):
        with pytest.raises(ValueError, match="scale_factor must be DOUBLE"):
            engine._append_results_to_delta(uri, [{"scale_factor": scale}], BaseBenchmark.RESULT_SCHEMA)
    stored = delta.DeltaTable(uri)
    assert stored.version() == 0
    assert stored.to_pyarrow_table().to_pylist() == [{"scale_factor": 1}]


@pytest.mark.parametrize("stored_type", ["int", "double"])
def test_databricks_result_scale_checks_destination_before_insert(stored_type):
    warehouse = DatabricksSQLWarehouse.__new__(DatabricksSQLWarehouse)
    warehouse.execute_sql_statement = Mock()
    warehouse.execute_sql_query = Mock(return_value={"col_name": ["scale_factor"], "data_type": [stored_type]})
    uri = "s3://bucket/results"
    rows = [
        {"scale_factor": 1, "iteration": 0},
        {"iteration": 1, "scale_factor": 0.1},
        {"iteration": 2, "scale_factor": 0.25},
    ]
    if stored_type == "int":
        with pytest.raises(ValueError, match="scale_factor must be DOUBLE"):
            warehouse._append_results_to_delta(uri, rows, BaseBenchmark.RESULT_SCHEMA)
    else:
        warehouse._append_results_to_delta(uri, rows, BaseBenchmark.RESULT_SCHEMA)
    warehouse.execute_sql_query.assert_called_once_with(f"DESCRIBE TABLE delta.`{uri}`", return_data=True)
    statements = [call.args[0] for call in warehouse.execute_sql_statement.call_args_list]
    assert "scale_factor DOUBLE" in statements[0]
    assert statements[1:] == (
        [f"INSERT INTO delta.`{uri}` (scale_factor, iteration) VALUES (1, 0), (0.1, 1), (0.25, 2)"]
        if stored_type == "double"
        else []
    )
