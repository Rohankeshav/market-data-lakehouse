from pathlib import Path

DAG = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "mdlake_batch.py"


def test_batch_dag_retries_and_runs_steps_in_order():
    source = DAG.read_text()
    assert 'dag_id="mdlake_batch"' in source
    assert '"retries": 2' in source
    assert "bronze >> silver >> gold >> quality" in source
    assert "mdlake.bronze" in source
    assert "mdlake.quality" in source
