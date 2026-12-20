from gold_fixtures import DAY, put_day, rows_of

from transit.gold import publish
from transit.gold.common import GOLD
from transit.jobs import gold as job

_ORDER = ("stage_dims", "stage_fact", "gate", "publish_dims", "publish_fact")


def test_job_runs_a_step(spark, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("GTFS_BUCKET", "test-bucket")
    monkeypatch.setattr(job, "lakehouse_path", lambda *parts: str(tmp_path))
    monkeypatch.setattr(job, "get_spark", lambda app_name="transit": spark)
    # Retention has its own tests in test_gold_publish; here it only costs VACUUMs.
    monkeypatch.setattr(publish, "cleanup", lambda *args, **kwargs: [])
    monkeypatch.setattr(publish, "_vacuum_gold", lambda *args: None)
    put_day(spark, str(tmp_path))

    assert job.main(["--step", "stage_dims", "--feed-date", DAY.isoformat()]) == 0
    assert capsys.readouterr().out.startswith(f"gold stage_dims {DAY}: routes 1, stops 1")

    for step in _ORDER[1:]:
        assert job.main(["--step", step, "--feed-date", DAY.isoformat()]) == 0
        out = capsys.readouterr().out
        assert out.startswith(f"gold {step} {DAY}: "), out
        if step == "gate":
            assert "status passed" in out and "count_check " in out and "unmatched_share " in out
    assert out.startswith(f"gold publish_fact {DAY}: visits 1")

    (marker,) = rows_of(spark, str(tmp_path), GOLD, "gate_result", DAY)
    assert marker["status"] == "passed"
    assert len(rows_of(spark, str(tmp_path), GOLD, "fct_planned_stop_visit", DAY)) == 1
