"""A failed replacement run must not leave a stale successful acceptance gate."""
import json
from types import SimpleNamespace
import pytest
from ie212.silver import pipeline


def test_run_report_is_running_before_first_catalog_mutation(tmp_path, monkeypatch):
    report = tmp_path / "report.json"
    report.write_text('{"status":"passed","run_id":"old"}')
    observed = []

    class FakeSpark:
        version = "synthetic"
        sparkContext = SimpleNamespace(setLogLevel=lambda level: None)
        def sql(self, statement):
            observed.append(json.loads(report.read_text())["status"])
            raise RuntimeError("synthetic catalog failure")
        def stop(self):
            observed.append("stopped")

    monkeypatch.setattr(pipeline, "resolve_lakehouse_settings", lambda *a, **k: SimpleNamespace(catalog_name="ie212"))
    monkeypatch.setattr(pipeline, "build_spark_iceberg_conf", lambda *a, **k: {})
    monkeypatch.setattr(pipeline, "_create_default_spark_session", lambda conf: FakeSpark())
    with pytest.raises(RuntimeError, match="synthetic catalog failure"):
        pipeline.run_silver_metrics({}, tmp_path, tmp_path / "outputs", report, [])
    assert observed == ["running", "stopped"]
    assert json.loads(report.read_text())["status"] == "failed"


def test_silver_pipeline_unpersists_raw_before_writes_and_clears_catalog_cache(tmp_path, monkeypatch):
    bronze_node = tmp_path / "bronze" / "dataset=oss_node"
    bronze_node.mkdir(parents=True)
    report_path = tmp_path / "t10_report.json"
    events: list[str] = []
    written_rows: dict[str, int] = {}

    class FakeFrame:
        def __init__(self, label: str, rows: int = 2):
            self.label = label
            self._rows = rows

        def persist(self, _level):
            events.append(f"{self.label}.persist")
            return self

        def unpersist(self):
            events.append(f"{self.label}.unpersist")
            return self

        def count(self):
            events.append(f"{self.label}.count")
            return self._rows

        def filter(self, _expr):
            suffix = "quarantine" if len(events) % 2 == 1 else "canonical"
            return FakeFrame(f"{self.label}.{suffix}", rows=self._rows)

        def groupBy(self, *_cols):
            return SimpleNamespace(
                agg=lambda *_a: SimpleNamespace(collect=lambda: [])
            )

        def select(self, *_cols):
            return SimpleNamespace(
                distinct=lambda: SimpleNamespace(
                    collect=lambda: [
                        SimpleNamespace(
                            asDict=lambda: {"source_file": "Node_0.csv", "source_sha256": "abc"}
                        )
                    ]
                )
            )

        def writeTo(self, full_name: str):
            events.append(f"writeTo:{full_name}")
            rows = self._rows

            class _Writer:
                def using(self, _fmt):
                    return self

                def tableProperty(self, *_a):
                    return self

                def partitionedBy(self, *_a):
                    return self

                def createOrReplace(self):
                    written_rows[full_name] = rows
                    events.append(f"createOrReplace:{full_name}")

            return _Writer()

        @property
        def write(self):
            label = self.label

            class _ParquetWriter:
                def mode(self, _m):
                    return self

                def parquet(self, dest, compression="zstd"):
                    events.append(f"export_parquet:{label}:{compression}")

            return _ParquetWriter()

        def agg(self, *_exprs):
            return SimpleNamespace(
                first=lambda: SimpleNamespace(
                    asDict=lambda: {
                        "partial_windows": 0,
                        "incomplete_measurement_windows": 0,
                        "total_windows": self._rows,
                    }
                )
            )

    class FakeSpark:
        version = "4.1.4-fake"
        sparkContext = SimpleNamespace(setLogLevel=lambda _level: None)
        read = SimpleNamespace(parquet=lambda _p: FakeFrame("raw", rows=2))
        catalog = SimpleNamespace(clearCache=lambda: events.append("catalog.clearCache"))

        def sql(self, _stmt):
            events.append("sql")

        def table(self, full_name: str):
            return FakeFrame(f"readback:{full_name}", rows=written_rows.get(full_name, 2))

        def stop(self):
            events.append("spark.stop")

    class FakeCol:
        def __init__(self, expr: str):
            self.expr = expr

        def __eq__(self, other):  # type: ignore[override]
            return FakeCol(f"{self.expr}=={other!r}")

        def __ne__(self, other):  # type: ignore[override]
            return FakeCol(f"{self.expr}!={other!r}")

        def __invert__(self):
            return FakeCol(f"~{self.expr}")

        def cast(self, dtype: str):
            return FakeCol(f"cast({self.expr},{dtype})")

        def alias(self, name: str):
            return FakeCol(f"{self.expr} as {name}")

    fake_f = SimpleNamespace(
        col=lambda name: FakeCol(name),
        sum=lambda col: FakeCol(f"sum({col})"),
        count=lambda col: FakeCol(f"count({col})"),
        lit=lambda val: FakeCol(f"lit({val!r})"),
    )

    monkeypatch.setattr(pipeline, "F", fake_f)
    monkeypatch.setattr(
        pipeline,
        "resolve_lakehouse_settings",
        lambda *a, **k: SimpleNamespace(catalog_name="ie212"),
    )
    monkeypatch.setattr(pipeline, "build_spark_iceberg_conf", lambda *a, **k: {})
    monkeypatch.setattr(pipeline, "_create_default_spark_session", lambda _conf: FakeSpark())
    monkeypatch.setattr(
        pipeline,
        "normalize_metric_groups",
        lambda _raw, _ds: FakeFrame("grouped", rows=2),
    )
    monkeypatch.setattr(
        pipeline,
        "align_resource_minutes",
        lambda _canon, _ds: FakeFrame("minute", rows=1),
    )
    monkeypatch.setattr(
        pipeline,
        "summarize_outputs",
        lambda _raw, _canon, _quar: {
            "input_rows": 2,
            "canonical": {"groups": 2, "source_rows": 2},
            "quarantine": {"groups": 0, "source_rows": 0},
            "duplicate_observations_collapsed": 0,
            "row_accounting_passed": True,
        },
    )

    out = pipeline.run_silver_metrics(
        {},
        tmp_path / "bronze",
        tmp_path / "silver_out",
        report_path,
        ["oss_node"],
    )
    assert out["status"] == "passed"

    idx_grouped_count = events.index("grouped.count")
    idx_raw_unpersist = events.index("raw.unpersist")
    idx_first_write = next(i for i, e in enumerate(events) if e.startswith("writeTo:"))
    idx_minute_persist = events.index("minute.persist")
    idx_clear_cache = events.index("catalog.clearCache")
    idx_stop = events.index("spark.stop")

    assert idx_grouped_count < idx_raw_unpersist < idx_first_write
    assert idx_raw_unpersist < idx_minute_persist
    assert "minute.unpersist" in events
    assert "grouped.unpersist" in events
    assert idx_clear_cache < idx_stop
