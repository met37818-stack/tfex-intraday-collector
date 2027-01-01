"""Unit tests for zero-Turso-read options_snapshots archiving and fail-closed retention gate."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import options_archive as oa

BKK_TZ = timezone(timedelta(hours=7))


def _sample_rows() -> list[dict]:
    return [
        {
            "captured_at_bkk": "2026-11-01 10:00:00",
            "symbol": "S50Z26C1000",
            "series": "S50Z26",
            "strike": 1000.0,
            "option_type": "C",
            "bid": 12.0,
            "ask": 12.5,
            "bid_vol": 10,
            "ask_vol": 8,
            "last": 12.2,
            "volume": 50,
            "open_interest": 1200,
        },
        # Duplicate (symbol, captured_at_bkk) -> latest row wins on dedup
        {
            "captured_at_bkk": "2026-11-01 10:00:00",
            "symbol": "S50Z26C1000",
            "series": "S50Z26",
            "strike": 1000.0,
            "option_type": "C",
            "bid": 12.1,
            "ask": 12.6,
            "bid_vol": 12,
            "ask_vol": 9,
            "last": 12.4,
            "volume": 55,
            "open_interest": 1205,
        },
        {
            "captured_at_bkk": "2026-11-01 10:01:00",
            "symbol": "S50Z26P950",
            "series": "S50Z26",
            "strike": 950.0,
            "option_type": "P",
            "bid": 5.0,
            "ask": 5.5,
            "bid_vol": 20,
            "ask_vol": 15,
            "last": 5.2,
            "volume": 30,
            "open_interest": 900,
        },
    ]


def _fake_parquet_writer(rows: list[dict], out_path: Path, compression: str) -> str:
    payload = json.dumps({"compression": compression, "rows": rows}, separators=(",", ":")).encode("utf-8")
    out_path.write_bytes(b"PAR1" + payload + b"PAR1")
    return compression


def test_spool_and_dry_run_report_zero_turso_reads(tmp_path: Path):
    written = oa.spool_options_rows(_sample_rows(), spool_dir=tmp_path)
    assert written == 3

    report = oa.build_daily_archive(
        "2026-11-01",
        spool_dir=tmp_path,
        dry_run=True,
        now_bkk=datetime(2026, 11, 1, 17, 5, 0, tzinfo=BKK_TZ),
    )
    assert report["status"] == "dry_run"
    assert report["dry_run"] is True
    assert report["row_count"] == 2  # deduplicated
    assert report["estimated_size_bytes"] > 0
    assert report["turso_rows_read"] == 0
    assert report["verified"] is False
    assert not Path(report["planned_parquet_path"]).exists()
    assert not Path(report["planned_manifest_path"]).exists()


def test_build_manifest_checksum_and_verify_gate(tmp_path: Path):
    oa.spool_options_rows(_sample_rows(), spool_dir=tmp_path)
    built = oa.build_daily_archive(
        "2026-11-01",
        spool_dir=tmp_path,
        dry_run=False,
        now_bkk=datetime(2026, 11, 1, 17, 10, 0, tzinfo=BKK_TZ),
        parquet_writer=_fake_parquet_writer,
    )
    assert built["status"] == "built"
    assert built["row_count"] == 2
    assert built["turso_rows_read"] == 0
    assert built["verified"] is False
    m_path = Path(built["manifest_path"])
    p_path = Path(built["parquet_path"])
    manifest = json.loads(m_path.read_text(encoding="utf-8"))
    for key in ("trade_date", "row_count", "sha256", "schema_version", "created_at_bkk"):
        assert key in manifest
    assert manifest["sha256"] == oa.sha256_file(p_path)
    assert oa.is_date_verified_for_prune("2026-11-01", tmp_path) is False

    # Failed/mismatched upload must stay verified=False
    bad_manifest = oa.upload_and_verify_archive(
        p_path,
        m_path,
        uploader=lambda _p, _m, mf: {"file_id": "drv-1", "size": mf["size_bytes"], "sha256": "deadbeef"},
    )
    assert bad_manifest["verified"] is False
    assert oa.is_date_verified_for_prune("2026-11-01", tmp_path) is False

    # Matching remote file_id + size + sha256 flips verified=True
    good_manifest = oa.upload_and_verify_archive(
        p_path,
        m_path,
        uploader=lambda _p, _m, mf: {
            "file_id": "drv-123",
            "manifest_file_id": "drv-124",
            "size": mf["size_bytes"],
            "sha256": mf["sha256"],
        },
    )
    assert good_manifest["verified"] is True
    assert oa.is_date_verified_for_prune("2026-11-01", tmp_path) is True


def _import_collector_for_test():
    import sys
    import types

    if "collector" in sys.modules:
        return sys.modules["collector"], {}

    stubs: dict = {}
    if "pytz" not in sys.modules:
        try:
            import pytz  # noqa: F401
        except ImportError:
            fake_pytz = types.ModuleType("pytz")
            fake_pytz.timezone = lambda _name: BKK_TZ
            stubs["pytz"] = fake_pytz

    try:
        import tfex_common  # noqa: F401
    except ImportError:
        fc = types.ModuleType("tfex_common")
        fc_cal = types.ModuleType("tfex_common.calendar")
        fc_cal.SET_HOLIDAYS = set()
        fc_cal.is_business_day = lambda _d: True
        fc_cal.get_penultimate_business_day = lambda _y, _m: None
        fc_cal.get_contract_last_trading_day = lambda _s: None
        fc_tg = types.ModuleType("tfex_common.telegram")
        fc_tg.send_telegram_message = lambda *_a, **_kw: True
        fc_tg.escape_html = lambda s: s
        fc_turso = types.ModuleType("tfex_common.turso")
        fc_turso.normalize_pipeline_url = lambda u: u
        fc_turso.to_arg = lambda v: {"type": "text", "value": str(v)}
        fc_turso.execute_pipeline = lambda *_a, **_kw: []
        fc_turso.parse_result = lambda _r: ([], [])
        fc_turso.affected_row_count = lambda _r: 0
        fc_turso.redact = lambda s, *_a: s
        stubs.update({
            "tfex_common": fc,
            "tfex_common.calendar": fc_cal,
            "tfex_common.telegram": fc_tg,
            "tfex_common.turso": fc_turso,
        })

    try:
        import settrade_v2  # noqa: F401
    except ImportError:
        st = types.ModuleType("settrade_v2")
        st.Investor = object
        st.config = types.SimpleNamespace()
        st_logger = types.ModuleType("settrade_v2.logger")
        st_logger.logger = types.SimpleNamespace(setLevel=lambda _lvl: None)
        st_ctx = types.ModuleType("settrade_v2.context")
        st_ctx.RateLimit = object
        st_err = types.ModuleType("settrade_v2.errors")
        st_err.SettradeError = Exception
        stubs.update({
            "settrade_v2": st,
            "settrade_v2.logger": st_logger,
            "settrade_v2.context": st_ctx,
            "settrade_v2.errors": st_err,
        })

    with patch.dict(sys.modules, stubs):
        import collector
    return collector, stubs


def test_fail_closed_retention_skips_unverified_and_deletes_only_verified(tmp_path: Path):
    collector, _ = _import_collector_for_test()

    now_bkk = datetime(2026, 11, 20, 9, 40, 0, tzinfo=BKK_TZ)
    ok_res = [{"type": "ok", "response": {"result": {"cols": [], "rows": [], "affected_row_count": 5}}}]

    # 1. Empty manifest_dir -> fail-closed: ZERO options_snapshots DELETE executed
    with patch.object(collector, "execute_pipeline", return_value=ok_res) as mock_ep:
        collector.prune_old_intraday_snapshots(
            "https://db.turso.io/v2/pipeline",
            "tok",
            now_bkk=now_bkk,
            require_verified_manifest=True,
            manifest_dir=str(tmp_path),
        )
    sqls = [c.kwargs["requests_list"][0]["stmt"]["sql"] for c in mock_ep.call_args_list]
    assert not any("options_snapshots" in s for s in sqls)
    assert any("futures_snapshots" in s for s in sqls)
    assert any("spot_snapshots" in s for s in sqls)

    # 2. Verify only 2026-11-01 -> deletes ONLY that exact verified date window
    oa.spool_options_rows(_sample_rows(), spool_dir=tmp_path)
    built = oa.build_daily_archive("2026-11-01", spool_dir=tmp_path, parquet_writer=_fake_parquet_writer)
    oa.upload_and_verify_archive(
        built["parquet_path"],
        built["manifest_path"],
        uploader=lambda _p, _m, mf: {"file_id": "drv-ok", "size": mf["size_bytes"], "sha256": mf["sha256"]},
    )

    with patch.object(collector, "execute_pipeline", return_value=ok_res) as mock_ep2:
        collector.prune_old_intraday_snapshots(
            "https://db.turso.io/v2/pipeline",
            "tok",
            now_bkk=now_bkk,
            require_verified_manifest=True,
            manifest_dir=str(tmp_path),
        )
    opt_calls = [
        c.kwargs["requests_list"][0]["stmt"]
        for c in mock_ep2.call_args_list
        if "options_snapshots" in c.kwargs["requests_list"][0]["stmt"]["sql"]
    ]
    assert len(opt_calls) == 1
    assert opt_calls[0]["args"][0]["value"] == "2026-11-01 00:00:00"
    assert opt_calls[0]["args"][1]["value"] == "2026-11-02 00:00:00"
