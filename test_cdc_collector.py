"""
Unit tests for TFEX Intraday Collector CDC (Change Data Capture) Engine.
Tests:
1. is_tick_changed across 6 dimensions (bid, ask, bid_vol, ask_vol, last, volume)
2. Coalescing buffer behavior (merging multiple rapid ticks into single latest state per symbol)
3. Turso DDL schema migration generation (bid_vol, ask_vol)
4. Watchdog silence detection and health check
5. In-memory baseline snapshot generation (zero REST calls)
6. Checkpoint message building with CDC stats
"""
import unittest
from unittest.mock import MagicMock, patch
import time
from datetime import datetime
import pytz

from collector import (
    is_tick_changed,
    build_turso_pipeline_payload,
    SettradeClientManager,
    build_checkpoint_message,
    get_current_checkpoint,
    detect_session_window,
    is_within_trading_hours,
    SESSION_CONFIG,
    BANGKOK_TZ,
    get_penultimate_business_day,
    get_contract_last_trading_day,
    clean_mode_guard,
    _http_session,
    is_tick_within_session,
    to_turso_arg,
    generate_all_active_strikes,
    STRIKE_STEP,
)


class TestCDCCollector(unittest.TestCase):

    def test_is_tick_changed_six_dimensions(self):
        base = {
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 100.0,
            "ask_vol": 150.0,
            "last": 920.2,
            "volume": 5000.0
        }
        # Unchanged
        self.assertFalse(is_tick_changed(base, dict(base)))

        # None prev -> True
        self.assertTrue(is_tick_changed(None, base))

        # 1. Bid change
        c_bid = dict(base, bid=920.1)
        self.assertTrue(is_tick_changed(base, c_bid))

        # 2. Ask change
        c_ask = dict(base, ask=920.6)
        self.assertTrue(is_tick_changed(base, c_ask))

        # 3. Bid volume change
        c_bvol = dict(base, bid_vol=120.0)
        self.assertTrue(is_tick_changed(base, c_bvol))

        # 4. Ask volume change
        c_avol = dict(base, ask_vol=180.0)
        self.assertTrue(is_tick_changed(base, c_avol))

        # 5. Last price change
        c_last = dict(base, last=920.5)
        self.assertTrue(is_tick_changed(base, c_last))

        # 6. Cumulative volume change
        c_vol = dict(base, volume=5010.0)
        self.assertTrue(is_tick_changed(base, c_vol))

    def test_coalescing_buffer_deduplication(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        
        with patch("collector.datetime") as mock_dt:
            mock_now = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 15, 0))
            mock_dt.now.return_value = mock_now
            mock_dt.strftime = datetime.strftime

            # Simulate 10 incoming ticks for symbol S50Z26 within 1 micro-batch window
            for i in range(10):
                mock_msg = {
                    "is_success": True,
                    "data": {
                        "symbol": "S50Z26",
                        "bid_price1": 920.0 + i * 0.1,
                        "ask_price1": 920.5 + i * 0.1,
                        "bid_volume1": 100 + i,
                        "ask_volume1": 200 + i,
                        "last": 920.2 + i * 0.1,
                        "total_volume": 1000 + i
                    }
                }
                mgr.on_bid_offer(mock_msg)

            # Buffer should contain exactly 1 entry for S50Z26 (the coalesced latest state)
            self.assertEqual(len(mgr.coalesced_buffer), 1)
            latest = mgr.coalesced_buffer["S50Z26"]
            self.assertAlmostEqual(latest["bid"], 920.9)
            self.assertEqual(latest["bid_vol"], 109)
            self.assertEqual(mgr.cdc_stats["received"], 10)
            self.assertEqual(mgr.cdc_stats["changed"], 10)
            self.assertEqual(mgr.cdc_stats["deduped"], 0)

            # Send an identical 11th tick -> should be filtered out by noise filter
            identical_msg = {
                "is_success": True,
                "data": {
                    "symbol": "S50Z26",
                    "bid_price1": 920.9,
                    "ask_price1": 921.4,
                    "bid_volume1": 109,
                    "ask_volume1": 209,
                    "last": 921.1,
                    "total_volume": 1009
                }
            }
            mgr.on_bid_offer(identical_msg)
            self.assertEqual(mgr.cdc_stats["received"], 11)
            self.assertEqual(mgr.cdc_stats["changed"], 10)
            self.assertEqual(mgr.cdc_stats["deduped"], 1)

    def test_watchdog_silence_detection(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.last_tick_time = time.time() - 25.0  # 25 seconds ago
        
        is_healthy, elapsed = mgr.check_watchdog_health()
        self.assertFalse(is_healthy)
        self.assertGreaterEqual(elapsed, 25.0)

        # Reset tick time
        mgr.last_tick_time = time.time()
        is_healthy, elapsed = mgr.check_watchdog_health()
        self.assertTrue(is_healthy)
        self.assertLess(elapsed, 5.0)

    @patch("collector.save_cdc_batch_to_turso")
    def test_in_memory_baseline_snapshot(self, mock_save):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        # Prepopulate cache
        mgr.latest_market_state["S50Z26"] = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 100,
            "ask_vol": 100,
            "last": 920.0,
            "volume": 1000
        }
        mgr.latest_market_state["S50Z26C920"] = {
            "symbol": "S50Z26C920",
            "bid": 15.0,
            "ask": 15.5,
            "bid_vol": 50,
            "ask_vol": 50,
            "last": 15.2,
            "volume": 200
        }

        fut_c, opt_c = mgr.capture_baseline_snapshot("https://dummy", "token", "09:45_MORNING_OPEN")
        self.assertEqual(fut_c, 1)
        self.assertEqual(opt_c, 1)
        self.assertTrue(mock_save.called)

    def test_checkpoint_message_with_cdc_stats(self):
        now_bkk = datetime.now(BANGKOK_TZ)
        stats = {
            "spot_count": 150,
            "spot_last": 925.3,
            "spot_vol": 1000000.0,
            "fut_count": 150,
            "fut_symbol": "S50Z26",
            "fut_last": 926.0,
            "fut_oi": 500000.0,
            "opt_count": 3000,
            "opt_syms": 120,
            "morning_bars": 150,
            "afternoon_bars": 0,
            "min_ts": "09:45:00",
            "max_ts": "12:15:00",
            "db_size_str": "12.4 MB (0.24% ของโควต้า 5 GB)",
            "db_pages": 3100,
            "error_count": 0
        }
        cdc_stats = {
            "received": 50000,
            "changed": 12000,
            "deduped": 38000,
            "flushes": 400,
            "rows_written": 12000
        }
        msg = build_checkpoint_message(
            checkpoint="MIDDAY_CLOSE",
            trade_date=now_bkk.strftime("%Y-%m-%d"),
            now_bkk=now_bkk,
            stats=stats,
            is_manual=False,
            cdc_stats=cdc_stats
        )
        self.assertIn("[Intraday] พักเที่ยง", msg)
        self.assertIn("Spot 150 · Futures 150 · Options 3,000", msg)
        self.assertNotIn("CDC Stream Stats", msg)

    def test_clear_session_cache(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.latest_market_state["S50Z26"] = {"symbol": "S50Z26", "bid": 920.0}
        mgr.last_persisted_state["S50Z26"] = {"symbol": "S50Z26", "bid": 920.0}
        mgr.coalesced_buffer["S50Z26"] = {"symbol": "S50Z26", "bid": 920.0}
        mgr.bid_offer_cache["S50Z26"] = {"symbol": "S50Z26"}

        mgr.clear_session_cache()
        self.assertEqual(len(mgr.latest_market_state), 0)
        self.assertEqual(len(mgr.last_persisted_state), 0)
        self.assertEqual(len(mgr.coalesced_buffer), 0)
        self.assertEqual(len(mgr.bid_offer_cache), 0)

    @patch("collector.save_cdc_batch_to_turso")
    def test_open_interest_passes_through_baseline(self, mock_save):
        # The session loop refreshes the front future's OI from a REST quote, and
        # every writer used to hardcode None, so the column was always NULL.
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.latest_market_state["S50Z26"] = {
            "symbol": "S50Z26",
            "bid": 920.0, "ask": 920.5, "bid_vol": 10.0, "ask_vol": 20.0,
            "last": 920.2, "volume": 100.0, "open_interest": 123456.0,
            "captured_at_bkk": "2026-11-19 09:45:00"
        }
        mgr.latest_market_state["S50Z26C900"] = {
            "symbol": "S50Z26C900",
            "bid": 22.0, "ask": 22.5, "bid_vol": 5.0, "ask_vol": 10.0,
            "last": 22.2, "volume": 50.0, "captured_at_bkk": "2026-11-19 09:45:00"
        }
        mgr.capture_baseline_snapshot("https://dummy", "token", "09:45_MORNING_OPEN")
        self.assertTrue(mock_save.called)
        _, _, fut_rows, opt_rows = mock_save.call_args[0][:4]
        self.assertEqual(fut_rows[0]["open_interest"], 123456.0, "known OI must be persisted")
        self.assertIsNone(opt_rows[0]["open_interest"], "no OI in the stream stays NULL")

    def test_health_check_complete_and_partial(self):
        now_bkk = datetime.now(BANGKOK_TZ)
        base_stats = {
            "spot_count": 165,
            "spot_last": 925.3,
            "spot_vol": 1000000.0,
            "fut_count": 165,
            "fut_symbol": "S50Z26",
            "fut_last": 926.0,
            "fut_oi": 500000.0,
            "opt_count": 3000,
            "opt_syms": 120,
            "min_ts": "09:45:00",
            "max_ts": "12:30:00",
            "db_size_str": "12.4 MB (0.24% ของโควต้า 5 GB)",
            "db_pages": 3100,
            "error_count": 0
        }

        # 1. 100% (166/166 bars) -> 🟢 เก็บข้อมูลรอบเช้าครบถ้วน & 166/166 · 100%
        stats_100 = dict(base_stats, morning_bars=166)
        msg_100 = build_checkpoint_message("MIDDAY_CLOSE", "2026-11-20", now_bkk, stats_100)
        self.assertIn("🟢 เก็บข้อมูลรอบเช้าครบถ้วน", msg_100)
        self.assertIn("เช้า 166/166 · 100%", msg_100)

        # 1b. Clamped to 100% when extra ticks push morning_bars > 166
        stats_over = dict(base_stats, morning_bars=168)
        msg_over = build_checkpoint_message("MIDDAY_CLOSE", "2026-11-20", now_bkk, stats_over)
        self.assertIn("เช้า 168/166 · 100%", msg_over)

        # 2. 99.4% (165/166 bars) -> 🟢 เก็บข้อมูลรอบเช้าครบถ้วน (>= 99%)
        stats_99 = dict(base_stats, morning_bars=165)
        msg_99 = build_checkpoint_message("MIDDAY_CLOSE", "2026-11-20", now_bkk, stats_99)
        self.assertIn("🟢 เก็บข้อมูลรอบเช้าครบถ้วน", msg_99)

        # 3. 98.8% (164/166 bars) -> 🟡 เก็บข้อมูลรอบเช้าได้บางส่วน (164/166 นาที)
        stats_98 = dict(base_stats, morning_bars=164)
        msg_98 = build_checkpoint_message("MIDDAY_CLOSE", "2026-11-20", now_bkk, stats_98)
        self.assertIn("🟡 เก็บข้อมูลรอบเช้าได้บางส่วน (164/166 นาที)", msg_98)

        # 4. 90.4% (150/166 bars) -> 🟡 เก็บข้อมูลรอบเช้าได้บางส่วน (150/166 นาที)
        stats_90 = dict(base_stats, morning_bars=150)
        msg_90 = build_checkpoint_message("MIDDAY_CLOSE", "2026-11-20", now_bkk, stats_90)
        self.assertIn("🟡 เก็บข้อมูลรอบเช้าได้บางส่วน (150/166 นาที)", msg_90)

    def test_on_bid_offer_preserves_last_and_volume(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)

        # First tick has trade execution price (last=920.5, volume=50)
        t1 = {
            "is_success": True,
            "data": {
                "symbol": "S50Z26",
                "bid_price1": 920.4,
                "ask_price1": 920.6,
                "bid_volume1": 10,
                "ask_volume1": 20,
                "last": 920.5,
                "total_volume": 50
            }
        }
        with patch("collector.datetime") as mock_dt:
            # Within market hours: 10:15:00
            mock_now = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 15, 0))
            mock_dt.now.return_value = mock_now
            mock_dt.strftime = datetime.strftime
            mgr.on_bid_offer(t1)

            self.assertEqual(mgr.latest_market_state["S50Z26"]["last"], 920.5)
            self.assertEqual(mgr.latest_market_state["S50Z26"]["volume"], 50)

            # Second tick is a pure bid/offer order book change without last price (last=None, volume=0)
            t2 = {
                "is_success": True,
                "data": {
                    "symbol": "S50Z26",
                    "bid_price1": 920.3,
                    "ask_price1": 920.5,
                    "bid_volume1": 15,
                    "ask_volume1": 25,
                    "last": None,
                    "total_volume": None
                }
            }
            mgr.on_bid_offer(t2)

            # Verify that last and volume are PRESERVED and not overwritten by None / 0
            self.assertEqual(mgr.latest_market_state["S50Z26"]["last"], 920.5)
            self.assertEqual(mgr.latest_market_state["S50Z26"]["volume"], 50)
            self.assertEqual(mgr.latest_market_state["S50Z26"]["bid"], 920.3)
            self.assertEqual(mgr.latest_market_state["S50Z26"]["ask"], 920.5)

    def test_session_config_and_cutoff_timings(self):
        from datetime import time

        # 1. Pre-warm timings
        self.assertEqual(SESSION_CONFIG["MORNING"]["pre_warm_time"], time(9, 44, 30))
        self.assertEqual(SESSION_CONFIG["AFTERNOON"]["pre_warm_time"], time(13, 44, 30))

        # 2. Market open timings
        self.assertEqual(SESSION_CONFIG["MORNING"]["market_open"], time(9, 45))
        self.assertEqual(SESSION_CONFIG["AFTERNOON"]["market_open"], time(13, 45))

        # 3. Market close and cutoff timings
        self.assertEqual(SESSION_CONFIG["MORNING"]["market_close"], time(12, 30))
        self.assertEqual(SESSION_CONFIG["MORNING"]["cutoff_time"], time(12, 30, 5))
        self.assertEqual(SESSION_CONFIG["AFTERNOON"]["market_close"], time(16, 55))
        self.assertEqual(SESSION_CONFIG["AFTERNOON"]["cutoff_time"], time(16, 55, 5))

        # 4. Checkpoint mapping
        self.assertEqual(get_current_checkpoint(time(10, 0)), "MORNING_OPEN")
        self.assertEqual(get_current_checkpoint(time(12, 29, 59)), "MORNING_OPEN")
        self.assertEqual(get_current_checkpoint(time(12, 30, 0)), "MIDDAY_CLOSE")
        self.assertEqual(get_current_checkpoint(time(13, 0)), "MIDDAY_CLOSE")
        self.assertEqual(get_current_checkpoint(time(13, 44, 59)), "MIDDAY_CLOSE")
        self.assertEqual(get_current_checkpoint(time(14, 0)), "AFTERNOON_OPEN")
        self.assertEqual(get_current_checkpoint(time(16, 54, 59)), "AFTERNOON_OPEN")
        self.assertEqual(get_current_checkpoint(time(16, 55, 0)), "EVENING_CLOSE")
        self.assertEqual(get_current_checkpoint(time(17, 30)), "EVENING_CLOSE")

        # 5. Trading hours check at cutoff boundaries
        fri_12_30_00 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 12, 30, 0))
        fri_12_30_05 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 12, 30, 5))
        fri_12_30_06 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 12, 30, 6))

        in_h, _ = is_within_trading_hours(fri_12_30_00)
        self.assertTrue(in_h)
        in_h, _ = is_within_trading_hours(fri_12_30_05)
        self.assertTrue(in_h)
        in_h, _ = is_within_trading_hours(fri_12_30_06)
        self.assertFalse(in_h)

        # Afternoon trading hours boundaries (13:45:00 - 16:55:05)
        fri_13_44_59 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 13, 44, 59))
        fri_13_45_00 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 13, 45, 0))
        fri_16_55_05 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 16, 55, 5))
        fri_16_55_06 = BANGKOK_TZ.localize(datetime(2026, 11, 20, 16, 55, 6))

        in_h, _ = is_within_trading_hours(fri_13_44_59)
        self.assertFalse(in_h)
        in_h, _ = is_within_trading_hours(fri_13_45_00)
        self.assertTrue(in_h)
        in_h, _ = is_within_trading_hours(fri_16_55_05)
        self.assertTrue(in_h)
        in_h, _ = is_within_trading_hours(fri_16_55_06)
        self.assertFalse(in_h)

    def test_full_day_355_bars_health_verdict(self):
        now_bkk = datetime.now(BANGKOK_TZ)
        base_stats = {
            "spot_last": 925.3,
            "spot_vol": 1000000.0,
            "fut_count": 357,
            "fut_symbol": "S50Z26",
            "fut_last": 926.0,
            "fut_oi": 500000.0,
            "opt_count": 5000,
            "opt_syms": 120,
            "morning_bars": 166,
            "afternoon_bars": 191,
            "min_ts": "09:45:00",
            "max_ts": "16:55:00",
            "db_size_str": "15.0 MB",
            "db_pages": 3800,
            "error_count": 0
        }

        # 1. 357/357 bars (100.0%) -> 🟢 เก็บข้อมูลครบทั้งวัน
        stats_357 = dict(base_stats, spot_count=357)
        msg_357 = build_checkpoint_message("EVENING_CLOSE", "2026-11-20", now_bkk, stats_357)
        self.assertIn("🟢 เก็บข้อมูลครบทั้งวัน", msg_357)
        self.assertIn("<b>357</b>/357 นาที (100.0%)", msg_357)

        # 1b. Clamped to 100.0% when extra ticks push spot_count > 357
        stats_over = dict(base_stats, spot_count=360)
        msg_over = build_checkpoint_message("EVENING_CLOSE", "2026-11-20", now_bkk, stats_over)
        self.assertIn("<b>360</b>/357 นาที (100.0%)", msg_over)

        # 2. 354/357 bars (99.2%) -> 🟢 เก็บข้อมูลครบทั้งวัน
        stats_354 = dict(base_stats, spot_count=354)
        msg_354 = build_checkpoint_message("EVENING_CLOSE", "2026-11-20", now_bkk, stats_354)
        self.assertIn("🟢 เก็บข้อมูลครบทั้งวัน", msg_354)

        # 3. 322/357 bars (90.2%) -> 🟡 เก็บข้อมูลได้บางส่วน (322/357 นาที)
        stats_322 = dict(base_stats, spot_count=322)
        msg_322 = build_checkpoint_message("EVENING_CLOSE", "2026-11-20", now_bkk, stats_322)
        self.assertIn("🟡 เก็บข้อมูลได้บางส่วน (322/357 นาที)", msg_322)

        # 4. 300/357 bars (84.0%) -> 🚨 เก็บข้อมูลไม่ครบ (300/357 นาที)
        stats_300 = dict(base_stats, spot_count=300)
        msg_300 = build_checkpoint_message("EVENING_CLOSE", "2026-11-20", now_bkk, stats_300)
        self.assertIn("🚨 เก็บข้อมูลไม่ครบ (300/357 นาที)", msg_300)

    def test_get_penultimate_business_day_with_holidays(self):
        # In Dec 2026: Dec 31 is holiday. Business days end on Dec 30 (last) and Dec 29 (penultimate).
        p_day = get_penultimate_business_day(2026, 12)
        self.assertEqual(p_day.strftime("%Y-%m-%d"), "2026-12-29")

        ltd = get_contract_last_trading_day(2026, 12)
        self.assertEqual(ltd.strftime("%Y-%m-%d %H:%M:%S"), "2026-12-29 16:30:00")


class TestCleanModeGuard(unittest.TestCase):
    """--clean wipes three tables with no WHERE clause; it needs a second key."""

    def test_clean_requires_explicit_confirmation(self):
        self.assertIsNone(clean_mode_guard(False, False), "non-clean runs are never blocked")
        self.assertIsNone(clean_mode_guard(False, True))
        refusal = clean_mode_guard(True, False)
        self.assertIsNotNone(refusal)
        self.assertIn("--confirm-clean", refusal)
        self.assertIn("EVERY row", refusal)
        self.assertIsNone(clean_mode_guard(True, True))


class TestHttpSessionPerThread(unittest.TestCase):
    """Option quotes are fetched from N worker threads; Session is not thread-safe."""

    def test_session_is_per_thread(self):
        import threading

        main_session = _http_session()
        self.assertIs(main_session, _http_session(), "same thread must reuse its session")

        seen = {}

        def grab():
            seen["worker"] = _http_session()

        thread = threading.Thread(target=grab)
        thread.start()
        thread.join()

        self.assertIsNot(main_session, seen["worker"], "worker thread must get its own session")


class TestSessionTickGuard(unittest.TestCase):
    """Ticks outside the two continuous sessions must not be recorded."""

    def test_pre_open_ticks_are_rejected(self):
        from datetime import time as t

        self.assertFalse(is_tick_within_session(t(8, 59)))
        self.assertFalse(is_tick_within_session(t(9, 0)))
        self.assertFalse(is_tick_within_session(t(9, 44, 59)))
        self.assertTrue(is_tick_within_session(t(9, 45)))

    def test_session_boundaries(self):
        from datetime import time as t

        self.assertTrue(is_tick_within_session(t(12, 30, 5)))
        self.assertFalse(is_tick_within_session(t(12, 30, 6)))
        self.assertFalse(is_tick_within_session(t(13, 44, 59)))
        self.assertTrue(is_tick_within_session(t(13, 45)))
        self.assertTrue(is_tick_within_session(t(16, 55, 5)))
        self.assertFalse(is_tick_within_session(t(16, 55, 6)))


class TestSqlParameterisation(unittest.TestCase):
    """Dates must be bound, never interpolated into the SQL text."""

    DATE = "2026-11-20"

    @patch("collector.query_turso_pipeline")
    def test_stat_queries_bind_every_date(self, mock_query):
        from collector import query_turso_intraday_stats

        mock_query.return_value = []
        query_turso_intraday_stats("https://dummy/v2/pipeline", "tok", self.DATE)

        stmts = [r["stmt"] for r in mock_query.call_args[0][2] if r["type"] == "execute"]
        self.assertTrue(stmts)
        for stmt in stmts:
            self.assertNotIn(self.DATE, stmt["sql"], f"date interpolated into SQL: {stmt['sql'][:60]}")
            if stmt["sql"].startswith("PRAGMA"):
                continue
            self.assertIn("?", stmt["sql"])
            self.assertTrue(stmt.get("args"), f"no bound args for: {stmt['sql'][:60]}")

    @patch("collector.query_turso_pipeline")
    def test_stat_queries_fetch_latest_positive_oi(self, mock_query):
        from collector import query_turso_intraday_stats

        def _ok(cols, rows):
            return {
                "type": "ok",
                "response": {
                    "result": {
                        "cols": [{"name": c} for c in cols],
                        "rows": [[{"type": "null"} if v is None else {"type": "text" if isinstance(v, str) else "float", "value": str(v)} for v in r] for r in rows],
                    }
                },
            }

        # Index 3 (latest front futures) has open_interest=None; index 10 has latest positive OI.
        mock_query.return_value = [
            _ok(["spot_count", "min_ts", "max_ts"], [[15, "2026-11-20 09:45:00", "2026-11-20 10:00:00"]]),
            _ok(["last", "volume", "value", "captured_at_bkk"], [[992.28, 1000.0, 2000.0, "2026-11-20 10:00:00"]]),
            _ok(["fut_count"], [[15]]),
            _ok(["symbol", "last", "bid", "ask", "volume", "open_interest", "captured_at_bkk"],
                [["S50Z26", 992.20, 992.10, 992.30, 500.0, None, "2026-11-20 10:00:00"]]),
            _ok(["opt_count"], [[100]]),
            _ok(["morning_bars", "min_morning", "max_morning"], [[15, "2026-11-20 09:45:00", "2026-11-20 10:00:00"]]),
            _ok(["afternoon_bars", "min_afternoon", "max_afternoon"], [[0, None, None]]),
            _ok(["page_count"], [[1000]]),
            _ok(["page_size"], [[4096]]),
            _ok(["err_count"], [[0]]),
            _ok(["open_interest"], [[476505.0]]),
            _ok(["symbol", "last", "bid", "ask", "volume", "open_interest", "captured_at_bkk"], []),
            _ok(["symbol", "last", "bid", "ask", "volume", "open_interest", "captured_at_bkk"], []),
            _ok(["symbol", "last", "bid", "ask", "volume", "open_interest", "captured_at_bkk"], []),
        ]

        stats = query_turso_intraday_stats("https://dummy/v2/pipeline", "tok", self.DATE)
        self.assertEqual(stats["fut_oi"], 476505.0)
        self.assertEqual(stats["fut_count"], 15)
        self.assertEqual(stats["opt_count"], 100)

        stmts = [r["stmt"] for r in mock_query.call_args[0][2] if r["type"] == "execute"]
        self.assertNotIn("COUNT(DISTINCT", stmts[2]["sql"].upper())
        self.assertNotIn("COUNT(DISTINCT", stmts[4]["sql"].upper())
        for stmt in stmts:
            self.assertNotIn("ORDER BY (CASE", stmt["sql"].upper())

        oi_stmt = stmts[10]
        self.assertIn("open_interest IS NOT NULL AND open_interest > 0", oi_stmt["sql"])
        self.assertIn("ORDER BY captured_at_bkk DESC LIMIT 1", oi_stmt["sql"])
        self.assertEqual(oi_stmt["args"][0]["value"], "S50Z26")
        self.assertEqual(oi_stmt["args"][1]["value"], self.DATE)
        self.assertEqual(oi_stmt["args"][2]["value"], "2026-11-21")

    @patch("collector.query_turso_pipeline")
    def test_stat_queries_front_futures_fallback_tiers(self, mock_query):
        from collector import query_turso_intraday_stats

        def _ok(cols, rows):
            return {
                "type": "ok",
                "response": {
                    "result": {
                        "cols": [{"name": c} for c in cols],
                        "rows": [[{"type": "null"} if v is None else {"type": "text" if isinstance(v, str) else "float", "value": str(v)} for v in r] for r in rows],
                    }
                },
            }

        fut_cols = ["symbol", "last", "bid", "ask", "volume", "open_interest", "captured_at_bkk"]
        base = [
            _ok(["spot_count", "min_ts", "max_ts"], [[1, "2026-11-20 09:45:00", "2026-11-20 09:45:00"]]),
            _ok(["last", "volume", "value", "captured_at_bkk"], [[992.0, 10.0, 20.0, "2026-11-20 09:45:00"]]),
            _ok(["fut_count"], [[2]]),
            _ok(fut_cols, []),  # 3: tier 3 empty
            _ok(["opt_count"], [[0]]),
            _ok(["morning_bars", "min_morning", "max_morning"], [[1, "2026-11-20 09:45:00", "2026-11-20 09:45:00"]]),
            _ok(["afternoon_bars", "min_afternoon", "max_afternoon"], [[0, None, None]]),
            _ok(["page_count"], [[10]]),
            _ok(["page_size"], [[4096]]),
            _ok(["err_count"], [[0]]),
            _ok(["open_interest"], []),
        ]

        # Tier 2 hit (front symbol with last=None -> mid-price fallback from bid/ask)
        mock_query.return_value = base + [
            _ok(fut_cols, [["S50Z26", None, 991.0, 992.0, 0.0, 100.0, "2026-11-20 09:45:00"]]),
            _ok(fut_cols, [["S50H27", 995.0, 994.0, 996.0, 5.0, 50.0, "2026-11-20 09:45:00"]]),
            _ok(fut_cols, [["S50H27", 995.0, 994.0, 996.0, 5.0, 50.0, "2026-11-20 09:45:00"]]),
        ]
        stats_t2 = query_turso_intraday_stats("https://dummy/v2/pipeline", "tok", self.DATE)
        self.assertEqual(stats_t2["fut_symbol"], "S50Z26")
        self.assertEqual(stats_t2["fut_last"], 991.5)

        # Tier 1 hit (front symbol absent, non-front symbol with valid last > 0)
        mock_query.return_value = base + [
            _ok(fut_cols, []),
            _ok(fut_cols, [["S50H27", 995.0, 994.0, 996.0, 5.0, 50.0, "2026-11-20 09:45:00"]]),
            _ok(fut_cols, [["S50M27", None, 990.0, 991.0, 0.0, 10.0, "2026-11-20 09:45:00"]]),
        ]
        stats_t1 = query_turso_intraday_stats("https://dummy/v2/pipeline", "tok", self.DATE)
        self.assertEqual(stats_t1["fut_symbol"], "S50H27")
        self.assertEqual(stats_t1["fut_last"], 995.0)

        # Tier 0 hit (only non-front symbol with last=None)
        mock_query.return_value = base + [
            _ok(fut_cols, []),
            _ok(fut_cols, []),
            _ok(fut_cols, [["S50M27", None, 990.0, 991.0, 0.0, 10.0, "2026-11-20 09:45:00"]]),
        ]
        stats_t0 = query_turso_intraday_stats("https://dummy/v2/pipeline", "tok", self.DATE)
        self.assertEqual(stats_t0["fut_symbol"], "S50M27")
        self.assertEqual(stats_t0["fut_last"], 990.5)

    @patch("collector.query_turso_pipeline")
    def test_intraday_data_check_binds_date(self, mock_query):
        from collector import has_intraday_data_for_date

        mock_query.return_value = []
        self.assertFalse(has_intraday_data_for_date("https://dummy/v2/pipeline", "tok", self.DATE))

        stmt = mock_query.call_args[0][2][0]["stmt"]
        self.assertIn("SELECT 1 FROM spot_snapshots", stmt["sql"])
        self.assertIn("LIMIT 1", stmt["sql"])
        self.assertNotIn("COUNT(", stmt["sql"].upper())
        self.assertNotIn(self.DATE, stmt["sql"])
        self.assertEqual(stmt["args"][0], {"type": "text", "value": self.DATE})
        self.assertEqual(stmt["args"][1], {"type": "text", "value": "2026-11-21"})

        mock_query.return_value = [{
            "type": "ok",
            "response": {"result": {"cols": [{"name": "1"}], "rows": [[{"type": "integer", "value": "1"}]]}},
        }]
        self.assertTrue(has_intraday_data_for_date("https://dummy/v2/pipeline", "tok", self.DATE))

    @patch("collector.query_turso_pipeline")
    def test_worker_active_check_binds_date(self, mock_query):
        from collector import is_worker_already_active

        mock_query.return_value = []
        is_worker_already_active("https://dummy/v2/pipeline", "tok", BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 0)))

        stmt = mock_query.call_args[0][2][0]["stmt"]
        self.assertNotIn(self.DATE, stmt["sql"])
        self.assertEqual(stmt["args"][0], {"type": "text", "value": self.DATE})
        self.assertEqual(stmt["args"][1], {"type": "text", "value": "2026-11-21"})

    def test_ddl_indexes_cover_snapshot_queries(self):
        import sqlite3
        from collector import DDL_INDEXES, DDL_STATEMENTS

        self.assertEqual(len(DDL_INDEXES), 5)
        joined_ddl = "\n".join(DDL_INDEXES)
        self.assertNotIn("sym_captured", joined_ddl)
        self.assertIn("idx_options_snapshots_series_captured", joined_ddl)

        conn = sqlite3.connect(":memory:")
        for stmt in DDL_STATEMENTS:
            conn.execute(stmt)

        plan_latest = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT SUBSTR(MAX(captured_at_bkk), 1, 10) FROM spot_snapshots;"
            ).fetchall()
        )
        self.assertIn("idx_spot_snapshots_captured", plan_latest)

        plan_range = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM options_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ?;",
                ("2026-11-20", "2026-11-21"),
            ).fetchall()
        )
        self.assertIn("idx_options_snapshots_captured", plan_range)

        plan_series = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM options_snapshots WHERE series = ? AND captured_at_bkk >= ? AND captured_at_bkk <= ?;",
                ("Z26", "2026-11-20 09:45:00", "2026-11-20 09:48:00"),
            ).fetchall()
        )
        self.assertIn("idx_options_snapshots_series_captured", plan_series)

        plan_fut_cnt = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM futures_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ?;",
                ("2026-11-20", "2026-11-21"),
            ).fetchall()
        )
        self.assertIn("idx_futures_snapshots_captured", plan_fut_cnt)

        plan_fut_tier3 = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT symbol, last, bid, ask, volume, open_interest, captured_at_bkk "
                "FROM futures_snapshots WHERE symbol = ? AND captured_at_bkk >= ? AND captured_at_bkk < ? "
                "AND last IS NOT NULL AND last > 0 ORDER BY captured_at_bkk DESC LIMIT 1;",
                ("S50Z26", "2026-11-20", "2026-11-21"),
            ).fetchall()
        )
        self.assertIn("sqlite_autoindex_futures_snapshots_1", plan_fut_tier3)
        self.assertNotIn("TEMP B-TREE", plan_fut_tier3)

        plan_has_data = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT 1 FROM spot_snapshots WHERE captured_at_bkk >= ? AND captured_at_bkk < ? LIMIT 1;",
                ("2026-11-20", "2026-11-21"),
            ).fetchall()
        )
        self.assertIn("idx_spot_snapshots_captured", plan_has_data)

        plan_err = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM intraday_tick_errors WHERE trade_date = ?;",
                ("2026-11-20",),
            ).fetchall()
        )
        self.assertIn("idx_intraday_tick_errors_trade_date", plan_err)
        self.assertNotIn("SCAN intraday_tick_errors", plan_err)


class TestTelegramTokenHygiene(unittest.TestCase):
    """The bot token lives in the request URL; it must never reach a log line."""

    def test_transport_error_does_not_log_the_token(self):
        """
        Dispatch now goes through tfex_common.telegram, which logs only the exception
        class name (the request URL carries the bot token) and returns False instead
        of raising. The log line is a stdout print, not the collector logger.
        """
        import io
        import requests
        from contextlib import redirect_stdout
        from unittest.mock import patch as _patch

        import tfex_common.telegram as tg
        from collector import send_telegram_message

        token = "123456789:***"
        boom = requests.ConnectionError(
            f"HTTPSConnectionPool(host='api.telegram.org'): Max retries exceeded with url: /bot{token}/sendMessage"
        )

        buf = io.StringIO()
        with _patch.object(tg.requests, "post", side_effect=boom), redirect_stdout(buf):
            ok = send_telegram_message(token, "1", "hello")

        self.assertFalse(ok)
        out = buf.getvalue()
        self.assertNotIn(token, out, "bot token leaked into logs")
        self.assertIn("ConnectionError", out)


class TestMarketInactiveExitCode(unittest.TestCase):
    """An inactive market must not exit 0 (cron would call it a success)."""

    def test_no_candles_today_exits_nonzero(self):
        from datetime import date, timedelta
        from collector import check_holiday_early_exit

        yesterday = datetime.now(BANGKOK_TZ).date() - timedelta(days=1)
        stale_epoch = int(BANGKOK_TZ.localize(datetime(yesterday.year, yesterday.month, yesterday.day, 15, 0)).timestamp())

        class FakeMarketData:
            def get_candlestick(self, symbol, interval="1m", limit=1):
                return {"time": [stale_epoch], "close": [900.0]}

        with self.assertRaises(SystemExit) as ctx:
            check_holiday_early_exit(FakeMarketData(), "Z26", datetime.now(BANGKOK_TZ))
        self.assertEqual(ctx.exception.code, 3)


class TestTursoArgEncoding(unittest.TestCase):
    """NaN/Inf are not valid JSON; they must degrade to NULL, not break a batch."""

    def test_nan_and_inf_become_null(self):
        self.assertEqual(to_turso_arg(float("nan")), {"type": "null"})
        self.assertEqual(to_turso_arg(float("inf")), {"type": "null"})
        self.assertEqual(to_turso_arg(float("-inf")), {"type": "null"})

    def test_normal_values_keep_their_type(self):
        self.assertEqual(to_turso_arg(1.5), {"type": "float", "value": 1.5})
        self.assertEqual(to_turso_arg(3), {"type": "integer", "value": "3"})
        self.assertEqual(to_turso_arg(True), {"type": "integer", "value": "1"})
        self.assertEqual(to_turso_arg(None), {"type": "null"})


class TestStrikeGrid(unittest.TestCase):
    def test_grid_is_step_aligned_and_widened_around_atm(self):
        grid = generate_all_active_strikes(920.0)
        self.assertIn(750, grid)
        self.assertIn(1350, grid)
        self.assertTrue(all(k % STRIKE_STEP == 0 for k in grid), "every strike must sit on the step")
        self.assertEqual(min(grid), 670, "ATM 920 - 250 must widen the low end")
        self.assertEqual(max(grid), 1350, "the fixed 1350 ceiling still wins")

    def test_no_atm_falls_back_to_the_fixed_window(self):
        grid = generate_all_active_strikes(None)
        self.assertEqual(min(grid), 750)
        self.assertEqual(max(grid), 1350)

class TestTursoBatchTransport(unittest.TestCase):
    """
    The CDC batch writer now goes through tfex_common.turso.execute_pipeline().
    These pin the contract the collector relies on: success is silent-but-logged,
    a statement error raises, and the bearer token never reaches the message.
    """

    REQS = {"requests": [{"type": "execute", "stmt": {"sql": "INSERT INTO t VALUES (1)"}},
                         {"type": "close"}]}
    URL = "https://db.turso.io/v2/pipeline"
    TOKEN = "tok_live_abcdef123456"

    def _post_returning(self, status=200, body=None, text=""):
        class R:
            status_code = status
            def __init__(self):
                self.text = text
                self._body = body or {}
            def json(self):
                return self._body
        return R()

    def test_success_logs_and_returns_none(self):
        import tfex_common.turso as turso
        from collector import execute_turso_pipeline

        ok = self._post_returning(body={"results": [{"type": "ok", "response": {"result": {"cols": [], "rows": []}}}]})
        with patch.object(turso.requests, "post", return_value=ok):
            with self.assertLogs("tfex_collector", level="INFO") as logs:
                result = execute_turso_pipeline(self.URL, self.TOKEN, self.REQS)
        self.assertIsNone(result)
        self.assertIn("committed successfully", " ".join(logs.output))

    def test_statement_error_raises(self):
        import tfex_common.turso as turso
        from collector import execute_turso_pipeline

        bad = self._post_returning(body={"results": [{"type": "error",
                                                     "error": {"message": "UNIQUE constraint failed"}}]})
        with patch.object(turso.requests, "post", return_value=bad):
            with self.assertLogs("tfex_collector", level="ERROR"):
                with self.assertRaises(RuntimeError) as ctx:
                    execute_turso_pipeline(self.URL, self.TOKEN, self.REQS)
        self.assertIn("UNIQUE constraint failed", str(ctx.exception))

    def test_token_never_appears_in_error_message(self):
        import tfex_common.turso as turso
        from collector import execute_turso_pipeline

        leaky = self._post_returning(status=400, text=f"Authorization: Bearer {self.TOKEN} rejected")
        with patch.object(turso.requests, "post", return_value=leaky):
            with self.assertLogs("tfex_collector", level="ERROR") as logs:
                with self.assertRaises(RuntimeError) as ctx:
                    execute_turso_pipeline(self.URL, self.TOKEN, self.REQS)
        self.assertNotIn(self.TOKEN, str(ctx.exception))
        self.assertNotIn(self.TOKEN, " ".join(logs.output))
        self.assertIn("***", str(ctx.exception))

    def test_query_adapter_returns_raw_results(self):
        import tfex_common.turso as turso
        from collector import query_turso_pipeline

        body = {"results": [{"type": "ok", "response": {"result": {"cols": [{"name": "n"}],
                                                                 "rows": [[{"type": "integer", "value": "3"}]]}}}]}
        with patch.object(turso.requests, "post", return_value=self._post_returning(body=body)):
            results = query_turso_pipeline(self.URL, self.TOKEN, self.REQS["requests"])
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["type"], "ok")

class TestCheckpointMessageHonesty(unittest.TestCase):
    """
    The old message printed "Status: 🟢 Morning Session Active" from the clock alone,
    and rendered missing prices as "N/A" inside a list of real numbers.
    """

    def _stats(self, **kw):
        base = dict(spot_count=45, spot_last=925.3, spot_vol=1000, fut_count=45,
                    fut_symbol="S50Z26", fut_last=926.0, fut_oi=500000, opt_count=900,
                    opt_syms=120, morning_bars=45, afternoon_bars=0, min_ts="09:45:00",
                    max_ts="10:29:00", db_size_str="12.4 MB", db_pages=3100, error_count=0)
        base.update(kw)
        return base

    def _msg(self, stats=None, checkpoint="MORNING_OPEN", now=None, cdc=None):
        import collector as col
        bkk = col.BANGKOK_TZ
        now = now or bkk.localize(datetime(2026, 11, 20, 10, 30, 0))
        return col.build_checkpoint_message(checkpoint, "2026-11-20", now,
                                            stats or self._stats(), cdc_stats=cdc)

    def test_fresh_bars_report_a_healthy_session(self):
        msg = self._msg()
        self.assertIn("🟢 เก็บข้อมูลปกติ", msg)

    def test_stale_bars_are_not_reported_as_active(self):
        msg = self._msg(stats=self._stats(max_ts="09:55:00"))
        self.assertIn("บาร์ล่าสุดค้างมา 35 นาที", msg)
        self.assertNotIn("เก็บข้อมูลปกติ", msg)
        self.assertNotIn("Session Active", msg)

    def test_missing_price_is_pending_not_na(self):
        msg = self._msg(stats=self._stats(spot_last=None))
        self.assertIn("ยังไม่พร้อม", msg)
        self.assertNotIn(">N/A<", msg)

    def test_missing_storage_is_pending(self):
        msg = self._msg(stats=self._stats(db_size_str="-"))
        self.assertIn("ยังไม่ทราบ", msg)

    def test_zero_futures_is_flagged_as_abnormal(self):
        msg = self._msg(stats=self._stats(fut_count=0))
        self.assertIn("🔴 ผิดปกติ", msg)
        self.assertIn("Futures ยังไม่เข้า", msg)

    def test_close_report_keeps_the_daily_ratio_line(self):
        msg = self._msg(stats=self._stats(spot_count=357, morning_bars=166,
                                          afternoon_bars=191, min_ts="09:45:00",
                                          max_ts="16:55:00"), checkpoint="EVENING_CLOSE")
        self.assertIn("/357 นาที (100.0%)", msg)
        self.assertIn("🟢 เก็บข้อมูลครบทั้งวัน", msg)

    def test_message_stays_compact(self):
        """Regression guard: keep the plain-Thai message compact."""
        close = self._msg(stats=self._stats(spot_count=357, morning_bars=166,
                                            afternoon_bars=191, min_ts="09:45:00",
                                            max_ts="16:55:00"), checkpoint="EVENING_CLOSE")
        self.assertLessEqual(len(close), 600)
        self.assertLessEqual(len(self._msg()), 600)

    def test_span_shows_only_the_clock(self):
        msg = self._msg(stats=self._stats(spot_count=357, morning_bars=166,
                                          afternoon_bars=191, min_ts="2026-11-20 09:45:00",
                                          max_ts="2026-11-20 16:55:00"),
                        checkpoint="EVENING_CLOSE")
        self.assertIn("09:45–16:55", msg)
        self.assertNotIn("2026-11-20 09:45", msg)


class TestPartialStateAndWatchdogReset(unittest.TestCase):
    def _make_mgr(self):
        return SettradeClientManager(
            app_id="test",
            app_secret="test",
            broker_id="test",
            app_code="ALGO",
            is_sandbox=True,
        )

    @patch("collector.save_cdc_batch_to_turso")
    def test_flush_coalesced_buffer_handles_missing_bid_keys(self, mock_save):
        mgr = self._make_mgr()
        mgr.coalesced_buffer["S50Z26"] = {
            "symbol": "S50Z26",
            "captured_at_bkk": "2026-11-30 09:45:00",
            "last": 985.5,
        }
        mgr.coalesced_buffer["S50Z26C950"] = {
            "symbol": "S50Z26C950",
            "captured_at_bkk": "2026-11-30 09:45:00",
            "last": 40.0,
        }

        flushed = mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")
        self.assertEqual(flushed, 2)
        mock_save.assert_called_once()
        _, _, fut_rows, opt_rows = mock_save.call_args[0]
        self.assertEqual(len(fut_rows), 1)
        self.assertIsNone(fut_rows[0]["bid"])
        self.assertEqual(fut_rows[0]["last"], 985.5)
        self.assertEqual(len(opt_rows), 1)
        self.assertIsNone(opt_rows[0]["bid"])

    @patch("collector.save_cdc_batch_to_turso")
    def test_capture_baseline_snapshot_handles_missing_bid_keys(self, mock_save):
        mgr = self._make_mgr()
        mgr.latest_market_state["S50Z26"] = {
            "symbol": "S50Z26",
            "captured_at_bkk": "2026-11-30 09:45:00",
            "last": 985.5,
        }
        fut_cnt, opt_cnt = mgr.capture_baseline_snapshot(
            "https://db.turso.io/v2/pipeline", "tok", "09:45_MORNING_OPEN"
        )
        self.assertEqual(fut_cnt, 1)
        self.assertEqual(opt_cnt, 0)
        mock_save.assert_called_once()

    def test_reset_watchdog_timer_clears_premarket_silence(self):
        mgr = self._make_mgr()
        mgr.last_tick_time = 0.0
        healthy_before, elapsed_before = mgr.check_watchdog_health()
        self.assertFalse(healthy_before)
        self.assertGreater(elapsed_before, 30.0)

        mgr.reset_watchdog_timer()
        healthy_after, elapsed_after = mgr.check_watchdog_health()
        self.assertTrue(healthy_after)
        self.assertLess(elapsed_after, 5.0)


class TestFlushCoalescedBufferReliability(unittest.TestCase):
    """Critical #1: flush_coalesced_buffer must not lose data or corrupt last_persisted_state on Turso failure."""

    def _make_mgr(self):
        return SettradeClientManager("app_id", "secret", "broker", "code", False)

    @patch("collector.save_cdc_batch_to_turso")
    def test_flush_failure_preserves_buffer_and_baseline_then_recovers(self, mock_save):
        mgr = self._make_mgr()
        prior_persisted = {
            "symbol": "S50Z26",
            "bid": 919.5,
            "ask": 920.0,
            "bid_vol": 50.0,
            "ask_vol": 60.0,
            "last": 919.8,
            "volume": 900.0,
            "captured_at_bkk": "2026-11-30 09:44:57",
        }
        mgr.last_persisted_state["S50Z26"] = dict(prior_persisted)

        pending_fut = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 100.0,
            "ask_vol": 120.0,
            "last": 920.2,
            "volume": 1000.0,
            "captured_at_bkk": "2026-11-30 09:45:00",
        }
        pending_opt = {
            "symbol": "S50Z26C920",
            "bid": 15.0,
            "ask": 15.5,
            "bid_vol": 20.0,
            "ask_vol": 30.0,
            "last": 15.2,
            "volume": 200.0,
            "captured_at_bkk": "2026-11-30 09:45:00",
        }
        mgr.coalesced_buffer["S50Z26"] = dict(pending_fut)
        mgr.coalesced_buffer["S50Z26C920"] = dict(pending_opt)

        # 1. Turso fails -> exception propagates, buffer & baseline are untouched
        mock_save.side_effect = RuntimeError("Turso 503")
        with self.assertRaises(RuntimeError):
            mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")

        self.assertIn("S50Z26", mgr.coalesced_buffer)
        self.assertIn("S50Z26C920", mgr.coalesced_buffer)
        self.assertEqual(mgr.last_persisted_state["S50Z26"], prior_persisted)
        self.assertNotIn("S50Z26C920", mgr.last_persisted_state)
        self.assertEqual(mgr.cdc_stats["flushes"], 0)
        self.assertEqual(mgr.cdc_stats["rows_written"], 0)

        # 2. Turso recovers -> retry flushes both rows, updates baseline, clears buffer
        mock_save.side_effect = None
        flushed = mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")
        self.assertEqual(flushed, 2)
        self.assertEqual(len(mgr.coalesced_buffer), 0)
        self.assertEqual(mgr.last_persisted_state["S50Z26"]["bid"], 920.0)
        self.assertEqual(mgr.last_persisted_state["S50Z26C920"]["last"], 15.2)
        self.assertEqual(mgr.cdc_stats["flushes"], 1)
        self.assertEqual(mgr.cdc_stats["rows_written"], 2)

    @patch("collector.save_cdc_batch_to_turso")
    def test_concurrent_tick_during_flush_is_not_lost(self, mock_save):
        mgr = self._make_mgr()
        t1 = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 100.0,
            "ask_vol": 100.0,
            "last": 920.0,
            "volume": 1000.0,
            "captured_at_bkk": "2026-11-30 09:45:00",
            "updated_at": 1000.0,
        }
        t_static = {
            "symbol": "S50Z26H27",
            "bid": 918.0,
            "ask": 918.5,
            "bid_vol": 10.0,
            "ask_vol": 10.0,
            "last": 918.0,
            "volume": 50.0,
            "captured_at_bkk": "2026-11-30 09:45:00",
            "updated_at": 1000.0,
        }
        mgr.coalesced_buffer["S50Z26"] = t1
        mgr.coalesced_buffer["S50Z26H27"] = t_static

        t2 = {
            "symbol": "S50Z26",
            "bid": 921.0,
            "ask": 921.5,
            "bid_vol": 150.0,
            "ask_vol": 150.0,
            "last": 921.0,
            "volume": 1200.0,
            "captured_at_bkk": "2026-11-30 09:45:01",
            "updated_at": 1001.0,
        }

        def simulate_concurrent_tick(*args, **kwargs):
            # Simulate a new WebSocket tick arriving while Turso HTTP write is in flight
            with mgr._cache_lock:
                mgr.coalesced_buffer["S50Z26"] = t2

        mock_save.side_effect = simulate_concurrent_tick
        flushed1 = mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")
        self.assertEqual(flushed1, 2)

        # Unchanged symbol was cleared; concurrently updated symbol must still be in buffer!
        self.assertNotIn("S50Z26H27", mgr.coalesced_buffer)
        self.assertIn("S50Z26", mgr.coalesced_buffer)
        self.assertEqual(mgr.coalesced_buffer["S50Z26"]["bid"], 921.0)
        self.assertEqual(mgr.last_persisted_state["S50Z26"]["bid"], 920.0)

        # Next flush persists t2
        mock_save.side_effect = None
        flushed2 = mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")
        self.assertEqual(flushed2, 1)
        self.assertEqual(len(mgr.coalesced_buffer), 0)
        self.assertEqual(mgr.last_persisted_state["S50Z26"]["bid"], 921.0)

    @patch("collector.save_cdc_batch_to_turso")
    def test_in_place_mutation_during_flush_is_not_lost(self, mock_save):
        mgr = self._make_mgr()
        t1 = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 100.0,
            "ask_vol": 100.0,
            "last": 920.0,
            "volume": 1000.0,
            "captured_at_bkk": "2026-11-30 09:45:00",
        }
        mgr.coalesced_buffer["S50Z26"] = t1

        def simulate_inplace_rest_refresh(*args, **kwargs):
            with mgr._cache_lock:
                mgr.coalesced_buffer["S50Z26"]["last"] = 920.5
                mgr.coalesced_buffer["S50Z26"]["volume"] = 1050.0

        mock_save.side_effect = simulate_inplace_rest_refresh
        flushed1 = mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")
        self.assertEqual(flushed1, 1)
        self.assertIn("S50Z26", mgr.coalesced_buffer)
        self.assertEqual(mgr.coalesced_buffer["S50Z26"]["last"], 920.5)
        self.assertEqual(mgr.last_persisted_state["S50Z26"]["last"], 920.0)


class TestHighPriorityFixes(unittest.TestCase):
    """Tests for Phase 2 High-priority fixes (#2-#6)."""

    def test_checkpoint_notified_cache_and_ddl_dedup(self):
        import collector as col

        col._ensured_telegram_log_urls.clear()
        notified_cache = set()
        now_bkk = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 15, 0))

        with patch("collector.query_turso_pipeline") as mock_query, \
             patch("collector.is_checkpoint_already_notified", return_value=True) as mock_notified:
            mock_query.return_value = [{"type": "ok"}]

            # First call: runs ensure_telegram_log_table DDL once and checks Turso once
            res1 = col.check_and_send_checkpoints(
                now_bkk, "https://db.turso.io/v2/pipeline", "tok",
                "bot_tok", "chat_1", force_notify=False, notified_cache=notified_cache
            )
            self.assertFalse(res1)
            self.assertEqual(mock_query.call_count, 1)
            self.assertEqual(mock_notified.call_count, 1)
            self.assertIn(("2026-11-20", "MORNING_OPEN"), notified_cache)

            # Second call in same window: zero Turso DDL or checkpoint queries!
            res2 = col.check_and_send_checkpoints(
                now_bkk, "https://db.turso.io/v2/pipeline", "tok",
                "bot_tok", "chat_1", force_notify=False, notified_cache=notified_cache
            )
            self.assertFalse(res2)
            self.assertEqual(mock_query.call_count, 1)
            self.assertEqual(mock_notified.call_count, 1)

    def test_bar_age_minutes_no_lmt_skew_on_full_timestamp(self):
        from collector import _bar_age_minutes

        now_bkk = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 30, 0))
        age = _bar_age_minutes("2026-11-20 09:55:00", now_bkk)
        self.assertIsNotNone(age)
        self.assertAlmostEqual(age, 35.0, places=4)

    def test_conn_lock_serializes_concurrent_auth_and_reconnect(self):
        import threading
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        self.assertIsNotNone(mgr._conn_lock)

        active = 0
        max_concurrent = 0
        probe_lock = threading.Lock()

        def fake_investor(**kwargs):
            nonlocal active, max_concurrent
            with probe_lock:
                active += 1
                max_concurrent = max(max_concurrent, active)
            time.sleep(0.03)
            with probe_lock:
                active -= 1
            inst = MagicMock()
            inst.MarketData.return_value = MagicMock()
            return inst

        with patch("collector.Investor", side_effect=fake_investor):
            t1 = threading.Thread(target=mgr.connect)
            t2 = threading.Thread(target=mgr.handle_auth_failure)
            t1.start()
            t2.start()
            t1.join()
            t2.join()

        self.assertEqual(max_concurrent, 1, "_conn_lock must prevent concurrent connect() races")

    def test_on_bid_offer_preserves_open_interest(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.latest_market_state["S50Z26"] = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 10.0,
            "ask_vol": 20.0,
            "last": 920.2,
            "volume": 100.0,
            "open_interest": 250000.0,
            "captured_at_bkk": "2026-11-20 10:14:00",
        }

        tick_msg = {
            "is_success": True,
            "data": {
                "symbol": "S50Z26",
                "bid_price1": 920.1,
                "ask_price1": 920.6,
                "bid_volume1": 15,
                "ask_volume1": 25,
                "last": 920.2,
                "total_volume": 105,
            }
        }
        with patch("collector.datetime") as mock_dt:
            mock_dt.now.return_value = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 15, 0))
            mock_dt.strftime = datetime.strftime
            mgr.on_bid_offer(tick_msg)

        self.assertEqual(mgr.latest_market_state["S50Z26"]["open_interest"], 250000.0)
        self.assertEqual(mgr.coalesced_buffer["S50Z26"]["open_interest"], 250000.0)

    def test_run_single_snapshot_stops_realtime_on_error(self):
        from collector import run_single_snapshot

        mgr = SettradeClientManager("app_id", "secret", "broker", "code", True)
        mgr.connect = MagicMock()
        mgr.subscribe_symbols = MagicMock()
        mgr.stop_all_realtime = MagicMock()
        mgr.market_data = MagicMock()

        with patch("collector.collect_and_save_snapshot", side_effect=RuntimeError("boom")), \
             patch("collector.pytime.sleep"):
            with self.assertRaises(RuntimeError):
                run_single_snapshot(mgr, "https://db.turso.io/v2/pipeline", "tok", "", "", 4, 5.0, force=True)

        mgr.stop_all_realtime.assert_called_once()


class TestMediumPriorityFixes(unittest.TestCase):
    """Tests for Phase 3 Medium-priority fixes (#7-#12)."""

    def test_extract_derivatives_data_preserves_zero_oi_and_bid_ask_vol(self):
        from collector import extract_derivatives_data, fetch_option_quote_task

        raw = {
            "bid": 0.0,
            "ask": 0.5,
            "bid_volume1": 12,
            "ask_volume1": 34,
            "last": 0.2,
            "total_volume": 100,
            "open_interest": 0,
        }
        fields = extract_derivatives_data(raw)
        self.assertIsNone(fields["bid"])
        self.assertEqual(fields["bid_vol"], 12.0)
        self.assertEqual(fields["ask_vol"], 34.0)
        self.assertEqual(fields["open_interest"], 0.0)

        fake_md = MagicMock()
        fake_md.get_quote_symbol.return_value = raw
        row = fetch_option_quote_task(fake_md, "S50Z26C950", "Z26", 950.0, "C", "2026-11-20 10:15:00")
        self.assertEqual(row["bid_vol"], 12.0)
        self.assertEqual(row["ask_vol"], 34.0)
        self.assertEqual(row["open_interest"], 0.0)

    def test_is_worker_already_active_skew_and_once_distinction(self):
        from collector import is_worker_already_active

        now_bkk = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 0, 0))

        # Single timestamp (--once) must NOT block --session
        once_res = [{"type": "ok", "response": {"result": {
            "cols": [{"name": "captured_at_bkk"}],
            "rows": [[{"type": "text", "value": "2026-11-20 09:59:30"}]],
        }}}]
        with patch("collector.query_turso_pipeline", return_value=once_res):
            self.assertFalse(is_worker_already_active("https://db.turso.io/v2/pipeline", "tok", now_bkk))

        # Two recent timestamps with slight negative clock skew (-10s) MUST block
        session_res = [{"type": "ok", "response": {"result": {
            "cols": [{"name": "captured_at_bkk"}],
            "rows": [
                [{"type": "text", "value": "2026-11-20 10:00:10"}],
                [{"type": "text", "value": "2026-11-20 09:59:55"}],
            ],
        }}}]
        with patch("collector.query_turso_pipeline", return_value=session_res):
            self.assertTrue(is_worker_already_active("https://db.turso.io/v2/pipeline", "tok", now_bkk))

    def test_check_holiday_early_exit_returns_false_on_api_outage(self):
        from collector import check_holiday_early_exit

        now_bkk = BANGKOK_TZ.localize(datetime(2026, 11, 20, 9, 55, 0))
        bad_md = MagicMock()
        bad_md.get_candlestick.side_effect = RuntimeError("Settrade 503")
        self.assertFalse(check_holiday_early_exit(bad_md, "Z26", now_bkk))

        good_md = MagicMock()
        good_md.get_candlestick.return_value = {"time": [int(now_bkk.timestamp())], "close": [920.0]}
        self.assertTrue(check_holiday_early_exit(good_md, "Z26", now_bkk))

    def test_schema_ddl_includes_tick_errors_and_logs_unexpected_errors(self):
        from collector import DDL_STATEMENTS, ensure_database_schema

        self.assertTrue(any("intraday_tick_errors" in ddl for ddl in DDL_STATEMENTS))

        with patch("collector.query_turso_pipeline", side_effect=RuntimeError("duplicate column name: bid_vol")):
            # Should not warn on duplicate column
            ensure_database_schema("https://db.turso.io/v2/pipeline", "tok")

        with patch("collector.query_turso_pipeline", side_effect=RuntimeError("HTTP 500 internal error")):
            with self.assertLogs("tfex_collector", level="WARNING") as logs:
                ensure_database_schema("https://db.turso.io/v2/pipeline", "tok")
            self.assertIn("HTTP 500 internal error", " ".join(logs.output))

    @patch("collector.save_cdc_batch_to_turso")
    def test_unparseable_option_symbol_skipped_consistently(self, mock_save):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        bad_opt = {
            "symbol": "S50Z26C_WEIRD",
            "bid": 10.0,
            "ask": 10.5,
            "last": 10.2,
            "captured_at_bkk": "2026-11-20 10:00:00",
        }
        mgr.coalesced_buffer["S50Z26C_WEIRD"] = dict(bad_opt)
        mgr.latest_market_state["S50Z26C_WEIRD"] = dict(bad_opt)

        mgr.flush_coalesced_buffer("https://db.turso.io/v2/pipeline", "tok")
        _, _, fut_rows, opt_rows = mock_save.call_args[0]
        self.assertEqual(len(fut_rows), 0)
        self.assertEqual(len(opt_rows), 0)

        fut_c, opt_c = mgr.capture_baseline_snapshot("https://db.turso.io/v2/pipeline", "tok", "10:00")
        self.assertEqual(fut_c, 0)
        self.assertEqual(opt_c, 0)


class TestLowPriorityFixes(unittest.TestCase):
    """Regression tests for Phase 4 low-priority hygiene & tfex-common alignment fixes."""

    def test_rows_from_result_uses_parse_result_without_silent_coercion(self):
        from collector import _rows_from_result

        ok_item = {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": "cnt"}, {"name": "price"}, {"name": "label"}],
                    "rows": [[
                        {"type": "integer", "value": "42"},
                        {"type": "float", "value": "915.25"},
                        {"type": "null"},
                    ]],
                }
            },
        }
        rows = _rows_from_result(ok_item)
        self.assertEqual(rows, [{"cnt": 42, "price": 915.25, "label": None}])

        bad_int_item = {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": "cnt"}],
                    "rows": [[{"type": "integer", "value": "not-an-int"}]],
                }
            },
        }
        with self.assertRaises(ValueError):
            _rows_from_result(bad_int_item)

    def test_run_clean_db_uses_execute_pipeline_with_close(self):
        from collector import run_clean_db

        pre_res = [
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "10"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "5"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "2"}]]}}},
        ]
        clean_res = [{"type": "ok"}] * 5 + [
            {"type": "ok", "response": {"result": {"cols": [{"name": "COUNT(*)"}], "rows": [[{"type": "integer", "value": "0"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "COUNT(*)"}], "rows": [[{"type": "integer", "value": "0"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "COUNT(*)"}], "rows": [[{"type": "integer", "value": "0"}]]}}},
        ]

        with patch("collector.execute_pipeline", side_effect=[pre_res, clean_res]) as mock_exec:
            with self.assertRaises(SystemExit) as cm:
                run_clean_db("https://db.turso.io/v2/pipeline", "tok")
            self.assertEqual(cm.exception.code, 0)

        self.assertEqual(mock_exec.call_count, 2)
        second_reqs = mock_exec.call_args_list[1].kwargs["requests_list"]
        self.assertEqual(second_reqs[-1], {"type": "close"})

    def test_send_critical_error_alert_sanitizes_and_escapes(self):
        import collector

        with patch.object(collector, "_last_critical_alert_time", 0.0), \
             patch("collector.send_telegram_message", return_value=True) as mock_send:
            ok = collector.send_critical_error_alert(
                "123:abc",
                "42",
                "Turso <Failure>",
                "ConnectionError https://api.telegram.org/bot123456:SECRET_TOKEN/sendMessage failed <bad>",
                cooldown_seconds=0,
            )
        self.assertTrue(ok)
        sent_text = mock_send.call_args[0][2]
        self.assertNotIn("SECRET_TOKEN", sent_text)
        self.assertNotIn("https://api.telegram.org", sent_text)
        self.assertIn("&lt;Failure&gt;", sent_text)
        self.assertIn("&lt;bad&gt;", sent_text)

    def test_build_turso_pipeline_payload_excludes_ddl_statements(self):
        payload = build_turso_pipeline_payload(
            spot_rows=[{"captured_at_bkk": "2026-11-20 10:00:00", "symbol": "SET50", "last": 990.0, "volume": 100.0, "value": 200.0}],
            futures_rows=[],
            options_rows=[],
        )
        reqs = payload["requests"]
        self.assertEqual(len(reqs), 4)
        self.assertEqual(reqs[0]["stmt"]["sql"], "BEGIN;")
        self.assertIn("INSERT INTO spot_snapshots", reqs[1]["stmt"]["sql"])
        self.assertIn("ON CONFLICT(symbol, captured_at_bkk)", reqs[1]["stmt"]["sql"])
        self.assertEqual(reqs[2]["stmt"]["sql"], "COMMIT;")
        self.assertEqual(reqs[3], {"type": "close"})
        for r in reqs:
            if r["type"] == "execute":
                sql_upper = r["stmt"]["sql"].upper()
                self.assertNotIn("CREATE TABLE", sql_upper)
                self.assertNotIn("CREATE INDEX", sql_upper)

    def test_ensure_ddl_statements_once_per_url_and_retries_on_failure(self):
        import collector

        collector._ensured_ddl_urls.clear()
        try:
            with patch("collector.query_turso_pipeline", side_effect=RuntimeError("boom")) as mock_q:
                with self.assertRaises(RuntimeError):
                    collector.ensure_ddl_statements("https://db.turso.io/v2/pipeline", "tok")
                self.assertEqual(mock_q.call_count, 1)
                self.assertNotIn("https://db.turso.io/v2/pipeline", collector._ensured_ddl_urls)

            with patch("collector.query_turso_pipeline", return_value=[]) as mock_q:
                collector.ensure_ddl_statements("https://db.turso.io/v2/pipeline", "tok")
                collector.ensure_ddl_statements("https://db.turso.io/v2/pipeline", "tok")
                self.assertEqual(mock_q.call_count, 1)
                reqs = mock_q.call_args[0][2]
                self.assertEqual(len(reqs), len(collector.DDL_STATEMENTS) + 1)
                self.assertEqual(reqs[-1], {"type": "close"})

                # Different URL still runs once
                collector.ensure_ddl_statements("https://other.turso.io/v2/pipeline", "tok")
                self.assertEqual(mock_q.call_count, 2)
        finally:
            collector._ensured_ddl_urls.clear()

    def test_ensure_ddl_statements_concurrent_calls_execute_once(self):
        import threading
        import time
        import collector

        collector._ensured_ddl_urls.clear()
        num_threads = 8
        start_barrier = threading.Barrier(num_threads)
        errors = []

        def slow_query(*args, **kwargs):
            time.sleep(0.02)
            return []

        def worker():
            try:
                start_barrier.wait(timeout=5)
                collector.ensure_ddl_statements("https://db.turso.io/v2/pipeline", "tok")
            except BaseException as exc:
                errors.append(exc)

        try:
            with patch("collector.query_turso_pipeline", side_effect=slow_query) as mock_q:
                threads = [threading.Thread(target=worker) for _ in range(num_threads)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=5)

            self.assertEqual(errors, [])
            self.assertEqual(mock_q.call_count, 1)
            self.assertIn("https://db.turso.io/v2/pipeline", collector._ensured_ddl_urls)
        finally:
            collector._ensured_ddl_urls.clear()

    def test_save_cdc_batch_to_turso_ensures_ddl_once_across_flushes(self):
        import collector

        collector._ensured_ddl_urls.clear()
        fut_row = {
            "captured_at_bkk": "2026-11-20 10:00:00",
            "symbol": "S50Z26",
            "bid": 990.0,
            "ask": 990.5,
            "bid_vol": 10.0,
            "ask_vol": 12.0,
            "last": 990.2,
            "volume": 50.0,
            "open_interest": 1000.0,
        }
        try:
            with patch("collector.query_turso_pipeline", return_value=[]) as mock_ddl, \
                 patch("collector.execute_turso_pipeline") as mock_exec:
                collector.save_cdc_batch_to_turso("https://db.turso.io/v2/pipeline", "tok", [fut_row], [])
                collector.save_cdc_batch_to_turso("https://db.turso.io/v2/pipeline", "tok", [fut_row], [])

            self.assertEqual(mock_ddl.call_count, 1)
            self.assertEqual(mock_exec.call_count, 2)
            for call in mock_exec.call_args_list:
                payload = call[0][2]
                self.assertEqual(len(payload["requests"]), 4)
                self.assertEqual(payload["requests"][0]["stmt"]["sql"], "BEGIN;")
                self.assertIn("INSERT INTO futures_snapshots", payload["requests"][1]["stmt"]["sql"])
                self.assertEqual(payload["requests"][2]["stmt"]["sql"], "COMMIT;")
        finally:
            collector._ensured_ddl_urls.clear()


class TestOptionsQuoteRefresh(unittest.TestCase):

    def _make_mgr_with_options(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.market_data = MagicMock()
        mgr.latest_market_state["S50Z26"] = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "bid_vol": 100.0,
            "ask_vol": 120.0,
            "last": 920.2,
            "volume": 5000.0,
            "open_interest": 100000.0,
            "captured_at_bkk": "2026-11-20 10:00:00",
        }
        mgr.latest_market_state["S50Z26C920"] = {
            "symbol": "S50Z26C920",
            "bid": 15.0,
            "ask": 15.5,
            "bid_vol": 25.0,
            "ask_vol": 30.0,
            "last": None,
            "volume": 0.0,
            "open_interest": None,
            "captured_at_bkk": "2026-11-20 10:00:00",
        }
        mgr.latest_market_state["S50Z26P920"] = {
            "symbol": "S50Z26P920",
            "bid": 14.0,
            "ask": 14.5,
            "bid_vol": 20.0,
            "ask_vol": 40.0,
            "last": None,
            "volume": 0.0,
            "open_interest": None,
            "captured_at_bkk": "2026-11-20 10:00:00",
        }
        return mgr

    def test_refresh_updates_last_volume_oi_and_preserves_bid_offer(self):
        mgr = self._make_mgr_with_options()
        quotes = {
            "S50Z26C920": {
                "bid": 14.8,
                "ask": 15.8,
                "last": 15.2,
                "total_volume": 42,
                "open_interest": 1250,
            },
            "S50Z26P920": {
                "last": 14.3,
                "total_volume": 18,
                "open_interest": 980,
            },
        }
        mgr.market_data.get_quote_symbol.side_effect = lambda sym: quotes.get(sym)

        res = mgr.refresh_options_quotes(max_workers=2, max_rps=100.0)
        self.assertEqual(res["queried"], 2)
        self.assertEqual(res["updated"], 2)
        self.assertEqual(res["buffered"], 2)
        self.assertEqual(res["errors"], 0)

        # Futures symbol must not be queried by options refresh
        queried_syms = {c[0][0] for c in mgr.market_data.get_quote_symbol.call_args_list}
        self.assertEqual(queried_syms, {"S50Z26C920", "S50Z26P920"})

        call_state = mgr.latest_market_state["S50Z26C920"]
        # Live streaming Bid/Offer must remain untouched
        self.assertEqual(call_state["bid"], 15.0)
        self.assertEqual(call_state["ask"], 15.5)
        self.assertEqual(call_state["bid_vol"], 25.0)
        self.assertEqual(call_state["ask_vol"], 30.0)
        # REST fields updated with REAL/float-compatible types
        self.assertIsInstance(call_state["last"], float)
        self.assertIsInstance(call_state["volume"], float)
        self.assertIsInstance(call_state["open_interest"], float)
        self.assertEqual(call_state["last"], 15.2)
        self.assertEqual(call_state["volume"], 42.0)
        self.assertEqual(call_state["open_interest"], 1250.0)

        self.assertIn("S50Z26C920", mgr.coalesced_buffer)
        self.assertIn("S50Z26P920", mgr.coalesced_buffer)

    def test_refresh_skips_coalesced_buffer_when_unchanged(self):
        mgr = self._make_mgr_with_options()
        quotes = {
            "S50Z26C920": {"last": 15.2, "total_volume": 42, "open_interest": 1250},
            "S50Z26P920": {"last": 14.3, "total_volume": 18, "open_interest": 980},
        }
        mgr.market_data.get_quote_symbol.side_effect = lambda sym: quotes.get(sym)

        res1 = mgr.refresh_options_quotes(max_workers=2, max_rps=100.0)
        self.assertEqual(res1["buffered"], 2)

        # Simulate flush completing
        for sym in ("S50Z26C920", "S50Z26P920"):
            mgr.last_persisted_state[sym] = dict(mgr.coalesced_buffer.pop(sym))
        changed_before = mgr.cdc_stats["changed"]

        # Second refresh with identical values must NOT enqueue into coalesced_buffer
        res2 = mgr.refresh_options_quotes(max_workers=2, max_rps=100.0)
        self.assertEqual(res2["queried"], 2)
        self.assertEqual(res2["updated"], 0)
        self.assertEqual(res2["buffered"], 0)
        self.assertEqual(len(mgr.coalesced_buffer), 0)
        self.assertEqual(mgr.cdc_stats["changed"], changed_before)

        # OI-only change is now tracked by is_tick_changed() and buffered for persistence
        quotes["S50Z26C920"] = {"last": 15.2, "total_volume": 42, "open_interest": 1300}
        res3 = mgr.refresh_options_quotes(max_workers=2, max_rps=100.0)
        self.assertEqual(res3["updated"], 1)
        self.assertEqual(res3["buffered"], 1)
        self.assertIn("S50Z26C920", mgr.coalesced_buffer)
        self.assertEqual(mgr.latest_market_state["S50Z26C920"]["open_interest"], 1300.0)

    def test_refresh_handles_api_errors_and_none_safely(self):
        from settrade_v2.errors import SettradeError

        mgr = self._make_mgr_with_options()

        def fake_quote(sym):
            if sym == "S50Z26C920":
                raise TimeoutError("gateway timeout")
            if sym == "S50Z26P920":
                raise SettradeError("404", "symbol not found", 404)
            return None

        mgr.market_data.get_quote_symbol.side_effect = fake_quote
        res = mgr.refresh_options_quotes(max_workers=2, max_rps=100.0)

        self.assertEqual(res["queried"], 2)
        self.assertEqual(res["updated"], 0)
        self.assertEqual(res["buffered"], 0)
        self.assertEqual(res["errors"], 1)
        # Existing Bid/Offer state must remain intact
        self.assertEqual(mgr.latest_market_state["S50Z26C920"]["bid"], 15.0)
        self.assertEqual(mgr.latest_market_state["S50Z26P920"]["ask"], 14.5)

        # None response is also handled cleanly without error
        mgr.market_data.get_quote_symbol.side_effect = lambda sym: None
        res_none = mgr.refresh_options_quotes(max_workers=2, max_rps=100.0)
        self.assertEqual(res_none["errors"], 0)
        self.assertEqual(res_none["buffered"], 0)


class TestAuditHardeningFixes(unittest.TestCase):
    """Adversarial & unit tests for F1-F13 audit hardening."""

    def test_f2_patched_request_injects_default_timeout(self):
        import collector

        fake_sess = MagicMock()
        with patch("collector._http_session", return_value=fake_sess):
            collector._patched_request("GET", "https://example.com")
        fake_sess.request.assert_called_once_with(
            method="GET", url="https://example.com", timeout=(5.0, 15.0)
        )

    def test_f1_execute_turso_pipeline_disables_read_timeout_retry(self):
        import collector

        with patch("collector.execute_pipeline") as mock_ep:
            collector.execute_turso_pipeline("https://db.turso.io/v2/pipeline", "tok", {"requests": [{"type": "close"}]})
        mock_ep.assert_called_once()
        self.assertIs(mock_ep.call_args.kwargs.get("retry_on_read_timeout"), False)

    def test_f1_ensure_unique_snapshot_indexes_deduplicates_missing_indexes(self):
        import collector

        collector._ensured_unique_urls.clear()
        collector._ensured_ddl_urls.add("https://db.turso.io/v2/pipeline")
        try:
            empty_res = [
                {"type": "ok", "response": {"result": {"cols": [{"name": "name"}], "rows": []}}}
                for _ in range(3)
            ]
            ok_dedup = [{"type": "ok", "response": {"result": {"cols": [], "rows": [], "affected_row_count": 0}}}]
            with patch("collector.query_turso_pipeline", return_value=empty_res), \
                 patch("collector.execute_pipeline", return_value=ok_dedup) as mock_ep:
                collector.ensure_unique_snapshot_indexes("https://db.turso.io/v2/pipeline", "tok")
            # 3 tables * (1 chunked dedup + 1 separate CREATE UNIQUE INDEX) = 6 calls
            self.assertEqual(mock_ep.call_count, 6)
            sqls = [
                r["stmt"]["sql"]
                for c in mock_ep.call_args_list
                for r in c.kwargs["requests_list"]
                if r["type"] == "execute"
            ]
            self.assertTrue(any("DELETE FROM spot_snapshots" in s and "LIMIT 5000" in s for s in sqls))
            self.assertTrue(any("CREATE UNIQUE INDEX IF NOT EXISTS uidx_options_snapshots_sym_captured" in s for s in sqls))
            self.assertTrue(all(c.kwargs.get("retry_on_read_timeout") is False for c in mock_ep.call_args_list))
        finally:
            collector._ensured_unique_urls.clear()
            collector._ensured_ddl_urls.discard("https://db.turso.io/v2/pipeline")

    def test_f3_baseline_copies_last_persisted_and_filters_stale_ticks(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        now_epoch = time.time()
        mgr.latest_market_state["S50Z26"] = {
            "symbol": "S50Z26",
            "bid": 920.0,
            "ask": 920.5,
            "last": 920.2,
            "volume": 100.0,
            "updated_at": now_epoch,
        }
        mgr.latest_market_state["S50Z26C950"] = {
            "symbol": "S50Z26C950",
            "bid": 10.0,
            "ask": 10.5,
            "last": 10.2,
            "volume": 5.0,
            "updated_at": now_epoch - 3600.0,  # stale (> 1800s)
        }
        with patch("collector.save_cdc_batch_to_turso") as mock_save:
            f_c, o_c = mgr.capture_baseline_snapshot("https://db/v2/pipeline", "tok", "TEST_CP")
        self.assertEqual((f_c, o_c), (1, 0))
        mock_save.assert_called_once()
        self.assertIsNot(mgr.last_persisted_state["S50Z26"], mgr.latest_market_state["S50Z26"])

    def test_f4_refresh_options_quotes_never_regresses_timestamp(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.market_data = MagicMock()
        mgr.market_data.get_quote_symbol.return_value = {"last": 16.0, "total_volume": 50, "open_interest": 100}
        mgr.latest_market_state["S50Z26C920"] = {
            "symbol": "S50Z26C920",
            "bid": 15.0,
            "ask": 15.5,
            "bid_vol": 10.0,
            "ask_vol": 10.0,
            "last": 15.0,
            "volume": 40.0,
            "open_interest": 90.0,
            "captured_at_bkk": "2099-01-01 10:00:05",
        }
        res = mgr.refresh_options_quotes(max_workers=1, max_rps=100.0)
        self.assertEqual(res["buffered"], 1)
        self.assertEqual(mgr.latest_market_state["S50Z26C920"]["captured_at_bkk"], "2099-01-01 10:00:05")

    def test_f5_call_with_retry_handles_503_401_and_settrade_error(self):
        from settrade_v2.errors import SettradeError

        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.handle_auth_failure = MagicMock()

        calls = {"n": 0}
        def flaky():
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("HTTP 503 Service Unavailable")
            if calls["n"] == 2:
                raise RuntimeError("401 Unauthorized")
            return {"ok": True}

        with patch("collector.pytime.sleep"):
            out = mgr.call_with_retry(flaky, max_attempts=3)
        self.assertEqual(out, {"ok": True})
        mgr.handle_auth_failure.assert_called_once()

        # SettradeError must never be retried
        err_fn = MagicMock(side_effect=SettradeError("404", "not found", 404))
        with self.assertRaises(SettradeError):
            mgr.call_with_retry(err_fn, max_attempts=3)
        self.assertEqual(err_fn.call_count, 1)

    def test_f5_collect_and_save_snapshot_spot_fallback_and_partial_chain_failure(self):
        import collector

        md = MagicMock()
        # SET50 quote returns empty {} -> must fall back to candlestick
        md.get_quote_symbol.side_effect = lambda sym: {} if sym == "SET50" else TimeoutError("Settrade hang")
        md.get_candlestick.return_value = {"close": [925.5], "volume": [1000.0], "value": [2000.0]}

        now_bkk = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 0, 0))
        with patch("collector.record_intraday_tick_error") as mock_err:
            with self.assertRaises(RuntimeError):
                collector.collect_and_save_snapshot(
                    market_data=md,
                    turso_pipeline_url="https://db/v2/pipeline",
                    turso_token="tok",
                    workers=4,
                    max_rps=1000.0,
                    timestamp_bkk_str="2026-11-20 10:00:00",
                    now_bkk=now_bkk,
                    front_opt_series="Z26",
                    next_opt_series="H27",
                    futures_candidates=["Z26"],
                )
        md.get_candlestick.assert_called_once()
        mock_err.assert_called_once()
        self.assertEqual(mock_err.call_args[0][5], "OPTION_CHAIN_PARTIAL_ERROR")

    def test_f8_f9_nan_inf_crossed_and_mid_price_guards(self):
        import collector

        self.assertIsNone(collector.safe_float("nan"))
        self.assertIsNone(collector.safe_float("inf"))
        self.assertIsNone(collector.safe_float("-inf"))
        self.assertEqual(collector.safe_float("920.5"), 920.5)

        # Crossed bid > ask cleared to None, missing volume preserved as None
        fields = collector.extract_derivatives_data({"bid": 930.0, "ask": 920.0, "last": 925.0})
        self.assertIsNone(fields["bid"])
        self.assertIsNone(fields["ask"])
        self.assertIsNone(fields["volume"])

        # Identical NaN/inf ticks must dedup in on_bid_offer
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        with patch("collector.datetime") as mock_dt:
            mock_dt.now.return_value = BANGKOK_TZ.localize(datetime(2026, 11, 20, 10, 15, 0))
            mock_dt.strftime = datetime.strftime
            tick = {
                "is_success": True,
                "data": {"symbol": "S50Z26", "bid_price1": "inf", "bid_volume1": "nan", "last": 920.0},
            }
            mgr.on_bid_offer(tick)
            mgr.on_bid_offer(tick)
        self.assertEqual(mgr.cdc_stats["changed"], 1)
        self.assertEqual(mgr.cdc_stats["deduped"], 1)

        # query_turso_intraday_stats must NOT compute mid-price from bid=0.0
        def _ok(cols, rows):
            return {
                "type": "ok",
                "response": {
                    "result": {
                        "cols": [{"name": c} for c in cols],
                        "rows": [[{"type": "null"} if v is None else {"type": "text" if isinstance(v, str) else "float", "value": str(v)} for v in r] for r in rows],
                    }
                },
            }

        fut_cols = ["symbol", "last", "bid", "ask", "volume", "open_interest", "captured_at_bkk"]
        fake_res = [
            _ok(["spot_count", "min_ts", "max_ts"], [[1, "2026-11-20 09:45:00", "2026-11-20 09:45:00"]]),
            _ok(["last", "volume", "value", "captured_at_bkk"], [[920.0, 10.0, 20.0, "2026-11-20 09:45:00"]]),
            _ok(["fut_count"], [[1]]),
            _ok(fut_cols, []),
            _ok(["opt_count"], [[0]]),
            _ok(["morning_bars", "min_morning", "max_morning"], [[1, "2026-11-20 09:45:00", "2026-11-20 09:45:00"]]),
            _ok(["afternoon_bars", "min_afternoon", "max_afternoon"], [[0, None, None]]),
            _ok(["page_count"], [[10]]),
            _ok(["page_size"], [[4096]]),
            _ok(["err_count"], [[0]]),
            _ok(["open_interest"], []),
            _ok(fut_cols, [["S50Z26", None, 0.0, 920.0, 0.0, 100.0, "2026-11-20 09:45:00"]]),
        ]
        with patch("collector.query_turso_pipeline", return_value=fake_res):
            stats = collector.query_turso_intraday_stats("https://db/v2/pipeline", "tok", "2026-11-20")
        self.assertIsNone(stats["fut_last"])

    def test_f13_afternoon_holiday_exit_and_force_session_ws_ticks(self):
        import collector

        # Afternoon closure at 13:55 when only morning 12:29 candle exists -> exit 3
        now_pm = BANGKOK_TZ.localize(datetime(2026, 11, 20, 13, 55, 0))
        am_candle_ts = int(BANGKOK_TZ.localize(datetime(2026, 11, 20, 12, 29, 0)).timestamp())
        md = MagicMock()
        md.get_candlestick.return_value = {"time": [am_candle_ts], "close": [920.0]}
        with self.assertRaises(SystemExit) as cm:
            collector.check_holiday_early_exit(md, "Z26", now_pm)
        self.assertEqual(cm.exception.code, 3)

        # force_session=True allows on_bid_offer outside market hours
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.force_session = True
        with patch("collector.datetime") as mock_dt:
            mock_dt.now.return_value = BANGKOK_TZ.localize(datetime(2026, 11, 20, 20, 0, 0))
            mock_dt.strftime = datetime.strftime
            mgr.on_bid_offer({"is_success": True, "data": {"symbol": "S50Z26", "last": 920.0}})
        self.assertEqual(len(mgr.coalesced_buffer), 1)


class TestQuotaOptimizationFixes(unittest.TestCase):

    def test_ensure_unique_snapshot_indexes_skips_when_sqlite_autoindex_present(self):
        import collector

        def _ok(cols, rows):
            return {
                "type": "ok",
                "response": {
                    "result": {
                        "cols": [{"name": c} for c in cols],
                        "rows": [
                            [{"type": "integer" if isinstance(v, int) else "text", "value": str(v)} for v in r]
                            for r in rows
                        ],
                    }
                },
            }

        collector._ensured_unique_urls.clear()
        collector._ensured_ddl_urls.add("https://db.turso.io/v2/pipeline")
        try:
            idx_list_res = [
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "sqlite_autoindex_spot_snapshots_1", 1, "u", 0],
                    [1, "idx_spot_snapshots_sym_captured", 0, "c", 0],
                ]),
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "sqlite_autoindex_futures_snapshots_1", 1, "u", 0],
                    [1, "uidx_futures_snapshots_sym_captured", 1, "c", 0],
                ]),
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "sqlite_autoindex_options_snapshots_1", 1, "u", 0],
                ]),
            ]
            idx_info_res = [
                _ok(["seqno", "cid", "name"], [[0, 2, "symbol"], [1, 1, "captured_at_bkk"]])
                for _ in range(4)
            ]
            with patch("collector.query_turso_pipeline", side_effect=[idx_list_res, idx_info_res]), \
                 patch("collector.execute_pipeline") as mock_ep:
                collector.ensure_unique_snapshot_indexes("https://db.turso.io/v2/pipeline", "tok")

            # Only 1 drop-redundant-indexes pipeline; NO DELETE and NO CREATE UNIQUE INDEX
            self.assertEqual(mock_ep.call_count, 1)
            drop_sqls = [r["stmt"]["sql"] for r in mock_ep.call_args.kwargs["requests_list"] if r["type"] == "execute"]
            self.assertIn("DROP INDEX IF EXISTS idx_spot_snapshots_sym_captured;", drop_sqls)
            self.assertIn("DROP INDEX IF EXISTS uidx_futures_snapshots_sym_captured;", drop_sqls)
            self.assertFalse(any("sqlite_autoindex" in s for s in drop_sqls))
            self.assertFalse(any("DELETE" in s or "CREATE UNIQUE INDEX" in s for s in drop_sqls))
        finally:
            collector._ensured_unique_urls.clear()
            collector._ensured_ddl_urls.discard("https://db.turso.io/v2/pipeline")

    def test_depth_only_tick_debounced_while_price_change_flushes_immediately(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.force_session = True
        mgr.depth_debounce_seconds = 15.0

        with patch("collector.pytime.time", side_effect=[1000.0, 1004.0, 1006.0, 1020.0]):
            # 1. Initial tick -> buffered
            mgr.on_bid_offer({"is_success": True, "data": {
                "symbol": "S50Z26", "bid_price1": 920.0, "ask_price1": 920.5,
                "bid_volume1": 100, "ask_volume1": 150, "last": 920.2, "total_volume": 500,
            }})
            self.assertEqual(mgr.cdc_stats["changed"], 1)
            mgr.last_persisted_state["S50Z26"] = dict(mgr.coalesced_buffer.pop("S50Z26"))
            mgr.last_depth_flush_at["S50Z26"] = 1000.0

            # 2. Depth-only change at +4s (< 15s) -> debounced
            mgr.on_bid_offer({"is_success": True, "data": {
                "symbol": "S50Z26", "bid_price1": 920.0, "ask_price1": 920.5,
                "bid_volume1": 110, "ask_volume1": 150, "last": 920.2, "total_volume": 500,
            }})
            self.assertEqual(mgr.cdc_stats["changed"], 1)
            self.assertEqual(mgr.cdc_stats["deduped"], 1)
            self.assertNotIn("S50Z26", mgr.coalesced_buffer)

            # 3. Price change at +6s -> flushed immediately
            mgr.on_bid_offer({"is_success": True, "data": {
                "symbol": "S50Z26", "bid_price1": 920.1, "ask_price1": 920.5,
                "bid_volume1": 110, "ask_volume1": 150, "last": 920.2, "total_volume": 500,
            }})
            self.assertEqual(mgr.cdc_stats["changed"], 2)
            self.assertIn("S50Z26", mgr.coalesced_buffer)
            mgr.last_persisted_state["S50Z26"] = dict(mgr.coalesced_buffer.pop("S50Z26"))

            # 4. Depth-only change at +20s (>= 15s) -> buffered
            mgr.on_bid_offer({"is_success": True, "data": {
                "symbol": "S50Z26", "bid_price1": 920.1, "ask_price1": 920.5,
                "bid_volume1": 200, "ask_volume1": 150, "last": 920.2, "total_volume": 500,
            }})
            self.assertEqual(mgr.cdc_stats["changed"], 3)
            self.assertIn("S50Z26", mgr.coalesced_buffer)

    def test_on_conflict_where_guard_skips_identical_row_rewrite(self):
        import sqlite3
        from collector import DDL_STATEMENTS, build_turso_pipeline_payload

        conn = sqlite3.connect(":memory:")
        for stmt in DDL_STATEMENTS:
            conn.execute(stmt)

        def _exec_payload(payload):
            for req in payload["requests"]:
                if req["type"] != "execute":
                    continue
                sql = req["stmt"]["sql"]
                if sql in ("BEGIN;", "COMMIT;"):
                    continue
                args = [
                    None if a["type"] == "null" else (float(a["value"]) if a["type"] == "float" else int(a["value"]) if a["type"] == "integer" else a["value"])
                    for a in req["stmt"]["args"]
                ]
                conn.execute(sql, args)

        opt_row = {
            "captured_at_bkk": "2026-11-20 10:00:00",
            "symbol": "S50Z26C950",
            "series": "Z26",
            "strike": 950.0,
            "option_type": "C",
            "bid": 10.0,
            "ask": 10.5,
            "bid_vol": 20.0,
            "ask_vol": 30.0,
            "last": 10.2,
            "volume": 50.0,
            "open_interest": 100.0,
        }
        _exec_payload(build_turso_pipeline_payload([], [], [opt_row]))
        self.assertEqual(conn.total_changes, 1)

        # Identical row -> WHERE guard prevents rewrite (total_changes stays 1)
        _exec_payload(build_turso_pipeline_payload([], [], [opt_row]))
        self.assertEqual(conn.total_changes, 1)

        # Null-coalescing row -> COALESCE(NULL, existing) == existing -> total_changes stays 1
        partial_row = dict(opt_row, bid=None, ask=None, open_interest=None)
        _exec_payload(build_turso_pipeline_payload([], [], [partial_row]))
        self.assertEqual(conn.total_changes, 1)

        # Changed value -> updates row (total_changes becomes 2)
        changed_row = dict(opt_row, last=11.0)
        _exec_payload(build_turso_pipeline_payload([], [], [changed_row]))
        self.assertEqual(conn.total_changes, 2)

    def test_prune_old_intraday_snapshots_retention_and_no_double_read(self):
        import collector

        now_bkk = BANGKOK_TZ.localize(datetime(2026, 11, 20, 9, 40, 0))
        ok_res = [{"type": "ok", "response": {"result": {"cols": [], "rows": [], "affected_row_count": 123}}}]
        with patch("collector.execute_pipeline", return_value=ok_res) as mock_ep:
            deleted = collector.prune_old_intraday_snapshots(
                "https://db.turso.io/v2/pipeline",
                "tok",
                now_bkk=now_bkk,
                require_verified_manifest=False,
            )

        self.assertEqual(deleted, 369)
        self.assertEqual(mock_ep.call_count, 3)
        cutoffs = {}
        for c in mock_ep.call_args_list:
            reqs = c.kwargs["requests_list"]
            # Only DELETE + close (no double-read SELECT COUNT(*))
            self.assertEqual(len(reqs), 2)
            self.assertEqual(reqs[1], {"type": "close"})
            sql = reqs[0]["stmt"]["sql"]
            self.assertTrue(sql.startswith("DELETE FROM "))
            tbl = sql.split()[2]
            cutoffs[tbl] = reqs[0]["stmt"]["args"][0]["value"]
            self.assertIs(c.kwargs.get("retry_on_read_timeout"), False)

        # 14 days for options_snapshots, 90 days for futures_snapshots and spot_snapshots
        self.assertEqual(cutoffs["options_snapshots"], "2026-11-06 00:00:00")
        self.assertEqual(cutoffs["futures_snapshots"], "2026-08-22 00:00:00")
        self.assertEqual(cutoffs["spot_snapshots"], "2026-08-22 00:00:00")

    def test_query_turso_intraday_stats_avoids_full_day_count(self):
        import sqlite3
        from collector import DDL_STATEMENTS, query_turso_intraday_stats

        with patch("collector.query_turso_pipeline", return_value=[]) as mock_q:
            query_turso_intraday_stats("https://db.turso.io/v2/pipeline", "tok", "2026-11-20")

        stmts = [r["stmt"] for r in mock_q.call_args[0][2] if r["type"] == "execute"]
        fut_sql = stmts[2]["sql"]
        opt_sql = stmts[4]["sql"]
        self.assertNotIn("COUNT(*)", fut_sql.upper())
        self.assertNotIn("COUNT(*)", opt_sql.upper())
        self.assertIn("LIMIT 1", fut_sql.upper())
        self.assertIn("LIMIT 1", opt_sql.upper())

        conn = sqlite3.connect(":memory:")
        for stmt in DDL_STATEMENTS:
            conn.execute(stmt)
        plan_fut = " ".join(str(r) for r in conn.execute(f"EXPLAIN QUERY PLAN {fut_sql}", ("2026-11-20", "2026-11-21", "2026-11-20", "2026-11-21")).fetchall())
        plan_opt = " ".join(str(r) for r in conn.execute(f"EXPLAIN QUERY PLAN {opt_sql}", ("2026-11-20", "2026-11-21", "2026-11-20", "2026-11-21")).fetchall())
        self.assertIn("idx_futures_snapshots_captured", plan_fut)
        self.assertIn("idx_options_snapshots_captured", plan_opt)

    def test_r2_mutating_pipelines_disable_read_timeout_retry(self):
        import collector

        with patch("collector.execute_pipeline", return_value=[{"type": "ok"}]) as mock_ep:
            collector.record_intraday_tick_error("https://db.turso.io/v2/pipeline", "tok", "2026-11-20", "2026-11-20 10:00:00", "MORNING", "Err", "msg")
            collector.record_telegram_notification("https://db.turso.io/v2/pipeline", "tok", "2026-11-20", "MORNING_OPEN", "2026-11-20 10:00:00")

        self.assertEqual(mock_ep.call_count, 2)
        for c in mock_ep.call_args_list:
            self.assertIs(c.kwargs.get("retry_on_read_timeout"), False)

        pre_res = [
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "1"}]]}}}
            for _ in range(3)
        ]
        clean_res = [{"type": "ok"}] * 5 + [
            {"type": "ok", "response": {"result": {"cols": [{"name": "COUNT(*)"}], "rows": [[{"type": "integer", "value": "0"}]]}}}
            for _ in range(3)
        ]
        with patch("collector.execute_pipeline", side_effect=[pre_res, clean_res]) as mock_clean:
            with self.assertRaises(SystemExit):
                collector.run_clean_db("https://db.turso.io/v2/pipeline", "tok")
        self.assertIs(mock_clean.call_args_list[1].kwargs.get("retry_on_read_timeout"), False)

    def test_qta05_refresh_options_quotes_does_not_bypass_depth_debounce(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        mgr.market_data = MagicMock()
        # last_persisted_state has older depth; latest_market_state has a debounced depth-only update
        mgr.last_persisted_state["S50Z26C920"] = {
            "symbol": "S50Z26C920",
            "bid": 15.0, "ask": 15.5, "bid_vol": 10.0, "ask_vol": 10.0,
            "last": 15.2, "volume": 40.0, "open_interest": 100.0,
            "captured_at_bkk": "2026-11-20 10:00:00",
        }
        mgr.latest_market_state["S50Z26C920"] = {
            "symbol": "S50Z26C920",
            "bid": 15.0, "ask": 15.5, "bid_vol": 25.0, "ask_vol": 30.0,
            "last": 15.2, "volume": 40.0, "open_interest": 100.0,
            "captured_at_bkk": "2026-11-20 10:00:04",
        }

        # REST returns identical last/volume/OI -> must NOT bypass depth debounce
        mgr.market_data.get_quote_symbol.return_value = {
            "last": 15.2, "total_volume": 40, "open_interest": 100
        }
        res_same = mgr.refresh_options_quotes(max_workers=1, max_rps=100.0)
        self.assertEqual(res_same["buffered"], 0)
        self.assertNotIn("S50Z26C920", mgr.coalesced_buffer)

        # REST returns changed last -> MUST buffer immediately
        mgr.market_data.get_quote_symbol.return_value = {
            "last": 15.5, "total_volume": 41, "open_interest": 100
        }
        res_changed = mgr.refresh_options_quotes(max_workers=1, max_rps=100.0)
        self.assertEqual(res_changed["buffered"], 1)
        self.assertIn("S50Z26C920", mgr.coalesced_buffer)

    def test_qta06_workflow_has_concurrency_guard(self):
        import os

        wf_path = os.path.join(os.path.dirname(__file__), ".github", "workflows", "collect_tfex.yml")
        with open(wf_path, "r", encoding="utf-8") as fh:
            content = fh.read()
        self.assertIn("concurrency:", content)
        self.assertIn("group: collect-tfex-intraday", content)
        self.assertIn("cancel-in-progress: false", content)

    def test_qta07_ddl_omits_autoincrement_and_generates_monotonic_ids(self):
        import sqlite3
        from collector import DDL_STATEMENTS

        for stmt in DDL_STATEMENTS:
            self.assertNotIn("AUTOINCREMENT", stmt.upper())

        conn = sqlite3.connect(":memory:")
        for stmt in DDL_STATEMENTS:
            conn.execute(stmt)

        # sqlite_sequence should not exist when AUTOINCREMENT is omitted
        seq_tables = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
        ).fetchall()
        self.assertEqual(seq_tables, [])

        conn.execute(
            "INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES (?, ?, ?)",
            ("2026-11-20 10:00:00", "S50Z26", 920.0),
        )
        conn.execute(
            "INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES (?, ?, ?)",
            ("2026-11-20 10:01:00", "S50Z26", 920.5),
        )
        ids = [r[0] for r in conn.execute("SELECT id FROM futures_snapshots ORDER BY id ASC").fetchall()]
        self.assertEqual(ids, [1, 2])

    def test_qta08_pipeline_payload_chunking_bounds_batch_size(self):
        import collector

        fut_rows = [
            {
                "captured_at_bkk": "2026-11-20 10:00:00",
                "symbol": f"S50Z2{i}",
                "bid": 920.0, "ask": 920.5, "bid_vol": 10.0, "ask_vol": 10.0,
                "last": 920.2, "volume": 100.0, "open_interest": 500.0,
            }
            for i in range(5)
        ]
        opt_rows = [
            {
                "captured_at_bkk": "2026-11-20 10:00:00",
                "symbol": f"S50Z26C{700 + i * 5}",
                "series": "Z26",
                "strike": float(700 + i * 5),
                "option_type": "C",
                "bid": 10.0, "ask": 10.5, "bid_vol": 5.0, "ask_vol": 5.0,
                "last": 10.2, "volume": 20.0, "open_interest": 50.0,
            }
            for i in range(250)
        ]

        with patch("collector.ensure_ddl_statements"), \
             patch("collector.execute_turso_pipeline") as mock_exec:
            collector.save_cdc_batch_to_turso(
                "https://db.turso.io/v2/pipeline", "tok", fut_rows, opt_rows
            )

        self.assertEqual(mock_exec.call_count, 3)
        insert_counts = []
        for call in mock_exec.call_args_list:
            reqs = call.args[2]["requests"]
            self.assertEqual(reqs[0]["stmt"]["sql"], "BEGIN;")
            self.assertEqual(reqs[-2]["stmt"]["sql"], "COMMIT;")
            self.assertEqual(reqs[-1], {"type": "close"})
            insert_counts.append(len(reqs) - 3)
        self.assertEqual(insert_counts, [100, 100, 55])

    def test_qta08_baseline_bounds_heartbeat_writes_and_updates_last_depth_flush_at(self):
        mgr = SettradeClientManager("app_id", "secret", "broker", "code", False)
        now_epoch = 10000.0

        # 1. Unchanged & recently persisted (60s ago) -> skipped on heartbeat, written on session checkpoint
        fut_state = {
            "symbol": "S50Z26", "bid": 920.0, "ask": 920.5, "bid_vol": 10.0, "ask_vol": 10.0,
            "last": 920.2, "volume": 100.0, "open_interest": 500.0, "updated_at": now_epoch - 60.0,
        }
        mgr.latest_market_state["S50Z26"] = dict(fut_state)
        mgr.last_persisted_state["S50Z26"] = dict(fut_state)

        # 2. Depth-changed since last_persisted_state -> written on heartbeat
        opt_changed = {
            "symbol": "S50Z26C920", "bid": 15.0, "ask": 15.5, "bid_vol": 25.0, "ask_vol": 10.0,
            "last": 15.2, "volume": 40.0, "open_interest": 100.0, "updated_at": now_epoch - 10.0,
        }
        mgr.latest_market_state["S50Z26C920"] = dict(opt_changed)
        mgr.last_persisted_state["S50Z26C920"] = dict(opt_changed, bid_vol=10.0, updated_at=now_epoch - 60.0)

        # 3. Unchanged tick values, but last_persisted_state is stale (>= 1800s ago) -> written on heartbeat
        opt_stale_persist = {
            "symbol": "S50Z26P920", "bid": 14.0, "ask": 14.5, "bid_vol": 5.0, "ask_vol": 5.0,
            "last": 14.2, "volume": 10.0, "open_interest": 80.0, "updated_at": now_epoch - 100.0,
        }
        mgr.latest_market_state["S50Z26P920"] = dict(opt_stale_persist)
        mgr.last_persisted_state["S50Z26P920"] = dict(opt_stale_persist, updated_at=now_epoch - 2000.0)

        with patch("collector.pytime.time", return_value=now_epoch), \
             patch("collector.save_cdc_batch_to_turso") as mock_save:
            f_c, o_c = mgr.capture_baseline_snapshot(
                "https://db.turso.io/v2/pipeline", "tok", "10:15_HEARTBEAT_30M"
            )
            self.assertEqual((f_c, o_c), (0, 2))
            mock_save.assert_called_once()
            self.assertEqual(mgr.last_depth_flush_at["S50Z26C920"], now_epoch)
            self.assertEqual(mgr.last_depth_flush_at["S50Z26P920"], now_epoch)
            self.assertNotIn("S50Z26", mgr.last_depth_flush_at)

            # Session checkpoint writes all fresh symbols unconditionally and updates last_depth_flush_at
            f_c2, o_c2 = mgr.capture_baseline_snapshot(
                "https://db.turso.io/v2/pipeline", "tok", "12:30_MIDDAY_CLOSE"
            )
            self.assertEqual((f_c2, o_c2), (1, 2))
            self.assertEqual(mgr.last_depth_flush_at["S50Z26"], now_epoch)

    def test_autoincrement_removal_upgrade_and_id_range_estimate_fresh_and_legacy(self):
        import sqlite3
        import collector

        # Capture the exact SQL used by query_turso_intraday_stats for fut_count and opt_count
        with patch("collector.query_turso_pipeline", return_value=[]) as mock_q:
            collector.query_turso_intraday_stats("https://db.turso.io/v2/pipeline", "tok", "2026-11-20")
        stmts = [r["stmt"] for r in mock_q.call_args[0][2] if r["type"] == "execute"]
        fut_sql = stmts[2]["sql"]
        opt_sql = stmts[4]["sql"]
        day_args = ("2026-11-20", "2026-11-21", "2026-11-20", "2026-11-21")

        # 1. Fresh tables (no AUTOINCREMENT): monotonic IDs across pruning, exact counts, and non-negative clamp
        fresh = sqlite3.connect(":memory:")
        for stmt in collector.DDL_STATEMENTS:
            fresh.execute(stmt)
        self.assertEqual(
            fresh.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'").fetchall(),
            [],
        )
        # Insert previous-day rows, prune them, then insert today's rows
        fresh.execute("INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES ('2026-08-01 10:00:00', 'S50Z26', 900.0)")
        fresh.execute("INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES ('2026-11-19 16:00:00', 'S50Z26', 910.0)")
        fresh.execute("DELETE FROM futures_snapshots WHERE captured_at_bkk < '2026-08-22 00:00:00'")
        for ts, px in [("2026-11-20 09:45:00", 920.0), ("2026-11-20 09:46:00", 921.0), ("2026-11-20 09:47:00", 922.0)]:
            fresh.execute("INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES (?, 'S50Z26', ?)", (ts, px))
        self.assertEqual(fresh.execute(fut_sql, day_args).fetchone()[0], 3)

        # Out-of-order earlier timestamp backfill on the same day must never yield <= 0
        fresh.execute("INSERT INTO options_snapshots (captured_at_bkk, symbol, series, strike, option_type, last) VALUES ('2026-11-20 10:05:00', 'S50Z26C920', 'Z26', 920.0, 'C', 10.0)")
        fresh.execute("INSERT INTO options_snapshots (captured_at_bkk, symbol, series, strike, option_type, last) VALUES ('2026-11-20 10:00:00', 'S50Z26C920', 'Z26', 920.0, 'C', 9.5)")
        self.assertGreaterEqual(fresh.execute(opt_sql, day_args).fetchone()[0], 1)

        # 2. Legacy Turso tables (still have AUTOINCREMENT): CREATE TABLE IF NOT EXISTS upgrades cleanly
        legacy = sqlite3.connect(":memory:")
        legacy.execute(
            "CREATE TABLE futures_snapshots ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, captured_at_bkk TEXT NOT NULL, symbol TEXT NOT NULL, "
            "bid REAL, ask REAL, bid_vol REAL, ask_vol REAL, last REAL, volume REAL, open_interest REAL, "
            "UNIQUE(symbol, captured_at_bkk))"
        )
        legacy.execute("INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES ('2026-11-19 16:00:00', 'S50Z26', 915.0)")
        # Apply current DDL_STATEMENTS (without AUTOINCREMENT) on top of legacy table
        for stmt in collector.DDL_STATEMENTS:
            legacy.execute(stmt)
        # sqlite_sequence remains intact and subsequent inserts continue monotonic IDs
        seq_row = legacy.execute("SELECT seq FROM sqlite_sequence WHERE name='futures_snapshots'").fetchone()
        self.assertEqual(seq_row[0], 1)
        legacy.execute("INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES ('2026-11-20 09:45:00', 'S50Z26', 920.0)")
        legacy.execute("INSERT INTO futures_snapshots (captured_at_bkk, symbol, last) VALUES ('2026-11-20 09:46:00', 'S50Z26', 921.0)")
        ids = [r[0] for r in legacy.execute("SELECT id FROM futures_snapshots ORDER BY id ASC").fetchall()]
        self.assertEqual(ids, [1, 2, 3])
        self.assertEqual(legacy.execute(fut_sql, day_args).fetchone()[0], 2)

    def test_ensure_unique_snapshot_indexes_reports_rows_affected_drops_creates_and_skips(self):
        import collector

        def _ok(cols, rows, affected=None):
            res_obj = {
                "cols": [{"name": c} for c in cols],
                "rows": [
                    [{"type": "integer" if isinstance(v, int) else "text", "value": str(v)} for v in r]
                    for r in rows
                ],
            }
            if affected is not None:
                res_obj["affected_row_count"] = affected
            return {"type": "ok", "response": {"result": res_obj}}

        url = "https://db-report.turso.io/v2/pipeline"
        collector._ensured_unique_urls.discard(url)
        collector._ensured_unique_skip_counts.pop(url, None)
        collector._ensured_ddl_urls.add(url)
        try:
            idx_list_res = [
                # spot: already unique + redundant non-unique legacy index
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "sqlite_autoindex_spot_snapshots_1", 1, "u", 0],
                    [1, "idx_spot_snapshots_sym_captured", 0, "c", 0],
                ]),
                # futures: missing unique index entirely -> needs dedup + create
                _ok(["seq", "name", "unique", "origin", "partial"], []),
                # options: already unique + redundant uidx
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "sqlite_autoindex_options_snapshots_1", 1, "u", 0],
                    [1, "uidx_options_snapshots_sym_captured", 1, "c", 0],
                ]),
            ]
            idx_info_res = [
                _ok(["seqno", "cid", "name"], [[0, 2, "symbol"], [1, 1, "captured_at_bkk"]])
                for _ in range(3)
            ]
            # execute_pipeline calls: 1 drop batch, 2 dedup chunks (5000 + 123), 1 create unique index
            exec_side_effects = [
                [_ok([], [], affected=0), _ok([], [], affected=0)],
                [_ok([], [], affected=5000)],
                [_ok([], [], affected=123)],
                [_ok([], [], affected=0)],
            ]
            with patch("collector.query_turso_pipeline", side_effect=[idx_list_res, idx_info_res]) as mock_q, \
                 patch("collector.execute_pipeline", side_effect=exec_side_effects) as mock_ep, \
                 self.assertLogs(collector.logger, level="INFO") as logs:
                rep1 = collector.ensure_unique_snapshot_indexes(url, "tok")
                # Repeated runs in-process should hit cache and increment skip count without DB calls
                rep2 = collector.ensure_unique_snapshot_indexes(url, "tok")
                rep3 = collector.ensure_unique_snapshot_indexes(url, "tok")

            self.assertEqual(mock_q.call_count, 2)
            self.assertEqual(mock_ep.call_count, 4)

            self.assertFalse(rep1["skipped_cached"])
            self.assertEqual(rep1["rows_affected"], 5123)
            self.assertEqual(rep1["rows_affected_by_table"], {"futures_snapshots": 5123})
            self.assertEqual(
                rep1["indexes_dropped"],
                ["idx_spot_snapshots_sym_captured", "uidx_options_snapshots_sym_captured"],
            )
            self.assertEqual(rep1["indexes_created"], ["uidx_futures_snapshots_sym_captured"])
            self.assertEqual(rep1["tables_skipped"], ["spot_snapshots", "options_snapshots"])
            self.assertEqual(rep1["idempotent_skip_count"], 2)
            self.assertEqual(rep1["chunks_executed"], 2)
            self.assertFalse(rep1["budget_exhausted"])
            self.assertEqual(rep1["tables_deferred"], [])

            self.assertTrue(rep2["skipped_cached"])
            self.assertEqual(rep2["idempotent_skip_count"], 3)
            self.assertEqual(rep2["cached_skip_runs"], 1)
            self.assertEqual(rep2["rows_affected"], 0)
            self.assertEqual(rep3["cached_skip_runs"], 2)

            joined_logs = "\n".join(logs.output)
            self.assertIn("rows_affected=5123", joined_logs)
            self.assertIn("idx_spot_snapshots_sym_captured", joined_logs)
            self.assertIn("uidx_futures_snapshots_sym_captured", joined_logs)
            self.assertIn("idempotent_skips=2", joined_logs)
            self.assertIn("cached_skip_runs=1", joined_logs)
            self.assertIn("cached_skip_runs=2", joined_logs)
        finally:
            collector._ensured_unique_urls.discard(url)
            collector._ensured_unique_skip_counts.pop(url, None)
            collector._ensured_ddl_urls.discard(url)

    def test_ensure_unique_snapshot_indexes_chunk_and_time_budget_defers_idempotently(self):
        import collector

        def _ok(cols, rows, affected=None):
            res_obj = {
                "cols": [{"name": c} for c in cols],
                "rows": [
                    [{"type": "integer" if isinstance(v, int) else "text", "value": str(v)} for v in r]
                    for r in rows
                ],
            }
            if affected is not None:
                res_obj["affected_row_count"] = affected
            return {"type": "ok", "response": {"result": res_obj}}

        url = "https://db-budget.turso.io/v2/pipeline"
        collector._ensured_unique_urls.discard(url)
        collector._ensured_unique_skip_counts.pop(url, None)
        collector._ensured_ddl_urls.add(url)
        try:
            # spot & options already unique; only futures_snapshots is missing uniqueness
            idx_list_res = [
                _ok(["seq", "name", "unique", "origin", "partial"], [[0, "sqlite_autoindex_spot_snapshots_1", 1, "u", 0]]),
                _ok(["seq", "name", "unique", "origin", "partial"], []),
                _ok(["seq", "name", "unique", "origin", "partial"], [[0, "sqlite_autoindex_options_snapshots_1", 1, "u", 0]]),
            ]
            idx_info_res = [
                _ok(["seqno", "cid", "name"], [[0, 2, "symbol"], [1, 1, "captured_at_bkk"]])
                for _ in range(2)
            ]

            # 1. Chunk cap hit (2 chunks * 100 rows = 200) -> defers CREATE UNIQUE INDEX and does NOT cache URL
            with patch("collector.query_turso_pipeline", side_effect=[idx_list_res, idx_info_res]), \
                 patch("collector.execute_pipeline", side_effect=[
                     [_ok([], [], affected=100)],
                     [_ok([], [], affected=100)],
                 ]) as mock_ep1, \
                 self.assertLogs(collector.logger, level="WARNING") as warn_logs:
                rep1 = collector.ensure_unique_snapshot_indexes(
                    url, "tok", chunk_size=100, max_chunks_per_table=2, max_seconds=60.0
                )

            self.assertEqual(mock_ep1.call_count, 2)
            self.assertEqual(rep1["rows_affected"], 200)
            self.assertEqual(rep1["chunks_executed"], 2)
            self.assertTrue(rep1["budget_exhausted"])
            self.assertEqual(rep1["tables_deferred"], ["futures_snapshots"])
            self.assertEqual(rep1["indexes_created"], [])
            self.assertNotIn(url, collector._ensured_unique_urls)
            self.assertTrue(any("deferring CREATE UNIQUE INDEX" in m for m in warn_logs.output))

            # 2. Wall-clock time cap hit after 1st chunk -> stops early, defers CREATE UNIQUE INDEX
            with patch("collector.query_turso_pipeline", side_effect=[idx_list_res, idx_info_res]), \
                 patch("collector.pytime.monotonic", side_effect=[100.0, 100.5, 115.0]), \
                 patch("collector.execute_pipeline", side_effect=[[_ok([], [], affected=100)]]) as mock_ep2:
                rep2 = collector.ensure_unique_snapshot_indexes(
                    url, "tok", chunk_size=100, max_chunks_per_table=5, max_seconds=10.0
                )

            self.assertEqual(mock_ep2.call_count, 1)
            self.assertEqual(rep2["rows_affected"], 100)
            self.assertTrue(rep2["budget_exhausted"])
            self.assertEqual(rep2["tables_deferred"], ["futures_snapshots"])
            self.assertNotIn(url, collector._ensured_unique_urls)

            # 3. Final idempotent resume: 40 rows deleted (< 100) -> creates unique index and caches URL
            with patch("collector.query_turso_pipeline", side_effect=[idx_list_res, idx_info_res]), \
                 patch("collector.execute_pipeline", side_effect=[
                     [_ok([], [], affected=40)],
                     [_ok([], [], affected=0)],
                 ]) as mock_ep3:
                rep3 = collector.ensure_unique_snapshot_indexes(
                    url, "tok", chunk_size=100, max_chunks_per_table=5, max_seconds=60.0
                )

            self.assertEqual(mock_ep3.call_count, 2)
            self.assertEqual(rep3["rows_affected"], 40)
            self.assertFalse(rep3["budget_exhausted"])
            self.assertEqual(rep3["tables_deferred"], [])
            self.assertEqual(rep3["indexes_created"], ["uidx_futures_snapshots_sym_captured"])
            self.assertIn(url, collector._ensured_unique_urls)
        finally:
            collector._ensured_unique_urls.discard(url)
            collector._ensured_unique_skip_counts.pop(url, None)
            collector._ensured_ddl_urls.discard(url)


class TestSecurityAndAuditHardening(unittest.TestCase):
    def test_redact_secrets_scrubs_explicit_and_pattern_secrets(self):
        import collector

        out = collector._redact_secrets(
            "fail secret=MY_SUPER_SECRET Bearer abc.def.ghi libsql://my-db.turso.io",
            "MY_SUPER_SECRET",
        )
        self.assertNotIn("MY_SUPER_SECRET", out)
        self.assertNotIn("abc.def.ghi", out)
        self.assertNotIn("my-db.turso.io", out)

    def test_generate_all_active_strikes_clamps_positive(self):
        import collector

        strikes = collector.generate_all_active_strikes(100.0)
        self.assertGreaterEqual(min(strikes), collector.STRIKE_STEP)

    def test_call_with_retry_rebinds_method_after_401_on_last_attempt(self):
        import collector

        mgr = collector.SettradeClientManager("app_id", "app_secret", "098", "ALGO", False)
        stale_md = MagicMock()
        stale_md.get_quote_symbol.__name__ = "get_quote_symbol"
        stale_md.get_quote_symbol.side_effect = RuntimeError("HTTP 401 unauthorized")
        fresh_md = MagicMock()
        fresh_md.get_quote_symbol.return_value = {"last": 905.0}
        mgr.market_data = stale_md

        def fake_reauth():
            mgr.market_data = fresh_md

        with patch.object(mgr, "handle_auth_failure", side_effect=fake_reauth) as reauth_mock:
            res = mgr.call_with_retry(stale_md.get_quote_symbol, "S50Z26", max_attempts=1)

        reauth_mock.assert_called_once()
        self.assertEqual(res, {"last": 905.0})

    def test_fetch_option_quote_task_resanitizes_crossed_rt_merge(self):
        import collector

        mgr = collector.SettradeClientManager("id", "sec", "098", "ALGO", False)
        mgr.market_data = MagicMock()
        mgr.market_data.get_quote_symbol.return_value = {"bid": 10.0, "ask": 12.0, "last": 11.0}
        with patch.object(mgr, "get_bid_offer", return_value=(15.0, None)):
            row = collector.fetch_option_quote_task(
                mgr.market_data, "S50Z26C900", "Z26", 900.0, "C", "2026-12-18 10:00:00", settrade_mgr=mgr
            )
        self.assertIsNotNone(row)
        self.assertIsNone(row["bid"])
        self.assertIsNone(row["ask"])

    def test_check_holiday_early_exit_returns_false_on_spot_transient_error(self):
        import collector
        from datetime import timezone

        md = MagicMock()
        old_ts = int(datetime(2026, 12, 17, 16, 55, tzinfo=timezone.utc).timestamp())
        md.get_candlestick.side_effect = [{"time": [old_ts]}, RuntimeError("HTTP 503")]
        now_bkk = collector.BANGKOK_TZ.localize(datetime(2026, 12, 18, 9, 55))
        self.assertFalse(collector.check_holiday_early_exit(md, "Z26", now_bkk))

    def test_ensure_unique_snapshot_indexes_keeps_legacy_index_when_deferred_and_escapes_quote(self):
        import collector

        def _ok(cols, rows, affected=None):
            res = {"cols": [{"name": c} for c in cols], "rows": []}
            if affected is not None:
                res["affected_row_count"] = affected
            for r in rows:
                res["rows"].append([
                    {"type": "null"} if v is None else
                    {"type": "integer", "value": str(v)} if isinstance(v, int) else
                    {"type": "text", "value": str(v)}
                    for v in r
                ])
            return {"type": "ok", "response": {"result": res}}

        url = "https://deferred-legacy-test.turso.io/v2/pipeline"
        collector._ensured_unique_urls.discard(url)
        collector._ensured_unique_skip_counts.pop(url, None)
        collector._ensured_ddl_urls.add(url)
        try:
            idx_list = [
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, 'weird"idx', 1, "u", 0],
                ]),
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "idx_futures_snapshots_sym_captured", 0, "c", 0],
                ]),
                _ok(["seq", "name", "unique", "origin", "partial"], [
                    [0, "sqlite_autoindex_options_snapshots_1", 1, "u", 0],
                ]),
            ]
            idx_info = [
                _ok(["seqno", "cid", "name"], [[0, 2, "symbol"], [1, 1, "captured_at_bkk"]]),
                _ok(["seqno", "cid", "name"], [[0, 2, "symbol"], [1, 1, "captured_at_bkk"]]),
            ]
            with patch("collector.query_turso_pipeline", side_effect=[idx_list, idx_info]) as mock_q, \
                    patch("collector.execute_pipeline", return_value=[_ok([], [], affected=10)]) as mock_ep:
                rep = collector.ensure_unique_snapshot_indexes(
                    url, "tok", chunk_size=10, max_chunks_per_table=1, max_seconds=60.0
                )
            info_sql = mock_q.call_args_list[1].args[2][0]["stmt"]["sql"]
            self.assertIn('PRAGMA index_info("weird""idx");', info_sql)
            self.assertEqual(rep["tables_deferred"], ["futures_snapshots"])
            self.assertEqual(rep["indexes_dropped"], [])
            # Only dedup call ran; legacy index was NOT dropped
            self.assertEqual(mock_ep.call_count, 1)
        finally:
            collector._ensured_unique_urls.discard(url)
            collector._ensured_unique_skip_counts.pop(url, None)
            collector._ensured_ddl_urls.discard(url)

    def test_main_rejects_invalid_workers_and_max_rps(self):
        import sys
        import collector

        for argv in (
            ["collector.py", "--once", "--workers", "0"],
            ["collector.py", "--once", "--max-rps", "-1"],
            ["collector.py", "--once", "--max-rps", "nan"],
        ):
            with patch.object(sys, "argv", argv):
                with self.assertRaises(SystemExit) as ctx:
                    collector.main()
                self.assertEqual(ctx.exception.code, 2)


if __name__ == "__main__":
    unittest.main()


