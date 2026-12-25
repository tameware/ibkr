# Usage: python -m unittest discover -s tests -t . -v

# Coded by Cursor

import datetime
import json
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch
from zoneinfo import ZoneInfo

from tests.ibapi_mocks import MockContract, MockOrder, install_ibapi_mocks
from tests.ledger_test_helpers import init_test_ledgers_dir

install_ibapi_mocks(ticktype=False, order_cancel=True)

from ibkr_app_support import (
    NbboThrottle,
    cli_to_config,
    deep_merge_config_sections,
    flatten_config_sections,
    load_config_file,
    make_stock_contract,
    merge_config,
    seed_ledger_position,
)
from ibkr_app_support import regular_session_open  # noqa: E402

from market_maker import (  # noqa: E402
    LiveOrder,
    MarketMaker,
    QuoteState,
    build_arg_parser,
)

_SESSION_CFG = {
    "market_timezone": "America/New_York",
    "market_open_hour": 9,
    "market_open_minute": 30,
    "market_close_hour": 16,
}


class TestFlattenConfig(unittest.TestCase):
    """Test flatten_config_sections (nested JSON like market_maker.json)."""

    def test_flattens_sections_and_top_level_overrides(self):
        data = {
            "ibkr": {"host": "127.0.0.1", "port": 7496},
            "contract": {"symbol": "TEST", "currency": "USD"},
            "extra_top": 1,
        }
        out = flatten_config_sections(data)
        self.assertEqual(out["host"], "127.0.0.1")
        self.assertEqual(out["port"], 7496)
        self.assertEqual(out["symbol"], "TEST")
        self.assertEqual(out["currency"], "USD")
        self.assertEqual(out["extra_top"], 1)

    def test_hyphen_in_keys_normalized(self):
        data = {"section": {"primary-exchange": "NYSE"}}
        out = flatten_config_sections(data)
        self.assertEqual(out["primary_exchange"], "NYSE")

    def test_skips_underscore_prefixed_keys(self):
        data = {"s": {"_hidden": 1, "visible": 2}}
        out = flatten_config_sections(data)
        self.assertEqual(out, {"visible": 2})

    def test_skips_slash_slash_comment_keys(self):
        data = {
            "ibkr": {"host": "127.0.0.1", "//": "paper port note"},
            "strategy": {"max_pos": 100, "//": "strategy note"},
        }
        out = flatten_config_sections(data)
        self.assertEqual(out, {"host": "127.0.0.1", "max_pos": 100})
        self.assertNotIn("//", out)

    def test_load_config_file_allows_repeated_slash_slash_keys(self):
        raw = (
            '{"strategy": {"max_pos": 10, "//": "first note", '
            '"loop_seconds": 5, "//": "second note"}}'
        )
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            f.write(raw)
            path = f.name
        try:
            out = load_config_file(path)
        finally:
            Path(path).unlink(missing_ok=True)
        self.assertEqual(out["max_pos"], 10)
        self.assertEqual(out["loop_seconds"], 5)
        self.assertNotIn("//", out)

    def test_duplicate_nested_key_raises(self):
        data = {
            "a": {"port": 1},
            "b": {"port": 2},
        }
        with self.assertRaises(ValueError) as ctx:
            flatten_config_sections(data)
        self.assertIn("port", str(ctx.exception))

    def test_deep_merge_config_sections(self):
        base = {
            "ibkr": {"host": "127.0.0.1", "port": 7496},
            "strategy": {"loop_seconds": 10, "max_pos": 100},
        }
        override = {
            "ibkr": {"client_id": 4},
            "strategy": {"mid_delta": 0.01},
            "logging": {"log_file": "peg_best.log"},
        }
        merged = deep_merge_config_sections(base, override)
        self.assertEqual(merged["ibkr"]["host"], "127.0.0.1")
        self.assertEqual(merged["ibkr"]["client_id"], 4)
        self.assertEqual(merged["strategy"]["loop_seconds"], 10)
        self.assertEqual(merged["strategy"]["mid_delta"], 0.01)
        self.assertEqual(merged["logging"]["log_file"], "peg_best.log")

    def test_load_config_file_merges_base_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "base.json").write_text(
                json.dumps(
                    {
                        "ibkr": {"host": "127.0.0.1", "port": 7496},
                        "strategy": {"max_pos": 100},
                    }
                ),
                encoding="utf-8",
            )
            (root / "bot.json").write_text(
                json.dumps({"ibkr": {"client_id": 9}, "strategy": {"loop_seconds": 5}}),
                encoding="utf-8",
            )
            out = load_config_file(str(root / "bot.json"))
        self.assertEqual(out["host"], "127.0.0.1")
        self.assertEqual(out["port"], 7496)
        self.assertEqual(out["client_id"], 9)
        self.assertEqual(out["max_pos"], 100)
        self.assertEqual(out["loop_seconds"], 5)

    def test_load_config_file_skips_base_merge_when_loading_base(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "base.json"
            path.write_text(json.dumps({"ibkr": {"host": "10.0.0.1"}}), encoding="utf-8")
            out = load_config_file(str(path))
        self.assertEqual(out["host"], "10.0.0.1")

    def test_repo_peg_best_config_includes_base_defaults(self):
        out = load_config_file("config/peg_best.json")
        self.assertEqual(out["host"], "127.0.0.1")
        self.assertEqual(out["client_id"], 4)
        self.assertEqual(out["exchange"], "IBKRATS")
        self.assertEqual(out["log_file"], "peg_best.log")
        self.assertEqual(
            out["ignored_error_codes"],
            [202, 2103, 2104, 2106, 2107, 2108, 2158, 10148, 104],
        )


class TestHelpers(unittest.TestCase):
    """Test load_config_file, cli_to_config, merge_config."""

    def test_load_config_file_valid(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"host": "127.0.0.1", "port": 7497}, f)
            path = f.name
        try:
            result = load_config_file(path)
            self.assertEqual(result, {"host": "127.0.0.1", "port": 7497})
        finally:
            Path(path).unlink()

    def test_load_config_file_invalid_not_object(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump(["not", "object"], f)
            path = f.name
        try:
            with self.assertRaises(ValueError):
                load_config_file(path)
        finally:
            Path(path).unlink()

    def test_cli_to_config(self):
        args = Namespace(
            config="cfg.json",
            host="localhost",
            port=7497,
            symbol="AAPL",
            skipped=None,
        )
        result = cli_to_config(args)
        self.assertEqual(result, {"host": "localhost", "port": 7497, "symbol": "AAPL"})
        self.assertNotIn("config", result)
        self.assertNotIn("skipped", result)

    def test_merge_config(self):
        file_config = {"host": "127.0.0.1", "port": 7496, "symbol": "MSFT"}
        cli_config = {"port": 7497, "symbol": "AAPL", "extra": "x"}
        merged = merge_config(file_config, cli_config)
        self.assertEqual(merged["host"], "127.0.0.1")
        self.assertEqual(merged["port"], 7497)
        self.assertEqual(merged["symbol"], "AAPL")
        self.assertEqual(merged["extra"], "x")


class TestInvalidMarketCancelPolicy(unittest.TestCase):
    def test_missing_nbbo_does_not_cancel(self):
        mm = MarketMaker.__new__(MarketMaker)
        mm.cancel_on_invalid_market = True
        self.assertFalse(
            mm._invalid_market_should_cancel_working("missing bid")
        )
        self.assertTrue(
            mm._invalid_market_should_cancel_working("stale quote age=999.0s")
        )


class TestSellWorkingRemaining(unittest.TestCase):
    def test_ib_remaining_equals_total_uses_filled(self):
        self.assertEqual(
            MarketMaker._sell_working_remaining_from_ib(200, 84, 200),
            116,
        )

    def test_normal_remaining(self):
        self.assertEqual(
            MarketMaker._sell_working_remaining_from_ib(200, 84, 116),
            116,
        )


class TestMarketMakerStatics(unittest.TestCase):
    """Pure helpers on MarketMaker."""

    def test_round_cents(self):
        self.assertEqual(MarketMaker.round_down_cent(10.999), 10.99)
        self.assertEqual(MarketMaker.round_up_cent(10.001), 10.01)

    def test_make_stock_contract(self):
        cfg = {
            "symbol": "IBM",
            "sec_type": "STK",
            "exchange": "SMART",
            "currency": "USD",
            "primary_exchange": "NYSE",
        }
        c = make_stock_contract(cfg)
        self.assertEqual(c.symbol, "IBM")
        self.assertEqual(c.secType, "STK")
        self.assertEqual(c.exchange, "SMART")
        self.assertEqual(c.currency, "USD")
        self.assertEqual(c.primaryExchange, "NYSE")


class TestMarketMakerCore(unittest.TestCase):
    """MarketMaker instance behavior with mocks."""

    def setUp(self):
        self._log_patcher = patch(
            "ibkr_bot_base.build_logger", return_value=MagicMock()
        )
        self._log_patcher.start()
        self.addCleanup(self._log_patcher.stop)

        self.ledgers_dir = init_test_ledgers_dir(self)
        self.base_config = {
            "ledgers_dir": self.ledgers_dir,
            "symbol": "FDX",
            "sec_type": "STK",
            "currency": "USD",
            "exchange": "SMART",
            "primary_exchange": "NYSE",
            "console": False,
            "base_qty": 100,
            "max_position": 1000,
            "min_spread": 0.05,
            "quote_refresh_seconds": 3.0,
            "max_market_stale_seconds": 60.0,
            "mid_delta": 0.01,
            **_SESSION_CFG,
        }
        self.mm = MarketMaker(self.base_config)
        self._session_open_patcher = patch(
            "market_maker.regular_session_open", return_value=True
        )
        self._session_open_patcher.start()
        self.addCleanup(self._session_open_patcher.stop)
        self.mm.cancelOrder = Mock()
        self.mm.placeOrder = Mock()
        self.mm.reqMarketDataType = Mock()
        self.mm.reqContractDetails = Mock()
        self.mm.reqPositions = Mock()
        self.mm.reqOpenOrders = Mock()
        self.mm.reqAllOpenOrders = Mock()
        self.mm.reqAutoOpenOrders = Mock()
        self.mm.reqMktData = Mock()
        self.mm.disconnect = Mock()
        self.mm.cancelMktData = Mock()

    def _seed_pos(self, qty: int, avg_cost: float = 100.0) -> None:
        seed_ledger_position(
            self.mm.ledger,
            self.mm,
            qty,
            qty_attr="position_size",
            avg_attr="avg_cost",
            avg_cost=avg_cost,
            clamp_qty_nonneg=True,
        )

    def _sync_paired_nbbo_from_quote(self) -> None:
        """Align ``_nbbo`` with ``quote`` and mark paired (for tests that set quote directly).

        Also records two valid-NBBO updates so the buy freshness gate sees a
        confirmed quote, as a healthy live feed would produce.
        """
        self.mm._nbbo.bid = self.mm.quote.bid
        self.mm._nbbo.ask = self.mm.quote.ask
        self.mm._nbbo.satisfy_pair_for_quoting()
        ts = self.mm.quote.last_update_ts or 1_000_000.0
        # One update older than the raise-confirm window so the current bid
        # counts as held (earlier levels dropped); two recent ones for the
        # freshness gate.
        self.mm._bid_history.clear()
        self.mm._note_nbbo_ok(ts - 200.0)
        self.mm._note_nbbo_ok(ts - 1.0)
        self.mm._note_nbbo_ok(ts)

    # --- pre-close buy cancel ---------------------------------------------------

    _NY_WED_1555 = datetime.datetime(2026, 11, 18, 15, 55, tzinfo=ZoneInfo("America/New_York")).timestamp()

    def test_cancel_buys_before_close_config(self):
        self.assertAlmostEqual(self.mm.cancel_buys_before_close_seconds, 0.0)
        mm = MarketMaker({**self.base_config, "cancel_buys_before_close_seconds": 300})
        self.assertAlmostEqual(mm.cancel_buys_before_close_seconds, 300.0)
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "cancel_buys_before_close_seconds": -1})

    def test_seconds_until_close_uses_market_timezone(self):
        self.assertAlmostEqual(self.mm._seconds_until_close(now=self._NY_WED_1555), 300.0)
        self.assertAlmostEqual(self.mm._seconds_until_close(now=self._NY_WED_15), 3600.0)
        self.assertLess(self.mm._seconds_until_close(now=self._NY_WED_15 + 2 * 3600), 0.0)

    def test_in_pre_close_window_boundaries(self):
        self.mm.cancel_buys_before_close_seconds = 300.0
        self.assertFalse(self.mm._in_pre_close_window(now=self._NY_WED_1555 - 1.0))
        self.assertTrue(self.mm._in_pre_close_window(now=self._NY_WED_1555))
        self.assertTrue(self.mm._in_pre_close_window(now=self._NY_WED_1555 + 299.0))
        # After the close the session logic owns cancellation; not "pre-close".
        self.assertFalse(self.mm._in_pre_close_window(now=self._NY_WED_1555 + 301.0))
        self.mm.cancel_buys_before_close_seconds = 0.0
        self.assertFalse(self.mm._in_pre_close_window(now=self._NY_WED_1555))

    def test_pre_close_gate_blocks_buys_in_window_only(self):
        self.mm.cancel_buys_before_close_seconds = 300.0
        self.assertEqual(
            self.mm._gate_buy_on_pre_close(100, 100.0, now=self._NY_WED_1555 + 10), (0, None)
        )
        self.assertEqual(
            self.mm._gate_buy_on_pre_close(100, 100.0, now=self._NY_WED_15), (100, 100.0)
        )
        self.assertEqual(
            self.mm._gate_buy_on_pre_close(0, None, now=self._NY_WED_1555 + 10), (0, None)
        )

    def test_watchdog_cancels_working_buy_in_pre_close_window(self):
        """2026-12-09: a buy resting at the bell was filled by the closing
        auction in the same instant the session-end cancel went out."""
        self.mm.cancel_buys_before_close_seconds = 300.0
        self.mm.buy_order = LiveOrder(
            order_id=927, side="BUY", price=32.51, qty=100, status="Submitted"
        )
        self.mm.sell_order = LiveOrder(
            order_id=928, side="SELL", price=33.00, qty=100, status="Submitted"
        )
        self.mm.last_nbbo_ok_ts = self._NY_WED_1555
        with patch("market_maker.regular_session_open", return_value=True), \
                patch("market_maker.log_session_transition"), \
                patch.object(self.mm, "maybe_watchdog_recover_market_data"), \
                patch.object(self.mm, "place_or_replace_buy") as buy, \
                patch.object(self.mm, "place_or_replace_sell") as sell:
            self.mm._watchdog_tick(now=self._NY_WED_1555 + 5.0)
        buy.assert_called_once_with(0, None)
        sell.assert_not_called()

    def test_watchdog_leaves_buy_alone_outside_pre_close_window(self):
        self.mm.cancel_buys_before_close_seconds = 300.0
        self.mm.buy_order = LiveOrder(
            order_id=927, side="BUY", price=32.51, qty=100, status="Submitted"
        )
        self.mm.last_nbbo_ok_ts = self._NY_WED_15
        with patch("market_maker.regular_session_open", return_value=True), \
                patch("market_maker.log_session_transition"), \
                patch.object(self.mm, "maybe_watchdog_recover_market_data"), \
                patch.object(self.mm, "place_or_replace_buy") as buy:
            self.mm._watchdog_tick(now=self._NY_WED_15)
        buy.assert_not_called()

    def test_watchdog_does_not_spam_cancel_when_no_buy_is_working(self):
        self.mm.cancel_buys_before_close_seconds = 300.0
        self.mm.buy_order = None
        self.mm.last_nbbo_ok_ts = self._NY_WED_1555
        with patch("market_maker.regular_session_open", return_value=True), \
                patch("market_maker.log_session_transition"), \
                patch.object(self.mm, "maybe_watchdog_recover_market_data"), \
                patch.object(self.mm, "place_or_replace_buy") as buy:
            self.mm._watchdog_tick(now=self._NY_WED_1555 + 5.0)
        buy.assert_not_called()

    # --- buy-side spread cap ---------------------------------------------------

    def test_max_quote_spread_config(self):
        self.assertAlmostEqual(self.mm.max_quote_spread, 0.0)
        mm = MarketMaker({**self.base_config, "max_quote_spread": 0.60})
        self.assertAlmostEqual(mm.max_quote_spread, 0.60)
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "max_quote_spread": -0.1})

    def test_spread_gate_blocks_buy_when_spread_exceeds_cap(self):
        self.mm.max_quote_spread = 0.60
        self.mm.quote.bid, self.mm.quote.ask = 32.56, 34.00
        self.assertEqual(self.mm._gate_buy_on_spread(100, 32.60, now=1.0), (0, None))

    def test_spread_gate_pulls_working_buy_when_spread_widens(self):
        self.mm.max_quote_spread = 0.60
        self.mm.quote.bid, self.mm.quote.ask = 32.56, 34.00
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=32.40, qty=100, status="Submitted"
        )
        self.assertEqual(self.mm._gate_buy_on_spread(100, 32.40, now=1.0), (0, None))

    def test_spread_gate_passes_at_or_below_cap_and_when_disabled(self):
        self.mm.max_quote_spread = 0.60
        self.mm.quote.bid, self.mm.quote.ask = 32.00, 32.60
        self.assertEqual(self.mm._gate_buy_on_spread(100, 32.05, now=1.0), (100, 32.05))
        self.mm.quote.bid, self.mm.quote.ask = 32.56, 34.00
        self.mm.max_quote_spread = 0.0
        self.assertEqual(self.mm._gate_buy_on_spread(100, 32.60, now=1.0), (100, 32.60))

    def test_spread_gate_passes_through_cancel_requests(self):
        self.mm.max_quote_spread = 0.60
        self.mm.quote.bid, self.mm.quote.ask = 32.56, 34.00
        self.assertEqual(self.mm._gate_buy_on_spread(0, None, now=1.0), (0, None))

    def test_spread_gate_logs_once_per_episode(self):
        self.mm.max_quote_spread = 0.60
        self.mm.quote.bid, self.mm.quote.ask = 32.56, 34.00
        self.mm._gate_buy_on_spread(100, 32.60, now=1.0)
        self.mm._gate_buy_on_spread(100, 32.60, now=2.0)
        self.mm.quote.bid, self.mm.quote.ask = 32.00, 32.40
        self.mm._gate_buy_on_spread(100, 32.05, now=3.0)
        self.mm.quote.bid, self.mm.quote.ask = 32.56, 34.00
        self.mm._gate_buy_on_spread(100, 32.60, now=4.0)
        held = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "Buy held: spread" in str(c.args[0])
        ]
        self.assertEqual(len(held), 2)

    # --- sell-side junk-quote guard ---------------------------------------------
    # 2026-12-23 13:08-14:19 ET: a flickering 26.00 bid (spread 3.83) flapped
    # the PEG BEST protective limit between 29.1x and 27.92 ~40 times; 27.92 was
    # 0.60 under the real bid and 1.93 under cost.

    def _working_sell(self, px=29.14, qty=100):
        self.mm.sell_order = LiveOrder(
            order_id=7, side="SELL", price=px, qty=qty, status="Submitted",
            remaining=qty, total_qty=qty,
        )

    def test_sell_spread_gate_keeps_working_limit_on_junk_quote(self):
        self.mm.max_quote_spread = 2.00
        self._working_sell(px=29.14)
        self.mm.quote.bid, self.mm.quote.ask = 26.00, 29.83
        self.assertEqual(self.mm._gate_sell_on_spread(100, 27.92), (100, 29.14))

    def test_sell_spread_gate_holds_new_sell_on_junk_quote(self):
        self.mm.max_quote_spread = 2.00
        self.mm.quote.bid, self.mm.quote.ask = 26.00, 29.83
        self.assertEqual(self.mm._gate_sell_on_spread(100, 27.92), (0, None))

    def test_sell_spread_gate_passes_sane_quote_disabled_and_cancel(self):
        self.mm.max_quote_spread = 2.00
        self._working_sell(px=29.14)
        self.mm.quote.bid, self.mm.quote.ask = 28.50, 29.76
        self.assertEqual(self.mm._gate_sell_on_spread(100, 29.13), (100, 29.13))
        self.mm.quote.bid, self.mm.quote.ask = 26.00, 29.83
        self.mm.max_quote_spread = 0.0
        self.assertEqual(self.mm._gate_sell_on_spread(100, 27.92), (100, 27.92))
        self.mm.max_quote_spread = 2.00
        self.assertEqual(self.mm._gate_sell_on_spread(0, None), (0, None))

    def test_sell_spread_gate_logs_once_per_episode(self):
        self.mm.max_quote_spread = 2.00
        self._working_sell(px=29.14)
        self.mm.quote.bid, self.mm.quote.ask = 26.00, 29.83
        self.mm._gate_sell_on_spread(100, 27.92)
        self.mm._gate_sell_on_spread(100, 27.92)
        self.mm.quote.bid, self.mm.quote.ask = 28.50, 29.76
        self.mm._gate_sell_on_spread(100, 29.13)
        self.mm.quote.bid, self.mm.quote.ask = 26.00, 29.83
        self.mm._gate_sell_on_spread(100, 27.92)
        held = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "Sell limit held" in str(c.args[0])
        ]
        self.assertEqual(len(held), 2)

    def test_move_gate_ignores_quotes_wider_than_max_quote_spread(self):
        """Overnight junk quotes (13.07 / 38.45) must not count as a move."""
        self.mm.max_quote_spread = 0.60
        self.mm.buy_move_window_seconds = 3600.0
        self.mm._mid_history.clear()
        self._note_mid(0.0, 32.0, spread=0.40)
        self._note_mid(100.0, 25.76, spread=25.38)  # 13.07 / 38.45
        self._note_mid(3900.0, 32.2, spread=0.40)
        self.assertAlmostEqual(self.mm._recent_move_pct(now=4000.0), 0.625)

    def test_move_gate_counts_all_quotes_when_spread_cap_disabled(self):
        self.mm.max_quote_spread = 0.0
        self.mm.buy_move_window_seconds = 3600.0
        self.mm._mid_history.clear()
        self._note_mid(0.0, 25.76, spread=25.38)
        self._note_mid(3900.0, 32.2, spread=0.40)
        self.assertAlmostEqual(self.mm._recent_move_pct(now=4000.0), 25.0)

    # --- buy gate on recent move (step aside when the stock is moving) --------

    def _note_mid(self, ts: float, mid: float, spread: float = 0.40) -> None:
        self.mm.quote.bid = round(mid - spread / 2, 2)
        self.mm.quote.ask = round(mid + spread / 2, 2)
        self.mm._note_nbbo_ok(ts)

    def test_buy_move_gate_config_defaults_and_overrides(self):
        self.assertAlmostEqual(self.mm.buy_max_move_pct, 0.0)
        self.assertAlmostEqual(self.mm.buy_move_window_seconds, 3600.0)
        mm = MarketMaker(
            {**self.base_config, "buy_max_move_pct": 1.5,
             "buy_move_window_seconds": 1800}
        )
        self.assertAlmostEqual(mm.buy_max_move_pct, 1.5)
        self.assertAlmostEqual(mm.buy_move_window_seconds, 1800.0)
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_max_move_pct": -1})
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_move_window_seconds": 0})

    def test_recent_move_pct_is_none_without_history_spanning_window(self):
        self.mm.buy_move_window_seconds = 3600.0
        self.mm._mid_history.clear()
        self._note_mid(1000.0, 100.0)
        self._note_mid(3000.0, 102.0)
        self.assertIsNone(self.mm._recent_move_pct(now=4000.0))

    def test_recent_move_pct_compares_to_latest_mid_at_or_before_window_start(self):
        self.mm.buy_move_window_seconds = 3600.0
        self.mm._mid_history.clear()
        self._note_mid(0.0, 90.0)        # older; superseded
        self._note_mid(400.0, 100.0)     # latest at/before window start (t=400)
        self._note_mid(401.0, 95.0)      # inside the window; ignored for reference
        self._note_mid(3900.0, 102.0)    # current
        self.assertAlmostEqual(self.mm._recent_move_pct(now=4000.0), 2.0)

    def test_recent_move_pct_is_signed(self):
        self.mm.buy_move_window_seconds = 3600.0
        self.mm._mid_history.clear()
        self._note_mid(0.0, 100.0)
        self._note_mid(3900.0, 97.0)
        self.assertAlmostEqual(self.mm._recent_move_pct(now=4000.0), -3.0)

    def _arm_move_gate(self, then_mid: float, now_mid: float) -> None:
        self.mm.buy_max_move_pct = 1.5
        self.mm.buy_move_window_seconds = 3600.0
        self.mm._mid_history.clear()
        self._note_mid(0.0, then_mid)
        self._note_mid(3900.0, now_mid)

    def test_move_gate_passes_when_move_within_limit(self):
        self._arm_move_gate(100.0, 101.0)
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(100, 100.80, now=4000.0), (100, 100.80)
        )

    def test_move_gate_blocks_buy_after_rally(self):
        self._arm_move_gate(100.0, 102.0)
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(100, 101.80, now=4000.0), (0, None)
        )

    def test_move_gate_blocks_buy_during_slide(self):
        self._arm_move_gate(100.0, 98.0)
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(100, 97.80, now=4000.0), (0, None)
        )

    def test_move_gate_pulls_a_working_buy_when_market_starts_moving(self):
        self._arm_move_gate(100.0, 102.0)
        self.mm.buy_order = LiveOrder(
            order_id=9, side="BUY", price=100.00, qty=100, status="Submitted"
        )
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(100, 100.00, now=4000.0), (0, None)
        )

    def test_move_gate_passes_when_disabled_or_history_short(self):
        self._arm_move_gate(100.0, 102.0)
        self.mm.buy_max_move_pct = 0.0
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(100, 101.80, now=4000.0), (100, 101.80)
        )
        self.mm.buy_max_move_pct = 1.5
        self.mm._mid_history.clear()
        self._note_mid(3900.0, 102.0)
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(100, 101.80, now=4000.0), (100, 101.80)
        )

    def test_move_gate_passes_through_cancel_requests(self):
        self._arm_move_gate(100.0, 102.0)
        self.assertEqual(
            self.mm._gate_buy_on_recent_move(0, None, now=4000.0), (0, None)
        )

    # --- move-gate hysteresis -------------------------------------------------
    # 2026-12-22: the 2h move oscillated around 1.50%; the gate cancelled and
    # re-placed 14 buys, several living 10-70s. Once tripped it must stay shut
    # until the move is clearly back inside.

    def test_move_rearm_config_defaults_to_trip_level_and_validates(self):
        mm = MarketMaker({**self.base_config, "buy_max_move_pct": 1.5})
        self.assertAlmostEqual(mm.buy_move_rearm_pct, 1.5)
        mm = MarketMaker(
            {**self.base_config, "buy_max_move_pct": 1.5, "buy_move_rearm_pct": 1.0}
        )
        self.assertAlmostEqual(mm.buy_move_rearm_pct, 1.0)
        with self.assertRaises(ValueError):
            MarketMaker(
                {**self.base_config, "buy_max_move_pct": 1.5, "buy_move_rearm_pct": 1.6}
            )
        with self.assertRaises(ValueError):
            MarketMaker(
                {**self.base_config, "buy_max_move_pct": 1.5, "buy_move_rearm_pct": 0}
            )
        # Gate disabled: rearm is irrelevant, any value accepted.
        MarketMaker({**self.base_config, "buy_max_move_pct": 0, "buy_move_rearm_pct": 3})

    def _trip_then_move_to(self, pct: float, *, now: float) -> None:
        self._note_mid(now - 10.0, 100.0 * (1 + pct / 100.0))

    def test_move_gate_stays_shut_until_move_back_within_rearm(self):
        self._arm_move_gate(100.0, 102.0)
        self.mm.buy_move_rearm_pct = 1.0
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 101.8, now=4000.0), (0, None))
        # 1.3%: inside the trip level but not yet back within re-arm -> still shut.
        self._trip_then_move_to(1.3, now=4100.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 101.1, now=4100.0), (0, None))
        # 0.9%: re-armed, buy passes.
        self._trip_then_move_to(0.9, now=4200.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 100.7, now=4200.0), (100, 100.7))
        # 1.3% again: open gate, under the trip level -> passes.
        self._trip_then_move_to(1.3, now=4300.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 101.1, now=4300.0), (100, 101.1))
        # 1.6%: trips again.
        self._trip_then_move_to(1.6, now=4400.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 101.4, now=4400.0), (0, None))

    def test_move_gate_without_hysteresis_reopens_at_trip_level(self):
        self._arm_move_gate(100.0, 102.0)
        self.mm.buy_move_rearm_pct = 1.5
        self.mm._gate_buy_on_recent_move(100, 101.8, now=4000.0)
        self._trip_then_move_to(1.3, now=4100.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 101.1, now=4100.0), (100, 101.1))

    def test_move_gate_rearm_applies_to_slides_too(self):
        self._arm_move_gate(100.0, 98.0)
        self.mm.buy_move_rearm_pct = 1.0
        self.mm._gate_buy_on_recent_move(100, 97.8, now=4000.0)
        self._trip_then_move_to(-1.3, now=4100.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 98.5, now=4100.0), (0, None))
        self._trip_then_move_to(-0.9, now=4200.0)
        self.assertEqual(self.mm._gate_buy_on_recent_move(100, 98.9, now=4200.0), (100, 98.9))

    def test_move_gate_logs_rearm_once(self):
        self._arm_move_gate(100.0, 102.0)
        self.mm.buy_move_rearm_pct = 1.0
        self.mm._gate_buy_on_recent_move(100, 101.8, now=4000.0)
        self._trip_then_move_to(1.3, now=4100.0)
        self.mm._gate_buy_on_recent_move(100, 101.1, now=4100.0)
        self._trip_then_move_to(0.9, now=4200.0)
        self.mm._gate_buy_on_recent_move(100, 100.7, now=4200.0)
        self.mm._gate_buy_on_recent_move(100, 100.7, now=4210.0)
        rearmed = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "re-armed" in str(c.args[0])
        ]
        self.assertEqual(len(rearmed), 1)

    def test_move_gate_logs_once_per_episode(self):
        self._arm_move_gate(100.0, 102.0)
        self.mm._gate_buy_on_recent_move(100, 101.80, now=4000.0)
        self.mm._gate_buy_on_recent_move(100, 101.80, now=4010.0)
        held = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "Buy held: mid moved" in str(c.args[0])
        ]
        self.assertEqual(len(held), 1)
        # Episode ends when the gate passes; next block logs again.
        self._note_mid(7000.0, 102.0)
        self.mm._gate_buy_on_recent_move(100, 101.80, now=7600.0)
        self._note_mid(7700.0, 104.0)
        self.mm._gate_buy_on_recent_move(100, 103.80, now=7700.0)
        held = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "Buy held: mid moved" in str(c.args[0])
        ]
        self.assertEqual(len(held), 2)

    def test_quote_cycle_does_not_buy_at_top_of_rally_until_it_settles(self):
        """2026-11-27: bid ran +6% over three hours; the bot joined at the
        high and the PEG sell was lifted at a lower mid 19 minutes later."""
        ts = 1_000_000.0
        self.mm.buy_max_move_pct = 1.5
        self.mm.buy_move_window_seconds = 3600.0
        self._seed_pos(0, avg_cost=0.0)
        self.mm.next_order_id = 900
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        self.mm.connected_flag = True
        self.mm.open_orders_snapshot_done = True
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 100
        progress = patch("market_maker.session_progress_fraction", return_value=0.0)
        progress.start()
        self.addCleanup(progress.stop)
        # Flat at 100 for over an hour, then a 3% rally held for 10 minutes.
        for dt in (-4000.0, -3700.0, -200.0, 0.0):
            with patch("market_maker.time.time", return_value=ts + dt):
                self.mm._on_coalesced_nbbo(99.80, 100.20)
        for dt in (300.0, 600.0, 900.0):
            with patch("market_maker.time.time", return_value=ts + dt):
                self.mm._on_coalesced_nbbo(102.80, 103.20)
        with patch("market_maker.time.time", return_value=ts + 901):
            self.mm.maybe_manage_quotes(force=True)
        buys = [c for c in self.mm.placeOrder.call_args_list if c[0][2].action == "BUY"]
        self.assertEqual(buys, [])

        # Still 103 an hour later: the move is out of the window; buy goes out.
        for dt in (4200.0, 4400.0, 4500.0):
            with patch("market_maker.time.time", return_value=ts + dt):
                self.mm._on_coalesced_nbbo(102.80, 103.20)
        with patch("market_maker.time.time", return_value=ts + 4501):
            self.mm.maybe_manage_quotes(force=True)
        buys = [c for c in self.mm.placeOrder.call_args_list if c[0][2].action == "BUY"]
        self.assertEqual(len(buys), 1)

    # --- buy pause after a losing sell -----------------------------------------

    def _fill_contract(self):
        c = MockContract()
        c.symbol = "FDX"
        c.secType = "STK"
        c.currency = "USD"
        c.primaryExchange = "NYSE"
        return c

    def _execution(self, side: str, shares: int, px: float, exec_id: str):
        e = MagicMock()
        e.side = side
        e.shares = shares
        e.price = px
        e.execId = exec_id
        e.clientId = self.mm.client_id
        return e

    # 2026-11-18 15:00 New York == 20:00 UTC
    _NY_WED_15 = datetime.datetime(2026, 11, 18, 15, 0, tzinfo=ZoneInfo("America/New_York")).timestamp()
    _NY_THU_10 = datetime.datetime(2026, 11, 19, 10, 0, tzinfo=ZoneInfo("America/New_York")).timestamp()

    def test_buy_pause_after_loss_config_parsing(self):
        self.assertEqual(self.mm.buy_pause_after_loss_mode, "off")
        mm = MarketMaker({**self.base_config, "buy_pause_after_loss": "session"})
        self.assertEqual(mm.buy_pause_after_loss_mode, "session")
        mm = MarketMaker({**self.base_config, "buy_pause_after_loss": 300})
        self.assertEqual(mm.buy_pause_after_loss_mode, "seconds")
        self.assertAlmostEqual(mm.buy_pause_after_loss_seconds, 300.0)
        mm = MarketMaker({**self.base_config, "buy_pause_after_loss": 0})
        self.assertEqual(mm.buy_pause_after_loss_mode, "off")
        mm = MarketMaker({**self.base_config, "buy_pause_after_loss": "off"})
        self.assertEqual(mm.buy_pause_after_loss_mode, "off")
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_pause_after_loss": -5})
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_pause_after_loss": "tomorrow"})

    def test_buy_pause_seconds_mode_expires(self):
        self.mm.buy_pause_after_loss_mode = "seconds"
        self.mm.buy_pause_after_loss_seconds = 600.0
        self.assertFalse(self.mm._buy_paused(now=1000.0))
        self.mm._start_buy_pause(now=1000.0)
        self.assertTrue(self.mm._buy_paused(now=1000.0))
        self.assertTrue(self.mm._buy_paused(now=1599.0))
        self.assertFalse(self.mm._buy_paused(now=1600.0))

    def test_buy_pause_session_mode_lasts_until_next_market_day(self):
        self.mm.buy_pause_after_loss_mode = "session"
        self.mm._start_buy_pause(now=self._NY_WED_15)
        self.assertTrue(self.mm._buy_paused(now=self._NY_WED_15))
        # 19:59 New York, same day: still paused.
        self.assertTrue(self.mm._buy_paused(now=self._NY_WED_15 + 4 * 3600 + 59 * 60))
        self.assertFalse(self.mm._buy_paused(now=self._NY_THU_10))

    def test_buy_pause_off_mode_never_pauses(self):
        self.mm.buy_pause_after_loss_mode = "off"
        self.mm._start_buy_pause(now=1000.0)
        self.assertFalse(self.mm._buy_paused(now=1000.0))

    def test_losing_sell_fill_starts_buy_pause(self):
        self.mm.buy_pause_after_loss_mode = "session"
        self.mm.maybe_manage_quotes = Mock()
        self._seed_pos(100, avg_cost=100.0)
        with patch("market_maker.time.time", return_value=self._NY_WED_15):
            self.mm.execDetails(
                0, self._fill_contract(), self._execution("SLD", 100, 99.00, "l-1")
            )
        self.assertTrue(self.mm._buy_paused(now=self._NY_WED_15))

    def test_profitable_sell_fill_does_not_start_buy_pause(self):
        self.mm.buy_pause_after_loss_mode = "session"
        self.mm.maybe_manage_quotes = Mock()
        self._seed_pos(100, avg_cost=100.0)
        with patch("market_maker.time.time", return_value=self._NY_WED_15):
            self.mm.execDetails(
                0, self._fill_contract(), self._execution("SLD", 100, 101.00, "p-1")
            )
        self.assertFalse(self.mm._buy_paused(now=self._NY_WED_15))

    def test_partial_losing_sell_starts_pause_only_when_flat(self):
        """A loss is a closed round trip; a partial sell below cost while
        still long leaves the rest to the sell side."""
        self.mm.buy_pause_after_loss_mode = "session"
        self.mm.maybe_manage_quotes = Mock()
        self._seed_pos(100, avg_cost=100.0)
        with patch("market_maker.time.time", return_value=self._NY_WED_15):
            self.mm.execDetails(
                0, self._fill_contract(), self._execution("SLD", 40, 99.00, "q-1")
            )
            self.assertFalse(self.mm._buy_paused(now=self._NY_WED_15))
            self.mm.execDetails(
                0, self._fill_contract(), self._execution("SLD", 60, 99.00, "q-2")
            )
        self.assertTrue(self.mm._buy_paused(now=self._NY_WED_15))

    def test_buy_fill_does_not_start_buy_pause(self):
        self.mm.buy_pause_after_loss_mode = "session"
        self.mm.maybe_manage_quotes = Mock()
        self._seed_pos(0, avg_cost=0.0)
        with patch("market_maker.time.time", return_value=self._NY_WED_15):
            self.mm.execDetails(
                0, self._fill_contract(), self._execution("BOT", 100, 99.00, "b-1")
            )
        self.assertFalse(self.mm._buy_paused(now=self._NY_WED_15))

    def test_loss_pause_gate_suppresses_buy_while_paused(self):
        self.mm.buy_pause_after_loss_mode = "seconds"
        self.mm.buy_pause_after_loss_seconds = 600.0
        self.mm._start_buy_pause(now=1000.0)
        self.assertEqual(
            self.mm._gate_buy_on_loss_pause(100, 100.00, now=1100.0), (0, None)
        )
        self.assertEqual(
            self.mm._gate_buy_on_loss_pause(100, 100.00, now=1700.0), (100, 100.00)
        )
        self.assertEqual(self.mm._gate_buy_on_loss_pause(0, None, now=1100.0), (0, None))

    def test_quote_cycle_cancels_working_buy_after_losing_sell_and_resumes_next_day(self):
        self.mm.buy_pause_after_loss_mode = "session"
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        self.mm.connected_flag = True
        self.mm.open_orders_snapshot_done = True
        self.mm.next_order_id = 800
        self._seed_pos(100, avg_cost=100.0)
        self.mm.quote.bid = 99.00
        self.mm.quote.ask = 99.60
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 100
        self.mm.quote.last_update_ts = self._NY_WED_15
        self._sync_paired_nbbo_from_quote()
        self.mm.buy_order = LiveOrder(
            order_id=41, side="BUY", price=98.90, qty=100, status="Submitted"
        )

        with patch("market_maker.time.time", return_value=self._NY_WED_15):
            self.mm.execDetails(
                0, self._fill_contract(), self._execution("SLD", 100, 99.00, "c-1")
            )

        cancelled = [c.args[0] for c in self.mm.cancelOrder.call_args_list]
        self.assertIn(41, cancelled)
        buys = [c for c in self.mm.placeOrder.call_args_list if c[0][2].action == "BUY"]
        self.assertEqual(buys, [])

        # Next market day: buying resumes.
        self.mm.buy_order = None
        self.mm.quote.last_update_ts = self._NY_THU_10
        self._sync_paired_nbbo_from_quote()
        with patch("market_maker.time.time", return_value=self._NY_THU_10):
            self.mm.maybe_manage_quotes(force=True)
        buys = [c for c in self.mm.placeOrder.call_args_list if c[0][2].action == "BUY"]
        self.assertEqual(len(buys), 1)

    # --- buy raise confirmation (bid persistence) -----------------------------

    def _note_bid(self, ts: float, bid: float) -> None:
        self.mm.quote.bid = bid
        self.mm.quote.ask = bid + 1.0
        self.mm._note_nbbo_ok(ts)

    def test_confirmed_bid_is_none_without_history_spanning_window(self):
        self.mm.buy_raise_confirm_seconds = 120.0
        self.mm._bid_history.clear()
        self._note_bid(1000.0, 100.00)
        self._note_bid(1060.0, 100.00)
        self.assertIsNone(self.mm._confirmed_bid(now=1100.0))

    def test_confirmed_bid_is_min_over_window_including_last_prior_update(self):
        self.mm.buy_raise_confirm_seconds = 120.0
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)   # last update before the window
        self._note_bid(1010.0, 100.20)
        self._note_bid(1050.0, 100.30)
        self.assertAlmostEqual(self.mm._confirmed_bid(now=1100.0), 100.00)

    def test_confirmed_bid_rises_once_the_new_level_has_held_for_window(self):
        self.mm.buy_raise_confirm_seconds = 120.0
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.20)
        self.assertAlmostEqual(self.mm._confirmed_bid(now=1119.0), 100.00)
        self.assertAlmostEqual(self.mm._confirmed_bid(now=1121.0), 100.20)

    def test_confirmed_bid_follows_a_drop_immediately(self):
        self.mm.buy_raise_confirm_seconds = 120.0
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.20)
        self._note_bid(1099.0, 100.00)
        self.assertAlmostEqual(self.mm._confirmed_bid(now=1100.0), 100.00)

    def test_buy_raise_confirm_seconds_from_config(self):
        self.assertAlmostEqual(self.mm.buy_raise_confirm_seconds, 120.0)
        mm = MarketMaker({**self.base_config, "buy_raise_confirm_seconds": 30})
        self.assertAlmostEqual(mm.buy_raise_confirm_seconds, 30.0)
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_raise_confirm_seconds": -1})

    def test_raise_cap_passes_through_when_bid_has_held(self):
        self.mm._bid_history.clear()
        self._note_bid(850.0, 100.00)
        self._note_bid(1000.0, 100.00)
        self.mm.buy_order = None
        self.assertEqual(
            self.mm._cap_buy_raise_to_confirmed_bid(100, 100.05, now=1000.0),
            (100, 100.05),
        )

    def test_raise_cap_lowers_new_buy_by_unconfirmed_bid_rise(self):
        # Bid 100.00 -> 100.20 a minute ago; proposal 100.25 is shifted down
        # by the 0.20 that has not been confirmed yet.
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.20)
        self.mm.buy_order = None
        qty, px = self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1060.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 100.05)

    def test_raise_cap_limits_working_buy_raise_to_confirmed_level(self):
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.20)
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=100.00, qty=100, status="Submitted"
        )
        qty, px = self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1060.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 100.05)

    def test_raise_cap_holds_working_buy_already_at_or_above_cap(self):
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.20)
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=100.10, qty=100, status="Submitted"
        )
        qty, px = self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1060.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 100.10)

    def test_raise_cap_never_delays_lowering_a_working_buy(self):
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.20)
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=100.30, qty=100, status="Submitted"
        )
        qty, px = self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1060.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 100.25)

    def test_raise_cap_holds_buys_without_history_spanning_window(self):
        self.mm._bid_history.clear()
        self._note_bid(1000.0, 100.00)
        self.mm.buy_order = None
        self.assertEqual(
            self.mm._cap_buy_raise_to_confirmed_bid(100, 100.05, now=1010.0),
            (0, None),
        )
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=99.90, qty=100, status="Submitted"
        )
        qty, px = self.mm._cap_buy_raise_to_confirmed_bid(100, 100.05, now=1010.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 99.90)

    def test_raise_cap_quantizes_down_to_tick(self):
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.17)
        self.mm.buy_order = None
        _, px = self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1060.0)
        # 100.25 - 0.17 = 100.08 exactly; make sure float noise rounds down, not up.
        self.assertAlmostEqual(px, 100.08)
        self.assertAlmostEqual(px, round(px, 2))

    def test_raise_cap_passes_through_cancel_requests_and_when_disabled(self):
        self.mm._bid_history.clear()
        self.assertEqual(
            self.mm._cap_buy_raise_to_confirmed_bid(0, None, now=1000.0), (0, None)
        )
        self.mm.buy_raise_confirm_seconds = 0.0
        self._note_bid(1000.0, 100.20)
        self.assertEqual(
            self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1000.0),
            (100, 100.25),
        )

    def test_bid_history_ignores_quotes_wider_than_max_quote_spread(self):
        """2026-12-15 16:00: one 28.51 bid against a 30.99 ask set the
        confirmed bid to 28.51 and pushed the buy to 28.56 while the real bid
        was 30.39. Junk quotes must not enter the raise-cap history."""
        self.mm.max_quote_spread = 0.60
        self.mm._bid_history.clear()
        self.mm.quote.bid, self.mm.quote.ask = 30.40, 30.95
        self.mm._note_nbbo_ok(900.0)
        self.mm.quote.bid, self.mm.quote.ask = 28.51, 30.99   # junk
        self.mm._note_nbbo_ok(1000.0)
        self.mm.quote.bid, self.mm.quote.ask = 30.39, 30.97
        self.mm._note_nbbo_ok(1010.0)
        self.assertAlmostEqual(self.mm._confirmed_bid(now=1060.0), 30.39)

    def test_bid_history_keeps_all_quotes_when_spread_cap_disabled(self):
        self.mm.max_quote_spread = 0.0
        self.mm._bid_history.clear()
        self.mm.quote.bid, self.mm.quote.ask = 30.40, 30.95
        self.mm._note_nbbo_ok(900.0)
        self.mm.quote.bid, self.mm.quote.ask = 28.51, 30.99
        self.mm._note_nbbo_ok(1000.0)
        self.assertAlmostEqual(self.mm._confirmed_bid(now=1060.0), 28.51)

    def test_raise_cap_logs_once_per_episode(self):
        self.mm._bid_history.clear()
        self._note_bid(900.0, 100.00)
        self._note_bid(1000.0, 100.20)
        self.mm.buy_order = None
        for now in (1060.0, 1061.0, 1062.0):
            self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=now)
        capped = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "Buy raise capped" in str(c.args[0])
        ]
        self.assertEqual(len(capped), 1)
        # Window elapses: passes (ends the episode). A new spike logs again.
        self.mm._cap_buy_raise_to_confirmed_bid(100, 100.25, now=1200.0)
        self._note_bid(1300.0, 100.50)
        self.mm._cap_buy_raise_to_confirmed_bid(100, 100.55, now=1350.0)
        capped = [
            c for c in self.mm.logger.info.call_args_list
            if c.args and "Buy raise capped" in str(c.args[0])
        ]
        self.assertEqual(len(capped), 2)

    def test_quote_cycle_does_not_chase_bid_spike_until_it_holds(self):
        """2026-10-29: bid stepped 34.56 -> 34.76 -> 35.01 in five minutes and
        the buy followed to 35.05; the bid was back at 34.76 a minute later."""
        ts = 1_000_000.0
        self._seed_pos(0, avg_cost=0.0)
        self.mm.next_order_id = 700
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        self.mm.connected_flag = True
        self.mm.open_orders_snapshot_done = True
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 100
        # Pin pacing (on schedule -> join the bid) so prices do not depend on
        # the wall clock.
        progress = patch("market_maker.session_progress_fraction", return_value=0.0)
        progress.start()
        self.addCleanup(progress.stop)
        # Bid held at 100.00 for well over the window.
        for dt in (-300.0, -200.0, -10.0, 0.0):
            with patch("market_maker.time.time", return_value=ts + dt):
                self.mm._on_coalesced_nbbo(100.00, 101.00)
        with patch("market_maker.time.time", return_value=ts + 1):
            self.mm.maybe_manage_quotes(force=True)
        self.assertIsNotNone(self.mm.buy_order)
        px_before = self.mm.buy_order.price

        # Spike: bid jumps 0.30 and is confirmed by a second update 20s later.
        for dt in (30.0, 50.0):
            with patch("market_maker.time.time", return_value=ts + dt):
                self.mm._on_coalesced_nbbo(100.30, 101.30)
        with patch("market_maker.time.time", return_value=ts + 51):
            self.mm.maybe_manage_quotes(force=True)
        self.assertAlmostEqual(self.mm.buy_order.price, px_before)

        # Held for the full window: the raise goes through.
        for dt in (150.0, 175.0):
            with patch("market_maker.time.time", return_value=ts + dt):
                self.mm._on_coalesced_nbbo(100.30, 101.30)
        with patch("market_maker.time.time", return_value=ts + 176):
            self.mm.maybe_manage_quotes(force=True)
        self.assertGreater(self.mm.buy_order.price, px_before + 0.25)

    # --- buy freshness gate --------------------------------------------------

    def test_nbbo_confirmed_for_buy_requires_two_updates_in_window(self):
        self.mm.buy_place_min_nbbo_updates = 2
        self.mm.buy_place_nbbo_window_seconds = 120.0
        self.mm._nbbo_ok_history.clear()
        self.assertFalse(self.mm._nbbo_confirmed_for_buy(now=1000.0))
        self.mm._note_nbbo_ok(1000.0)
        self.assertFalse(self.mm._nbbo_confirmed_for_buy(now=1000.0))
        self.mm._note_nbbo_ok(1030.0)
        self.assertTrue(self.mm._nbbo_confirmed_for_buy(now=1030.0))

    def test_nbbo_confirmed_for_buy_ignores_updates_outside_window(self):
        self.mm.buy_place_min_nbbo_updates = 2
        self.mm.buy_place_nbbo_window_seconds = 120.0
        self.mm._nbbo_ok_history.clear()
        self.mm._note_nbbo_ok(1000.0)
        self.mm._note_nbbo_ok(1010.0)
        self.assertTrue(self.mm._nbbo_confirmed_for_buy(now=1100.0))
        self.assertFalse(self.mm._nbbo_confirmed_for_buy(now=1125.0))

    def test_nbbo_confirmed_for_buy_disabled_when_min_updates_zero(self):
        self.mm.buy_place_min_nbbo_updates = 0
        self.mm._nbbo_ok_history.clear()
        self.assertTrue(self.mm._nbbo_confirmed_for_buy(now=1000.0))

    def test_buy_freshness_defaults_from_config(self):
        self.assertEqual(self.mm.buy_place_min_nbbo_updates, 2)
        self.assertAlmostEqual(self.mm.buy_place_nbbo_window_seconds, 120.0)
        mm = MarketMaker(
            {**self.base_config, "buy_place_min_nbbo_updates": 3,
             "buy_place_nbbo_window_seconds": 45}
        )
        self.assertEqual(mm.buy_place_min_nbbo_updates, 3)
        self.assertAlmostEqual(mm.buy_place_nbbo_window_seconds, 45.0)

    def test_quote_engine_params_carry_inventory_skew_from_config(self):
        self.assertAlmostEqual(
            self.mm._quote_engine_params().inventory_skew_spreads_per_lot, 0.0
        )
        self.assertAlmostEqual(
            self.mm._quote_engine_params().inventory_pull_lots, 0.0
        )
        mm = MarketMaker(
            {**self.base_config, "inventory_skew_spreads_per_lot": 1.0,
             "inventory_pull_lots": 2}
        )
        params = mm._quote_engine_params()
        self.assertAlmostEqual(params.inventory_skew_spreads_per_lot, 1.0)
        self.assertAlmostEqual(params.inventory_pull_lots, 2.0)

    def test_quote_engine_params_carry_buy_improve_ticks_from_config(self):
        self.assertEqual(self.mm._quote_engine_params().buy_improve_ticks, 0)
        mm = MarketMaker({**self.base_config, "buy_improve_ticks": 2})
        self.assertEqual(mm._quote_engine_params().buy_improve_ticks, 2)
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_improve_ticks": -1})

    def test_market_maker_rejects_negative_inventory_skew_config(self):
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "inventory_pull_lots": -1})

    def test_gate_blocks_new_buy_on_unconfirmed_nbbo(self):
        self.mm._nbbo_ok_history.clear()
        self.mm._note_nbbo_ok(1000.0)
        self.mm.buy_order = None
        self.assertEqual(
            self.mm._gate_buy_on_nbbo_freshness(100, 100.40, now=1000.0), (0, None)
        )

    def test_gate_blocks_raising_working_buy_on_unconfirmed_nbbo(self):
        self.mm._nbbo_ok_history.clear()
        self.mm._note_nbbo_ok(1000.0)
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=100.20, qty=100, status="Submitted"
        )
        qty, px = self.mm._gate_buy_on_nbbo_freshness(100, 100.40, now=1000.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 100.20)

    def test_gate_allows_lowering_working_buy_on_unconfirmed_nbbo(self):
        self.mm._nbbo_ok_history.clear()
        self.mm._note_nbbo_ok(1000.0)
        self.mm.buy_order = LiveOrder(
            order_id=5, side="BUY", price=100.20, qty=100, status="Submitted"
        )
        qty, px = self.mm._gate_buy_on_nbbo_freshness(100, 100.10, now=1000.0)
        self.assertEqual(qty, 100)
        self.assertAlmostEqual(px, 100.10)

    def test_gate_passes_through_when_nbbo_confirmed(self):
        self.mm._nbbo_ok_history.clear()
        self.mm._note_nbbo_ok(990.0)
        self.mm._note_nbbo_ok(1000.0)
        self.mm.buy_order = None
        self.assertEqual(
            self.mm._gate_buy_on_nbbo_freshness(100, 100.40, now=1000.0), (100, 100.40)
        )

    def test_gate_passes_through_cancel_requests(self):
        self.mm._nbbo_ok_history.clear()
        self.assertEqual(
            self.mm._gate_buy_on_nbbo_freshness(0, None, now=1000.0), (0, None)
        )

    def test_quote_cycle_does_not_place_buy_on_single_nbbo_snapshot(self):
        """One valid NBBO after a dead feed must not trigger a buy; once the
        market is confirmed (two updates, and the bid has held for the raise
        window) the buy goes out."""
        ts = 1_000_000.0
        self._seed_pos(0, avg_cost=0.0)
        self.mm.next_order_id = 700
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        self.mm.connected_flag = True
        self.mm.open_orders_snapshot_done = True
        with patch("market_maker.time.time", return_value=ts):
            self.mm._on_coalesced_nbbo(100.0, 101.0)
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 100
        self.mm.placeOrder.reset_mock()
        with patch("market_maker.time.time", return_value=ts + 1):
            self.mm.maybe_manage_quotes(force=True)
        self.mm.placeOrder.assert_not_called()
        self.assertIsNone(self.mm.buy_order)

        with patch("market_maker.time.time", return_value=ts + 20):
            self.mm._on_coalesced_nbbo(100.0, 101.0)
        with patch("market_maker.time.time", return_value=ts + 130):
            self.mm._on_coalesced_nbbo(100.0, 101.0)
        with patch("market_maker.time.time", return_value=ts + 131):
            self.mm.maybe_manage_quotes(force=True)
        buys = [c for c in self.mm.placeOrder.call_args_list if c[0][2].action == "BUY"]
        self.assertEqual(len(buys), 1)

    def _clear_pair_gate(self) -> None:
        """Skip paired-NBBO gate so quote-only invalid-NBBO tests can run."""
        self.mm._nbbo._awaiting_pair_after_reset = False
        self.mm._nbbo._bid_tick_since_reset = True
        self.mm._nbbo._ask_tick_since_reset = True

    def test_cfg_bool_from_strings(self):
        cfg_no_console = {**self.base_config, "console": False}
        cfg_off = {**cfg_no_console, "cancel_on_invalid_market": "false"}
        mm_off = MarketMaker(cfg_off)
        self.assertFalse(mm_off.cancel_on_invalid_market)

        cfg_on = {**cfg_no_console, "cancel_on_invalid_market": "yes"}
        mm_on = MarketMaker(cfg_on)
        self.assertTrue(mm_on.cancel_on_invalid_market)

    def test_next_id_increments(self):
        self.mm.next_order_id = 500
        self.assertEqual(self.mm.next_id(), 500)
        self.assertEqual(self.mm.next_order_id, 501)

    def test_next_id_raises_if_uninitialized(self):
        self.mm.next_order_id = None
        with self.assertRaises(RuntimeError):
            self.mm.next_id()

    def test_build_lmt_order(self):
        o = self.mm.build_lmt_order("BUY", 100, 12.345)
        self.assertEqual(o.action, "BUY")
        self.assertEqual(o.orderType, "LMT")
        self.assertEqual(o.totalQuantity, 100)
        self.assertEqual(o.lmtPrice, 12.35)
        self.assertEqual(o.tif, "DAY")
        self.assertFalse(o.outsideRth)

    def test_build_lmt_order_sets_account_from_config(self):
        mm = MarketMaker({**self.base_config, "account": "DU12345"})
        o = mm.build_lmt_order("BUY", 10, 50.0)
        self.assertEqual(o.account, "DU12345")

    def test_market_invalid_reason_missing_bid(self):
        self.mm.quote = QuoteState(bid=None, ask=100.0, last_update_ts=999999.0)
        self._clear_pair_gate()
        self.assertEqual(self.mm.market_invalid_reason(), "missing bid")

    def test_market_invalid_reason_crossed(self):
        self.mm.quote = QuoteState(bid=101.0, ask=100.0, last_update_ts=999999.0)
        self._clear_pair_gate()
        self.assertIn("crossed_or_locked", self.mm.market_invalid_reason() or "")

    def test_market_invalid_reason_stale(self):
        self.mm.quote = QuoteState(bid=100.0, ask=101.0, last_update_ts=0.0)
        self._sync_paired_nbbo_from_quote()
        with patch("market_maker.time.time", return_value=1000.0):
            reason = self.mm.market_invalid_reason()
        self.assertIsNotNone(reason)
        self.assertIn("stale", reason or "")

    def test_market_invalid_reason_spread_too_small(self):
        now = 1_000_000.0
        self.mm.quote = QuoteState(
            bid=100.0, ask=100.02, last_update_ts=now
        )
        self._sync_paired_nbbo_from_quote()
        with patch("market_maker.time.time", return_value=now):
            reason = self.mm.market_invalid_reason()
        self.assertIsNotNone(reason)
        self.assertIn("spread too small", reason or "")

    def test_market_invalid_reason_spread_too_wide(self):
        now = 1_000_000.0
        self.mm.max_spread = 4.00
        self.mm.quote = QuoteState(
            bid=44.72, ask=55.00, last_update_ts=now
        )
        self._sync_paired_nbbo_from_quote()
        with patch("market_maker.time.time", return_value=now):
            reason = self.mm.market_invalid_reason()
        self.assertIsNotNone(reason)
        self.assertIn("spread too wide", reason or "")

    def test_default_max_spread_is_four(self):
        self.assertEqual(MarketMaker(self.base_config).max_spread, 4.00)

    def test_us_regular_hours_during_session(self):
        ny = ZoneInfo("America/New_York")
        during = datetime.datetime(2026, 5, 11, 10, 30, 0, tzinfo=ny)
        self.assertTrue(regular_session_open(self.base_config, now=during))
        with patch("market_maker.regular_session_open", return_value=True) as mock_open:
            self.assertTrue(self.mm.us_regular_hours())
        mock_open.assert_called_once_with(self.mm.config)

    def test_us_regular_hours_outside_session(self):
        with patch("market_maker.regular_session_open", return_value=False) as mock_open:
            self.assertFalse(self.mm.us_regular_hours())
        mock_open.assert_called_once_with(self.mm.config)

    def test_maybe_manage_quotes_skips_outside_regular_session(self):
        ts = 3_000_000.0
        self.mm.connected_flag = True
        self.mm.shutdown_flag = False
        self.mm.open_orders_snapshot_done = True
        self.mm.quote.bid = 50.0
        self.mm.quote.ask = 51.0
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 100
        self.mm.quote.last_update_ts = ts
        self.mm.place_or_replace_buy = Mock()
        self.mm.place_or_replace_sell = Mock()

        with patch("market_maker.time.time", return_value=ts), patch(
            "market_maker.regular_session_open", return_value=False
        ):
            self.mm.maybe_manage_quotes(force=True)

        self.mm.place_or_replace_buy.assert_not_called()
        self.mm.place_or_replace_sell.assert_not_called()

    def test_poll_session_hours_cancels_when_session_closes(self):
        self.mm._prev_us_regular_hours = True
        self.mm.buy_order = LiveOrder(
            order_id=1, side="BUY", price=50.0, qty=100, remaining=100
        )
        with patch("market_maker.regular_session_open", return_value=False), patch.object(
            self.mm, "_cancel_working_quotes_flat_inventory"
        ) as mock_cancel, patch("market_maker.log_session_transition"):
            self.mm._poll_session_hours()
        mock_cancel.assert_called_once()
        self.assertFalse(self.mm._prev_us_regular_hours)

    def test_poll_session_hours_does_not_cancel_while_still_closed(self):
        self.mm._prev_us_regular_hours = False
        with patch("market_maker.regular_session_open", return_value=False), patch.object(
            self.mm, "_cancel_working_quotes_flat_inventory"
        ) as mock_cancel, patch("market_maker.log_session_transition"):
            self.mm._poll_session_hours()
        mock_cancel.assert_not_called()

    def test_watchdog_tick_reports_nbbo_ok_while_quote_is_fresh(self):
        """A valid NBBO younger than max_market_stale_seconds must not trigger
        market-data recovery (which resubscribes and flips SMART/primary)."""
        self.mm.max_market_stale_seconds = 1200.0
        self.mm.last_nbbo_ok_ts = 1_000_000.0
        with patch.object(self.mm, "maybe_watchdog_recover_market_data") as rec, \
                patch.object(self.mm, "maybe_recover_stalled_market_data") as stall, \
                patch.object(self.mm, "_poll_session_hours"):
            self.mm._watchdog_tick(now=1_000_000.0 + 600.0)
        rec.assert_called_once_with(nbbo_ok=True)
        stall.assert_not_called()

    def test_watchdog_tick_reports_nbbo_stale_after_max_market_stale_seconds(self):
        self.mm.max_market_stale_seconds = 1200.0
        self.mm.last_nbbo_ok_ts = 1_000_000.0
        with patch.object(self.mm, "maybe_watchdog_recover_market_data") as rec, \
                patch.object(self.mm, "_poll_session_hours"):
            self.mm._watchdog_tick(now=1_000_000.0 + 1200.0)
        rec.assert_called_once_with(nbbo_ok=False)

    def test_watchdog_tick_recovers_when_no_valid_nbbo_ever(self):
        self.mm.last_nbbo_ok_ts = 0.0
        with patch.object(self.mm, "maybe_watchdog_recover_market_data") as rec, \
                patch.object(self.mm, "maybe_recover_stalled_market_data") as stall, \
                patch.object(self.mm, "_poll_session_hours"):
            self.mm._watchdog_tick(now=self.mm.start_time + 5.0)
        rec.assert_called_once_with(nbbo_ok=False)
        stall.assert_called_once()

    def _decision(self, progress=0.5):
        """Snapshot + engine decision with a fixed session progress."""
        with patch(
            "market_maker.session_progress_fraction", return_value=progress
        ):
            snap = self.mm._capture_quote_mgmt_snapshot()
        return self.mm._compute_quote_decision(snap)

    def test_default_max_position_is_300(self):
        cfg = {k: v for k, v in self.base_config.items() if k != "max_position"}
        self.assertEqual(MarketMaker(cfg).max_position, 300)

    def test_quote_decision_flat_position_buys_lot_and_quotes_no_sell(self):
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._seed_pos(0, avg_cost=0.0)
        d = self._decision()
        self.assertEqual(d.buy_qty, 100)
        self.assertEqual(d.sell_qty, 0)
        self.assertIsNone(d.sell_px)
        # Far behind pace (nothing bought at half-session): bid + 0.40*spread.
        self.assertAlmostEqual(d.buy_px, 100.40)

    def test_quote_decision_on_schedule_joins_bid(self):
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._seed_pos(0, avg_cost=0.0)
        self.mm.volume.record_fill("BUY", 200)
        d = self._decision(progress=0.5)
        self.assertAlmostEqual(d.buy_px, 100.00)

    def _working_buy(self, px: float) -> None:
        self.mm.buy_order = LiveOrder(
            order_id=77, side="BUY", price=px, qty=100, status="Submitted"
        )

    def test_quote_decision_does_not_improve_on_own_bid(self):
        """NBBO bid == our working buy: stepping in would chase ourselves."""
        self._seed_pos(0, avg_cost=0.0)
        self._working_buy(100.40)
        self.mm.quote.bid = 100.40
        self.mm.quote.ask = 101.0
        d = self._decision()  # far behind -> engine wants bid + 0.40*spread
        self.assertAlmostEqual(d.buy_px, 100.40)

    def test_quote_decision_does_not_step_above_working_buy_when_bid_below_it(self):
        """Own order momentarily absent from NBBO: still never price above it."""
        self._seed_pos(0, avg_cost=0.0)
        self._working_buy(100.40)
        self.mm.quote.bid = 100.30
        self.mm.quote.ask = 101.0
        d = self._decision()  # engine: 100.30 + 0.28 = 100.58
        self.assertAlmostEqual(d.buy_px, 100.40)

    def test_quote_decision_reprices_up_when_someone_outbids_us(self):
        self._seed_pos(0, avg_cost=0.0)
        self._working_buy(100.40)
        self.mm.quote.bid = 100.50
        self.mm.quote.ask = 101.0
        d = self._decision()  # engine: 100.50 + 0.40*0.50 = 100.70
        self.assertAlmostEqual(d.buy_px, 100.70)

    def test_quote_decision_lowers_buy_when_market_falls_below_working_buy(self):
        self._seed_pos(0, avg_cost=0.0)
        self._working_buy(100.40)
        self.mm.quote.bid = 100.30
        self.mm.quote.ask = 100.35
        d = self._decision()  # engine floors at bid: 100.30 < 100.40 -> follow down
        self.assertAlmostEqual(d.buy_px, 100.30)

    def test_quote_decision_without_working_buy_steps_in_normally(self):
        self._seed_pos(0, avg_cost=0.0)
        self.mm.buy_order = None
        self.mm.quote.bid = 100.40
        self.mm.quote.ask = 101.0
        d = self._decision()
        self.assertAlmostEqual(d.buy_px, 100.64)

    def _working_sell(self, px: float) -> None:
        self.mm.sell_order = LiveOrder(
            order_id=78, side="SELL", price=px, qty=100, status="Submitted",
            remaining=100, total_qty=100,
        )

    def test_quote_decision_does_not_undercut_own_ask(self):
        """NBBO ask == our working sell: stepping down would chase ourselves."""
        self._seed_pos(100, avg_cost=100.0)
        self._working_sell(100.60)
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 100.60
        d = self._decision()  # far behind -> engine wants ask - 0.40*spread = 100.36
        self.assertAlmostEqual(d.sell_px, 100.60)

    def test_quote_decision_does_not_step_below_working_sell_when_ask_above_it(self):
        """Own order momentarily absent from NBBO: still never price below it."""
        self._seed_pos(100, avg_cost=100.0)
        self._working_sell(100.60)
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 100.70
        d = self._decision()  # engine: 100.70 - 0.28 = 100.42
        self.assertAlmostEqual(d.sell_px, 100.60)

    def test_quote_decision_reprices_down_when_someone_undercuts_us(self):
        self._seed_pos(100, avg_cost=100.0)
        self._working_sell(100.60)
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 100.50
        d = self._decision()  # engine: 100.50 - 0.40*0.50 = 100.30
        self.assertAlmostEqual(d.sell_px, 100.30)

    def test_quote_decision_raises_sell_when_market_rises_above_working_sell(self):
        self._seed_pos(100, avg_cost=100.0)
        self._working_sell(100.60)
        self.mm.quote.bid = 100.70
        self.mm.quote.ask = 100.80
        d = self._decision()  # engine: 100.80 - 0.04 = 100.76 > 100.60 -> follow up
        self.assertAlmostEqual(d.sell_px, 100.76)

    def test_quote_decision_sell_never_below_profit_floor(self):
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._seed_pos(100, avg_cost=100.80)
        d = self._decision()
        # Floor = avg_cost + 2*commission + min_profit = 100.84, above the
        # far-behind pacing step of ask - 0.40*spread = 100.60.
        self.assertEqual(d.sell_qty, 100)
        self.assertAlmostEqual(d.sell_px, 100.84)

    def test_quote_decision_caps_buy_qty_at_max_position(self):
        self.mm.max_position = 300
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._seed_pos(250, avg_cost=100.0)
        d = self._decision()
        self.assertEqual(d.buy_qty, 50)

    def test_quote_decision_no_buy_at_position_cap(self):
        self.mm.max_position = 300
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._seed_pos(300, avg_cost=100.0)
        d = self._decision()
        self.assertEqual(d.buy_qty, 0)
        self.assertIsNone(d.buy_px)

    def test_quote_decision_never_sells_more_than_position(self):
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._seed_pos(50, avg_cost=99.0)
        d = self._decision()
        self.assertEqual(d.sell_qty, 50)

    def test_exec_details_update_daily_volume_by_side(self):
        self.mm.maybe_manage_quotes = Mock()
        contract = MockContract()
        contract.symbol = "FDX"
        contract.secType = "STK"
        contract.currency = "USD"
        contract.primaryExchange = "NYSE"

        def execution(side, shares, exec_id):
            e = MagicMock()
            e.side = side
            e.shares = shares
            e.price = 100.0
            e.execId = exec_id
            e.clientId = self.mm.client_id
            return e

        self.mm.execDetails(0, contract, execution("BOT", 60, "x-1"))
        self.mm.execDetails(0, contract, execution("SLD", 25, "x-2"))
        self.assertEqual(self.mm.volume.bought_today(), 60)
        self.assertEqual(self.mm.volume.sold_today(), 25)

    def test_ignore_ledger_logs_flag_on_startup(self):
        cfg = {**self.base_config, "ignore_ledger": True}
        with patch("ibkr_bot_base.build_logger", return_value=MagicMock()) as bl:
            MarketMaker(cfg)
        logger = bl.return_value
        startup = next(
            c
            for c in logger.info.call_args_list
            if c.args and "ignore_ledger=%s" in str(c.args[0])
        )
        self.assertTrue(startup.args[4])

    def test_ignore_ledger_uses_ib_position(self):
        cfg = {**self.base_config, "ignore_ledger": True}
        mm = MarketMaker(cfg)
        seed_ledger_position(mm.ledger, mm, 100, clamp_qty_nonneg=True)
        mm.position("DU123", mm.contract, 1000, 48.22)
        self.assertEqual(mm.position_size, 1000)
        self.assertAlmostEqual(mm.avg_cost, 48.22)
        self.assertEqual(mm.ledger.qty, 100)
        self.assertEqual(mm.max_sellable_qty(), 1000)

    def test_apply_fill_sell_caps_at_position(self):
        """SELL fills cannot reduce position below zero (uses sold, not raw shares)."""
        cfg = {**self.base_config, "ignore_ledger": True}
        mm = MarketMaker(cfg)
        mm.position_size = 50
        mm.avg_cost = 10.0
        with mm.lock:
            mm._apply_fill_to_trading_position("SELL", 100, 12.0)
        self.assertEqual(mm.position_size, 0)
        self.assertEqual(mm.avg_cost, 0.0)
        self.assertAlmostEqual(mm.realized_pnl, 50 * (12.0 - 10.0))

    def test_apply_fill_sell_when_flat(self):
        cfg = {**self.base_config, "ignore_ledger": True}
        mm = MarketMaker(cfg)
        mm.position_size = 0
        mm.avg_cost = 0.0
        with mm.lock:
            mm._apply_fill_to_trading_position("SELL", 100, 12.0)
        self.assertEqual(mm.position_size, 0)
        self.assertEqual(mm.realized_pnl, 0.0)

    def test_default_min_order_size_is_ten(self):
        self.assertEqual(self.mm.min_order_size, 10)

    def test_place_or_replace_skips_below_min_order_size(self):
        self.mm.min_order_size = 10
        self.mm.next_order_id = 1
        self.mm.buy_order = LiveOrder(
            order_id=1, side="BUY", price=50.0, qty=50, status="Submitted"
        )
        self.mm.placeOrder = Mock()
        self.mm.cancelOrder = Mock()
        self.mm.place_or_replace_buy(5, 50.0)
        self.mm.placeOrder.assert_not_called()
        self.mm.cancelOrder.assert_not_called()
        self.assertIsNotNone(self.mm.buy_order)

    def test_is_same_order(self):
        live = LiveOrder(
            order_id=1,
            side="BUY",
            price=10.0,
            qty=100,
            status="Submitted",
            remaining=100,
        )
        self.assertTrue(self.mm.is_same_order(live, "BUY", 100, 10.0))
        self.assertFalse(self.mm.is_same_order(live, "BUY", 99, 10.0))
        self.assertFalse(self.mm.is_same_order(None, "BUY", 100, 10.0))

    def test_can_open_new_long(self):
        self._seed_pos(500)
        self.mm.max_position = 500
        self.assertFalse(self.mm.can_open_new_long())
        self._seed_pos(100)
        self.assertTrue(self.mm.can_open_new_long())

    def test_should_keep_order_prefers_remaining(self):
        inc = LiveOrder(
            order_id=1,
            side="BUY",
            price=10.0,
            qty=100,
            remaining=50,
            status="Submitted",
        )
        cand = LiveOrder(
            order_id=2,
            side="BUY",
            price=10.0,
            qty=100,
            remaining=0,
            status="Filled",
        )
        self.assertTrue(self.mm._should_keep_order(inc, cand))

    def _submit_open_sell(
        self,
        order_id: int,
        qty: int,
        *,
        price: float = 50.0,
        filled: int = 0,
        status: str = "Submitted",
    ) -> None:
        contract = MockContract()
        contract.symbol = self.mm.contract.symbol
        contract.secType = self.mm.contract.secType
        contract.currency = self.mm.contract.currency
        contract.primaryExchange = self.mm.contract.primaryExchange

        order = MockOrder()
        order.action = "SELL"
        order.orderType = "LMT"
        order.totalQuantity = qty
        order.lmtPrice = price
        order.clientId = self.mm.client_id

        state = MagicMock()
        state.filled = filled
        state.remaining = qty - filled
        state.status = status

        self.mm.openOrder(order_id, contract, order, state)

    def test_open_order_adoption_records_all_sells(self):
        self.mm.adoption_phase = True
        self.mm._adoption_seen_sells = []
        self._submit_open_sell(2, 90)
        self._submit_open_sell(10, 74)
        ids = [s.order_id for s in self.mm._adoption_seen_sells]
        self.assertEqual(sorted(ids), [2, 10])

    def test_open_order_end_cancels_orphan_sells_not_adopted(self):
        keeper = LiveOrder(
            order_id=10,
            side="SELL",
            price=45.0,
            qty=74,
            remaining=74,
            total_qty=74,
        )
        orphan = LiveOrder(
            order_id=2,
            side="SELL",
            price=45.0,
            qty=90,
            remaining=90,
            total_qty=90,
        )
        self.mm.sell_order = keeper
        self.mm._adoption_seen_sells = [keeper, orphan]
        with patch.object(self.mm, "_cancel_adopted_extra") as cancel:
            self.mm.openOrderEnd()
        cancel.assert_called_once_with(orphan)
        self.assertEqual(self.mm._adoption_seen_sells, [])
        self.assertFalse(self.mm.adoption_phase)
        self.assertTrue(self.mm.open_orders_snapshot_done)

    def test_open_order_end_does_not_cancel_adopted_sell(self):
        keeper = LiveOrder(
            order_id=10,
            side="SELL",
            price=45.0,
            qty=74,
            remaining=74,
            total_qty=74,
        )
        self.mm.sell_order = keeper
        self.mm._adoption_seen_sells = [keeper]
        with patch.object(self.mm, "_cancel_adopted_extra") as cancel:
            self.mm.openOrderEnd()
        cancel.assert_not_called()
        self.assertEqual(self.mm._adoption_seen_sells, [])

    def test_open_order_end_cancels_all_seen_sells_when_none_adopted(self):
        first = LiveOrder(
            order_id=2,
            side="SELL",
            price=45.0,
            qty=90,
            remaining=90,
            total_qty=90,
        )
        second = LiveOrder(
            order_id=10,
            side="SELL",
            price=45.0,
            qty=74,
            remaining=74,
            total_qty=74,
        )
        self.mm.sell_order = None
        self.mm._adoption_seen_sells = [first, second]
        with patch.object(self.mm, "_cancel_adopted_extra") as cancel:
            self.mm.openOrderEnd()
        self.assertEqual(cancel.call_count, 2)
        cancel.assert_any_call(first)
        cancel.assert_any_call(second)

    def test_startup_resets_adoption_seen_sells(self):
        self.mm._adoption_seen_sells = [
            LiveOrder(order_id=1, side="SELL", price=1.0, qty=1)
        ]
        self.mm.startup()
        self.assertEqual(self.mm._adoption_seen_sells, [])

    def test_other_working_sell_exposure_excludes_amended_order(self):
        self.mm._working_sell_qty_by_order = {2: 90, 10: 74}
        self.assertEqual(self.mm._other_working_sell_exposure(exclude_order_id=10), 90)
        self.assertEqual(self.mm._other_working_sell_exposure(), 164)

    def test_open_order_records_working_sell_exposure(self):
        self.mm.adoption_phase = True
        self._submit_open_sell(10, 74)
        self.assertEqual(self.mm._working_sell_qty_by_order, {10: 74})

    def test_place_or_replace_sell_caps_qty_for_other_working_sells(self):
        self._seed_pos(100)
        self.mm.next_order_id = 500
        self.mm.sell_order = None
        self.mm._working_sell_qty_by_order = {2: 40}
        self.mm.place_or_replace_sell(100, 50.0)
        order = self.mm.placeOrder.call_args[0][2]
        self.assertEqual(order.totalQuantity, 60)

    def test_place_or_replace_sell_amend_excludes_own_order_from_cap(self):
        self._seed_pos(100)
        self.mm.next_order_id = 500
        self.mm.sell_order = LiveOrder(
            order_id=10,
            side="SELL",
            price=50.0,
            qty=60,
            remaining=60,
            total_qty=60,
        )
        self.mm._working_sell_qty_by_order = {10: 60}
        self.mm.place_or_replace_sell(80, 50.0)
        order = self.mm.placeOrder.call_args[0][2]
        self.assertEqual(order.totalQuantity, 80)

    def test_place_or_replace_sell_skips_when_other_sells_cover_position(self):
        self._seed_pos(74)
        self.mm.next_order_id = 500
        self.mm.sell_order = None
        self.mm._working_sell_qty_by_order = {2: 90}
        self.mm.place_or_replace_sell(74, 50.0)
        self.mm.placeOrder.assert_not_called()

    def test_startup_clears_working_sell_exposure_registry(self):
        self.mm._working_sell_qty_by_order = {2: 90}
        self.mm.startup()
        self.assertEqual(self.mm._working_sell_qty_by_order, {})

    def test_open_order_post_adoption_cancels_untracked_sell(self):
        self.mm.adoption_phase = False
        self.mm.sell_order = LiveOrder(
            order_id=10,
            side="SELL",
            price=50.0,
            qty=74,
            remaining=74,
            total_qty=74,
        )
        with patch("market_maker.safe_cancel_order") as cancel:
            self._submit_open_sell(2, 90)
        cancel.assert_called_once_with(self.mm, 2)
        self.assertEqual(self.mm.sell_order.order_id, 10)

    def test_open_order_post_adoption_keeps_tracked_sell(self):
        self.mm.adoption_phase = False
        self.mm.sell_order = LiveOrder(
            order_id=10,
            side="SELL",
            price=50.0,
            qty=74,
            remaining=74,
            total_qty=74,
        )
        with patch("market_maker.safe_cancel_order") as cancel:
            self._submit_open_sell(10, 60)
        cancel.assert_not_called()
        self.assertEqual(self.mm.sell_order.qty, 60)

    def test_open_order_post_adoption_cancels_sell_when_none_tracked(self):
        self.mm.adoption_phase = False
        self.mm.sell_order = None
        with patch("market_maker.safe_cancel_order") as cancel:
            self._submit_open_sell(2, 90)
        cancel.assert_called_once_with(self.mm, 2)

    def test_open_order_post_adoption_skips_cancel_of_filled_orphan_sell(self):
        self.mm.adoption_phase = False
        self.mm.sell_order = LiveOrder(
            order_id=10, side="SELL", price=50.0, qty=74, remaining=74, total_qty=74
        )
        with patch("market_maker.safe_cancel_order") as cancel:
            self._submit_open_sell(2, 90, status="Filled", filled=90)
        cancel.assert_not_called()

    def test_open_order_post_adoption_skips_cancel_of_pending_cancel_orphan(self):
        self.mm.adoption_phase = False
        self.mm.sell_order = LiveOrder(
            order_id=10, side="SELL", price=50.0, qty=74, remaining=74, total_qty=74
        )
        with patch("market_maker.safe_cancel_order") as cancel:
            self._submit_open_sell(2, 90, status="PendingCancel")
        cancel.assert_not_called()

    def test_cancel_live_order_skips_ib_cancel_when_already_filled(self):
        live = LiveOrder(
            order_id=7, side="BUY", price=48.0, qty=100, status="Filled"
        )
        self.mm.buy_order = live
        with patch("market_maker.safe_cancel_order") as cancel:
            self.mm.cancel_live_order(live)
        cancel.assert_not_called()
        self.assertIsNone(self.mm.buy_order)

    def test_cancel_live_order_skips_ib_cancel_when_pending_cancel(self):
        live = LiveOrder(
            order_id=8, side="SELL", price=50.0, qty=50, status="PendingCancel"
        )
        self.mm.sell_order = live
        self.mm._working_sell_qty_by_order[8] = 50
        with patch("market_maker.safe_cancel_order") as cancel:
            self.mm.cancel_live_order(live)
        cancel.assert_not_called()
        self.assertIsNone(self.mm.sell_order)
        self.assertNotIn(8, self.mm._working_sell_qty_by_order)

    def test_cancel_live_order_still_cancels_submitted(self):
        live = LiveOrder(
            order_id=9, side="BUY", price=48.0, qty=100, status="Submitted"
        )
        self.mm.buy_order = live
        with patch("market_maker.safe_cancel_order") as cancel:
            self.mm.cancel_live_order(live)
        cancel.assert_called_once_with(self.mm, 9)
        self.assertIsNone(self.mm.buy_order)

    # --- hard cross guard at the placement layer -------------------------
    # NBBO 100.00/101.00, mid_delta 0.01 -> self-trade clamps are buy<=100.49,
    # sell>=100.51; the open orders below sit inside those so only the hard
    # guard decides.

    def _arm_placement(self) -> None:
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        self._sync_paired_nbbo_from_quote()
        self.mm.next_order_id = 900
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)

    def _open_sell(self, px: float, oid: int = 41) -> LiveOrder:
        live = LiveOrder(
            order_id=oid, side="SELL", price=px, qty=100, status="Submitted",
            remaining=100, total_qty=100,
        )
        self.mm.sell_order = live
        return live

    def _open_buy(self, px: float, oid: int = 42) -> LiveOrder:
        live = LiveOrder(order_id=oid, side="BUY", price=px, qty=100, status="Submitted")
        self.mm.buy_order = live
        return live

    def test_buy_at_open_sell_price_is_refused_not_clamped(self):
        self._arm_placement()
        self._seed_pos(0, avg_cost=0.0)
        self._open_sell(100.30)
        self.mm.place_or_replace_buy(100, 100.30)
        self.mm.placeOrder.assert_not_called()
        self.assertIsNone(self.mm.buy_order)
        self.mm.logger.warning.assert_called()

    def test_buy_above_open_sell_is_refused(self):
        self._arm_placement()
        self._seed_pos(0, avg_cost=0.0)
        self._open_sell(100.30)
        self.mm.place_or_replace_buy(100, 100.45)
        self.mm.placeOrder.assert_not_called()
        self.assertIsNone(self.mm.buy_order)

    def test_buy_one_tick_below_open_sell_is_placed(self):
        self._arm_placement()
        self._seed_pos(0, avg_cost=0.0)
        self._open_sell(100.30)
        self.mm.place_or_replace_buy(100, 100.29)
        self.mm.placeOrder.assert_called_once()
        self.assertAlmostEqual(self.mm.buy_order.price, 100.29)

    def test_sell_at_open_buy_price_is_refused_not_clamped(self):
        self._arm_placement()
        self._seed_pos(100, avg_cost=100.0)
        self._open_buy(100.70)
        self.mm.place_or_replace_sell(100, 100.70)
        self.mm.placeOrder.assert_not_called()
        self.assertIsNone(self.mm.sell_order)
        self.mm.logger.warning.assert_called()

    def test_sell_below_open_buy_is_refused(self):
        self._arm_placement()
        self._seed_pos(100, avg_cost=100.0)
        self._open_buy(100.70)
        self.mm.place_or_replace_sell(100, 100.60)
        self.mm.placeOrder.assert_not_called()
        self.assertIsNone(self.mm.sell_order)

    def test_sell_one_tick_above_open_buy_is_placed(self):
        self._arm_placement()
        self._seed_pos(100, avg_cost=100.0)
        self._open_buy(100.70)
        self.mm.place_or_replace_sell(100, 100.71)
        self.mm.placeOrder.assert_called_once()
        self.assertAlmostEqual(self.mm.sell_order.price, 100.71)

    def test_crossing_buy_replace_keeps_safe_working_buy(self):
        """Refusing the new price must not disturb a legal resting order."""
        self._arm_placement()
        self._seed_pos(0, avg_cost=0.0)
        self._open_sell(100.30)
        prior = self._open_buy(100.20)
        with patch("market_maker.safe_cancel_order") as cancel:
            self.mm.place_or_replace_buy(100, 100.35)
        self.mm.placeOrder.assert_not_called()
        cancel.assert_not_called()
        self.assertIs(self.mm.buy_order, prior)

    def test_crossing_buy_replace_cancels_working_buy_that_also_crosses(self):
        """If the resting buy itself sits at/above the open sell, pull it."""
        self._arm_placement()
        self._seed_pos(0, avg_cost=0.0)
        self._open_sell(100.30)
        self._open_buy(100.30, oid=42)
        with patch("market_maker.safe_cancel_order") as cancel:
            self.mm.place_or_replace_buy(100, 100.35)
        self.mm.placeOrder.assert_not_called()
        cancel.assert_called_once_with(self.mm, 42)
        self.assertIsNone(self.mm.buy_order)

    def test_place_or_replace_sell_sets_tracked_order_before_place_order(self):
        self._seed_pos(100)
        self.mm.next_order_id = 500
        self.mm.sell_order = None

        def capture_place(oid, contract, order):
            self.assertIsNotNone(self.mm.sell_order)
            self.assertEqual(self.mm.sell_order.order_id, oid)

        self.mm.placeOrder = Mock(side_effect=capture_place)
        self.mm.place_or_replace_sell(50, 50.0)

    def test_should_keep_sell_adoption_prefers_larger_working_size(self):
        self._seed_pos(200)
        small = LiveOrder(
            order_id=1,
            side="SELL",
            price=50.0,
            qty=100,
            status="Submitted",
            filled=0,
            remaining=100,
        )
        big = LiveOrder(
            order_id=2,
            side="SELL",
            price=50.0,
            qty=200,
            status="Submitted",
            filled=0,
            remaining=200,
        )
        self.assertTrue(self.mm._should_keep_sell_adoption(big, small))
        self.assertFalse(self.mm._should_keep_sell_adoption(small, big))

    def test_needs_quote_despite_nbbo_throttle_no_sell_long(self):
        self._seed_pos(150)
        self.mm.sell_order = None
        self.assertTrue(self.mm._needs_quote_despite_nbbo_throttle())

    def test_needs_quote_despite_nbbo_throttle_undersized_sell(self):
        self._seed_pos(200)
        self.mm.sell_order = LiveOrder(
            order_id=3,
            side="SELL",
            price=50.0,
            qty=80,
            status="Submitted",
            filled=0,
            remaining=80,
        )
        self.assertTrue(self.mm._needs_quote_despite_nbbo_throttle())

    def test_needs_quote_despite_nbbo_throttle_ok_when_sell_covers_position(self):
        self._seed_pos(200)
        self.mm.sell_order = LiveOrder(
            order_id=3,
            side="SELL",
            price=50.0,
            qty=200,
            status="Submitted",
            filled=0,
            remaining=200,
        )
        self.assertFalse(self.mm._needs_quote_despite_nbbo_throttle())

    def test_maybe_manage_quotes_bypasses_throttle_when_long_without_working_sell(self):
        ts = 3_000_000.0
        self.mm.connected_flag = True
        self.mm.shutdown_flag = False
        self.mm.open_orders_snapshot_done = True
        self._seed_pos(200, avg_cost=48.0)
        self.mm.sell_order = None
        self.mm.quote.bid = 50.0
        self.mm.quote.ask = 51.0
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 100
        self.mm.quote.last_update_ts = ts
        self.mm._note_nbbo_ok(ts - 200.0)  # confirmed NBBO (live feed, bid held)
        self.mm._note_nbbo_ok(ts - 1.0)
        self.mm._note_nbbo_ok(ts)
        self.mm.quote_refresh_seconds = 3.0
        self.mm._nbbo_throttle = NbboThrottle(3.0, clock=lambda: ts)
        self.mm._nbbo_throttle.mark_ran((50.0, 51.0, 100, 100))
        self.mm._nbbo_throttle._last_run_ts = ts - 0.5
        self.mm.next_order_id = 7001

        self.mm.place_or_replace_buy = Mock()
        self.mm.place_or_replace_sell = Mock()

        with patch("market_maker.time.time", return_value=ts), patch(
            "market_maker.session_progress_fraction", return_value=0.5
        ):
            self.mm.maybe_manage_quotes(force=False)

        self.mm.place_or_replace_sell.assert_called_once()
        sell_qty, _ = self.mm.place_or_replace_sell.call_args[0]
        self.assertEqual(sell_qty, 200)
        self.mm.place_or_replace_buy.assert_called_once()
        buy_qty, _ = self.mm.place_or_replace_buy.call_args[0]
        self.assertGreater(buy_qty, 0)

    def test_safe_cancel_order_fallback_after_order_cancel_typeerror(self):
        from ibkr_app_support import safe_cancel_order

        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        self.mm.cancelOrder = Mock(side_effect=[TypeError(), None])
        safe_cancel_order(self.mm, 42)
        self.assertEqual(self.mm.cancelOrder.call_count, 2)

    def test_safe_cancel_order_skips_when_not_connected(self):
        from ibkr_app_support import safe_cancel_order

        self.mm.isConnected = Mock(return_value=False)
        self.mm.cancelOrder = Mock()
        safe_cancel_order(self.mm, 99)
        self.mm.cancelOrder.assert_not_called()

    def test_safe_cancel_order_skips_when_server_version_none(self):
        from ibkr_app_support import safe_cancel_order

        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=None)
        self.mm.cancelOrder = Mock()
        safe_cancel_order(self.mm, 99)
        self.mm.cancelOrder.assert_not_called()

    def test_sell_amend_total_quantity_includes_filled(self):
        """Partially filled sells need totalQuantity = filled + desired remaining."""
        self._seed_pos(116)
        self.mm.sell_order = LiveOrder(
            order_id=513,
            side="SELL",
            price=48.42,
            qty=32,
            status="Submitted",
            filled=84,
            remaining=32,
        )
        self.mm.placeOrder = Mock()
        self.mm.place_or_replace_sell(116, 48.42)
        order = self.mm.placeOrder.call_args[0][2]
        self.assertEqual(order.totalQuantity, 200)
        self.assertEqual(self.mm.sell_order.remaining, 116)
        self.assertEqual(self.mm.sell_order.filled, 84)

    def test_place_or_replace_sell_reuses_order_id_when_price_changes(self):
        """IB modifies a limit in place when placeOrder uses the same order id (no cancel/replace)."""
        self.mm.next_order_id = 500
        self._seed_pos(218)
        self.mm.buy_order = None
        self.mm.sell_order = None
        self.mm.placeOrder = Mock()
        self.mm.cancelOrder = Mock()
        self.mm.place_or_replace_sell(218, 50.70)
        self.mm.place_or_replace_sell(218, 50.69)
        self.assertEqual(self.mm.sell_order.order_id, 500)
        self.assertEqual(self.mm.placeOrder.call_count, 2)
        oids = [c[0][0] for c in self.mm.placeOrder.call_args_list]
        self.assertEqual(oids, [500, 500])
        self.mm.cancelOrder.assert_not_called()

    def test_place_or_replace_logs_every_sent_one_tick_modification(self):
        """Every modification sent to IB is logged, one-tick moves included.
        Dec 2026: silent one-tick modifies hid the phantom-buy bug for months."""
        self.mm.next_order_id = 1
        self.mm.quote.bid = 45.01
        self.mm.quote.ask = 46.00
        self.mm.place_or_replace_buy(100, 45.01)
        with patch.object(self.mm.logger, "info") as info:
            self.mm.place_or_replace_buy(100, 45.02)
            self.mm.place_or_replace_buy(100, 45.01)
        price_change_msgs = [
            c for c in info.call_args_list if c[0] and "Order price change" in c[0][0]
        ]
        self.assertEqual(len(price_change_msgs), 2)
        self.assertEqual(self.mm.placeOrder.call_count, 3)

    def test_place_or_replace_float_noise_is_neither_sent_nor_logged(self):
        self.mm.next_order_id = 1
        self.mm.place_or_replace_buy(100, 45.01)
        with patch.object(self.mm.logger, "info") as info:
            self.mm.place_or_replace_buy(100, 45.01 + 1e-7)
        self.assertEqual(self.mm.placeOrder.call_count, 1)
        self.assertFalse(
            any(c[0] and "Order price change" in c[0][0] for c in info.call_args_list)
        )

    # --- lower-only buy deadband ---------------------------------------------

    def test_buy_lower_deadband_config(self):
        self.assertEqual(self.mm.buy_lower_deadband_ticks, 0)
        mm = MarketMaker({**self.base_config, "buy_lower_deadband_ticks": 1})
        self.assertEqual(mm.buy_lower_deadband_ticks, 1)
        with self.assertRaises(ValueError):
            MarketMaker({**self.base_config, "buy_lower_deadband_ticks": -1})

    def test_buy_lower_deadband_skips_small_lowering_keeps_raises(self):
        self.mm.buy_lower_deadband_ticks = 1
        self.mm.next_order_id = 1
        self.mm.place_or_replace_buy(100, 28.45)
        self.assertEqual(self.mm.placeOrder.call_count, 1)
        # One tick lower: inside the deadband, nothing sent, price unchanged.
        self.mm.place_or_replace_buy(100, 28.44)
        self.assertEqual(self.mm.placeOrder.call_count, 1)
        self.assertAlmostEqual(self.mm.buy_order.price, 28.45)
        # One tick higher: a raise is never absorbed (tick ladder).
        self.mm.place_or_replace_buy(100, 28.46)
        self.assertEqual(self.mm.placeOrder.call_count, 2)
        self.assertAlmostEqual(self.mm.buy_order.price, 28.46)
        # Two ticks lower: beyond the deadband, sent.
        self.mm.place_or_replace_buy(100, 28.44)
        self.assertEqual(self.mm.placeOrder.call_count, 3)
        self.assertAlmostEqual(self.mm.buy_order.price, 28.44)

    def test_buy_lower_deadband_zero_sends_every_tick(self):
        self.mm.buy_lower_deadband_ticks = 0
        self.mm.next_order_id = 1
        self.mm.place_or_replace_buy(100, 28.45)
        self.mm.place_or_replace_buy(100, 28.44)
        self.assertEqual(self.mm.placeOrder.call_count, 2)

    def test_buy_lower_deadband_does_not_apply_to_sells(self):
        self.mm.buy_lower_deadband_ticks = 1
        self.mm.next_order_id = 1
        self._seed_pos(100)
        self.mm.place_or_replace_sell(100, 29.10)
        self.mm.place_or_replace_sell(100, 29.11)
        self.assertEqual(self.mm.placeOrder.call_count, 2)

    def test_place_or_replace_logs_multi_tick_price_change(self):
        self.mm.next_order_id = 1
        self.mm.place_or_replace_buy(100, 45.01)
        with patch.object(self.mm.logger, "info") as info:
            self.mm.place_or_replace_buy(100, 45.03)
        price_change_msgs = [
            c for c in info.call_args_list if c[0] and "Order price change" in c[0][0]
        ]
        self.assertEqual(len(price_change_msgs), 1)

    def test_tick_price_updates_quote(self):
        self.mm.market_data_req_id = 1001
        with patch.object(self.mm, "maybe_manage_quotes"):
            self.mm.tickPrice(1001, 1, 50.25, Mock())
            self.mm.tickPrice(1001, 2, 50.75, Mock())
            self.mm._nbbo.flush_commit()
        self.assertEqual(self.mm.quote.bid, 50.25)
        self.assertEqual(self.mm.quote.ask, 50.75)

    def test_tick_size_triggers_maybe_manage_quotes(self):
        """NBBO size-only updates can flip tick-improve depth (e.g. ask_sz 200→300); must rerun."""
        self.mm.market_data_req_id = 1001
        self.mm.quote.bid = 50.05
        self.mm.quote.ask = 50.70
        self.mm.quote.bid_size = 200
        self.mm.quote.ask_size = 200
        with patch.object(self.mm, "maybe_manage_quotes") as mmq:
            self.mm.tickSize(1001, 0, 100)
        mmq.assert_called_once()
        self.assertEqual(self.mm.quote.bid_size, 100)

    def test_tick_size_does_not_log_when_log_bid_ask_ticks_enabled(self):
        self.mm.log_bid_ask_ticks = True
        self.mm.market_data_req_id = 1001
        self.mm.quote.bid = 50.05
        self.mm.quote.ask = 50.70
        with patch.object(self.mm, "maybe_manage_quotes"):
            with patch.object(self.mm.logger, "info") as info:
                self.mm.tickSize(1001, 0, 100)
        info.assert_not_called()

    def test_coalesced_nbbo_logs_only_on_price_change(self):
        self.mm.log_bid_ask_ticks = True
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 200
        with patch.object(self.mm, "maybe_manage_quotes"):
            with patch.object(self.mm.logger, "info") as info:
                self.mm._on_coalesced_nbbo(50.05, 50.70)
                self.mm._on_coalesced_nbbo(50.05, 50.70)
                self.mm.quote.bid_size = 500
                self.mm._on_coalesced_nbbo(50.05, 50.70)
                self.mm._on_coalesced_nbbo(50.06, 50.70)
        coalesced = [
            c
            for c in info.call_args_list
            if c.args and str(c.args[0]).startswith("NBBO coalesced")
        ]
        self.assertEqual(len(coalesced), 2)
        self.assertIn("50.05", coalesced[0].args[0])
        self.assertIn("50.06", coalesced[1].args[0])

    def test_tick_size_refreshes_staleness_timestamps_when_nbbo_valid(self):
        """Stale checks use last_update_ts / last_nbbo_ok_ts; size-only ticks must refresh them."""
        self.mm.market_data_req_id = 1001
        self.mm.max_market_stale_seconds = 60.0
        self.mm.quote.bid = 50.05
        self.mm.quote.ask = 50.66
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 200
        self.mm.quote.last_update_ts = 1_000_000.0
        self.mm.last_nbbo_ok_ts = 1_000_000.0
        self._sync_paired_nbbo_from_quote()
        with patch.object(self.mm, "maybe_manage_quotes"):
            with patch("market_maker.time.time", return_value=2_000_000.0):
                self.mm.tickSize(1001, 3, 400)
        self.assertEqual(self.mm.quote.last_update_ts, 2_000_000.0)
        self.assertEqual(self.mm.last_nbbo_ok_ts, 2_000_000.0)
        with patch("market_maker.time.time", return_value=2_000_030.0):
            self.assertIsNone(self.mm.market_invalid_reason())

    def test_order_status_clears_buy_on_terminal(self):
        self.mm.buy_order = LiveOrder(
            order_id=10,
            side="BUY",
            price=1.0,
            qty=100,
            status="Submitted",
            remaining=100,
        )
        self.mm.orderStatus(
            10,
            "Filled",
            100,
            0,
            1.0,
            0,
            0,
            0.0,
            self.mm.client_id,
            "",
            0.0,
        )
        self.assertIsNone(self.mm.buy_order)

    # --- IB-side cancels must not leave a phantom tracked order -------------
    # Dec 2026: IB cancelled resting buys (202 suppressed); orderStatus
    # Cancelled arrived with remaining=100, the bot kept modifying a dead id
    # (103 Duplicate order id) for up to 1h48m with no bid in the market.

    def _track_buy(self, oid=10, px=28.45, qty=100):
        self.mm.buy_order = LiveOrder(
            order_id=oid, side="BUY", price=px, qty=qty,
            status="Submitted", remaining=qty,
        )

    def _track_sell(self, oid=11, px=29.10, qty=100):
        self.mm.sell_order = LiveOrder(
            order_id=oid, side="SELL", price=px, qty=qty,
            status="Submitted", remaining=qty, total_qty=qty,
        )
        self.mm._note_working_sell_qty(oid, qty, status="Submitted")

    def _status(self, oid, status, remaining):
        self.mm.orderStatus(
            oid, status, 0, remaining, 0.0, 0, 0, 0.0, self.mm.client_id, "", 0.0
        )

    def _ib_error(self, oid, code, text=""):
        self.mm.error(oid, 0, code, text, "")

    def _log_lines(self, level):
        return [c.args[0] % c.args[1:] for c in getattr(self.mm.logger, level).call_args_list]

    def test_order_status_cancelled_with_remaining_clears_buy(self):
        self._track_buy()
        self._status(10, "Cancelled", remaining=100)
        self.assertIsNone(self.mm.buy_order)

    def test_order_status_api_cancelled_and_inactive_clear_tracked_orders(self):
        self._track_buy(oid=10)
        self._status(10, "ApiCancelled", remaining=100)
        self.assertIsNone(self.mm.buy_order)
        self._track_sell(oid=11)
        self._status(11, "Inactive", remaining=100)
        self.assertIsNone(self.mm.sell_order)
        self.assertEqual(self.mm._other_working_sell_exposure(), 0)

    def test_order_status_ib_cancel_of_tracked_order_is_logged(self):
        self._track_buy(oid=10, px=28.45)
        self._status(10, "Cancelled", remaining=100)
        lines = [l for l in self._log_lines("warning") if "id=10" in l]
        self.assertEqual(len(lines), 1)
        self.assertIn("Cancelled", lines[0])
        self.assertIn("BUY", lines[0])

    def test_order_status_cancelled_for_untracked_order_is_quiet(self):
        self._status(99, "Cancelled", remaining=100)
        self.assertFalse(any("id=99" in l for l in self._log_lines("warning")))

    def test_order_status_submitted_keeps_buy(self):
        self._track_buy()
        self._status(10, "Submitted", remaining=100)
        self.assertIsNotNone(self.mm.buy_order)

    def test_error_103_duplicate_order_id_drops_tracked_buy(self):
        self._track_buy(oid=1108)
        self._ib_error(1108, 103, "Duplicate order id: 1108")
        self.assertIsNone(self.mm.buy_order)
        lines = [l for l in self._log_lines("warning") if "id=1108" in l and "103" in l]
        self.assertEqual(len(lines), 1)

    def test_error_10147_not_found_drops_tracked_sell(self):
        self._track_sell(oid=1161)
        self._ib_error(1161, 10147, "OrderId 1161 that needs to be cancelled is not found.")
        self.assertIsNone(self.mm.sell_order)
        self.assertEqual(self.mm._other_working_sell_exposure(), 0)

    def test_error_201_rejected_drops_tracked_buy(self):
        self._track_buy(oid=1157)
        self._ib_error(
            1157, 201,
            "Order rejected - reason:Order has been cancelled already, too late to replace",
        )
        self.assertIsNone(self.mm.buy_order)

    def test_error_202_ib_cancel_drops_tracked_buy_and_logs_reason(self):
        self._track_buy(oid=1172)
        self._ib_error(1172, 202, "Order Canceled - reason:Some IB reason")
        self.assertIsNone(self.mm.buy_order)
        lines = [l for l in self._log_lines("warning") if "id=1172" in l]
        self.assertEqual(len(lines), 1)
        self.assertIn("Some IB reason", lines[0])

    def test_error_202_for_our_own_cancel_is_quiet(self):
        # cancel_live_order clears tracking before IB echoes 202.
        self._ib_error(1172, 202, "Order Canceled - reason:")
        self.assertFalse(any("id=1172" in l for l in self._log_lines("warning")))

    def test_error_for_other_req_id_or_code_keeps_tracked_orders(self):
        self._track_buy(oid=10)
        self._track_sell(oid=11)
        self._ib_error(10, 399, "Order Message: Warning: your order will not be placed at the exchange until...")
        self._ib_error(12, 103, "Duplicate order id: 12")
        self._ib_error(-1, 2104, "Market data farm connection is OK")
        self.assertIsNotNone(self.mm.buy_order)
        self.assertIsNotNone(self.mm.sell_order)

    def test_maybe_manage_quotes_skips_when_disconnected(self):
        self.mm.connected_flag = False
        self.mm.open_orders_snapshot_done = True
        with patch.object(self.mm, "place_or_replace_buy") as pb, patch.object(
            self.mm, "place_or_replace_sell"
        ) as ps:
            self.mm.maybe_manage_quotes(force=True)
            pb.assert_not_called()
            ps.assert_not_called()

    def test_maybe_manage_quotes_runs_when_only_nbbo_size_changes_inside_throttle_window(self):
        """Old behavior throttled whenever dt < quote_refresh_seconds (unconditional return).

        That skipped a full quote cycle when only NBBO *sizes* changed (e.g. ask_sz 100→300)
        with the same bid/ask prices, so tick-improve never stepped a sell from 50.77 to 50.76.

        New behavior throttles only if (bid, ask, bid_sz, ask_sz) equals the snapshot from the
        last Quote decision; a size-only change must re-run."""
        ts = 2_000_000.0
        self.mm.connected_flag = True
        self.mm.shutdown_flag = False
        self.mm.open_orders_snapshot_done = True
        self._seed_pos(218, avg_cost=50.64)
        self.mm.quote.bid = 50.0
        self.mm.quote.ask = 50.77
        self.mm.quote.bid_size = 100
        self.mm.quote.ask_size = 300
        self.mm.quote.last_update_ts = ts
        self.mm.quote_refresh_seconds = 3.0
        self.mm._nbbo_throttle = NbboThrottle(3.0, clock=lambda: ts)
        self.mm._nbbo_throttle.mark_ran((50.0, 50.77, 100, 100))
        self.mm._nbbo_throttle._last_run_ts = ts - 0.5
        self.mm.next_order_id = 9001

        self.mm.place_or_replace_buy = Mock()
        self.mm.place_or_replace_sell = Mock()

        with patch("market_maker.time.time", return_value=ts), patch(
            "market_maker.session_progress_fraction", return_value=0.5
        ):
            self.mm.maybe_manage_quotes(force=False)

        self.mm.place_or_replace_sell.assert_called_once()
        sell_qty, sell_px = self.mm.place_or_replace_sell.call_args[0]
        self.assertEqual(sell_qty, 218)
        # Profit floor: avg_cost 50.64 + 0.01 round-trip commission + 0.03
        # minimum profit = 50.68 (the far-behind pacing step is lower).
        self.assertAlmostEqual(sell_px, 50.68)
        self.assertLessEqual(sell_px, 50.77)
        self.mm.place_or_replace_buy.assert_called_once()

    def test_maybe_manage_quotes_places_buy_when_flat(self):
        self.mm.connected_flag = True
        self.mm.shutdown_flag = False
        self.mm.open_orders_snapshot_done = True
        self.mm.next_order_id = 9001
        self.mm.quote.bid = 100.0
        self.mm.quote.ask = 101.0
        now = 1_000_000.0
        self.mm.quote.last_update_ts = now
        self._seed_pos(0, avg_cost=0.0)
        self.mm.last_quote_eval = 0.0
        with patch("market_maker.time.time", return_value=now), patch.object(
            self.mm, "place_or_replace_buy"
        ) as pb, patch.object(self.mm, "place_or_replace_sell") as ps:
            self.mm.maybe_manage_quotes(force=True)
            pb.assert_called_once()
            ps.assert_called_once()

    def test_on_api_ready_runs_startup_on_every_connection(self):
        self.mm.startup = Mock()
        self.mm.on_api_ready(42)
        self.mm.on_api_ready(43)
        self.assertEqual(self.mm.startup.call_count, 2)
        self.assertTrue(self.mm.connected_flag)
        self.assertTrue(self.mm.started)

    def test_connection_closed_clears_connected_without_shutdown(self):
        self.mm.connected_flag = True
        self.mm.shutdown_flag = False
        self.mm._api_ready = True
        self.mm.connectionClosed()
        self.assertFalse(self.mm.connected_flag)
        self.assertFalse(self.mm.api_ready)
        self.assertFalse(self.mm.shutdown_flag)

    def test_stop_cancels_open_orders_when_flag_true(self):
        self.mm.cancel_open_orders_on_shutdown = True
        self.mm.buy_order = LiveOrder(order_id=1, side="BUY", price=10.0, qty=100)
        self.mm.sell_order = LiveOrder(order_id=2, side="SELL", price=11.0, qty=50)
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        with patch.object(self.mm, "cancel_live_order") as cancel:
            self.mm.stop()
            self.assertEqual(cancel.call_count, 2)

    def test_stop_skips_cancel_when_flag_false(self):
        self.mm.cancel_open_orders_on_shutdown = False
        self.mm.buy_order = LiveOrder(order_id=1, side="BUY", price=10.0, qty=100)
        self.mm.sell_order = LiveOrder(order_id=2, side="SELL", price=11.0, qty=50)
        self.mm.isConnected = Mock(return_value=True)
        self.mm.serverVersion = Mock(return_value=157)
        with patch.object(self.mm, "cancel_live_order") as cancel:
            self.mm.stop()
            cancel.assert_not_called()


class TestArgParser(unittest.TestCase):
    def test_build_arg_parser_defaults(self):
        parser = build_arg_parser()
        args = parser.parse_args([])
        self.assertEqual(str(args.config), str(Path("config") / "market_maker.json"))

    def test_parse_overrides(self):
        parser = build_arg_parser()
        args = parser.parse_args(
            [
                "--symbol",
                "XYZ",
                "--port",
                "7497",
                "--base_qty",
                "50",
                "--mid_delta=0.02",
            ]
        )
        self.assertEqual(args.symbol, "XYZ")
        self.assertEqual(args.port, 7497)
        self.assertEqual(args.base_qty, 50)
        self.assertEqual(args.mid_delta, 0.02)

    def test_parse_new_strategy_args(self):
        parser = build_arg_parser()
        args = parser.parse_args(
            [
                "--daily_volume_target",
                "500",
                "--min_profit_per_share",
                "0.05",
                "--commission_per_share",
                "0.004",
            ]
        )
        self.assertEqual(args.daily_volume_target, 500)
        self.assertAlmostEqual(args.min_profit_per_share, 0.05)
        self.assertAlmostEqual(args.commission_per_share, 0.004)

    def test_removed_legacy_strategy_args_rejected(self):
        parser = build_arg_parser()
        for legacy in (
            ["--inside_improve", "0.1"],
            ["--inventory_penalty_per_100", "0.05"],
            ["--min_inventory_before_offering", "100"],
        ):
            with self.subTest(arg=legacy[0]), patch("sys.stderr"), \
                    self.assertRaises(SystemExit):
                parser.parse_args(legacy)


if __name__ == "__main__":
    unittest.main()
