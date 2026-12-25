"""Tests for the MM-buy / PEG-BEST-sell hybrid bot."""

from __future__ import annotations

import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

from tests.ibapi_mocks import MockContract, install_ibapi_mocks
from tests.ledger_test_helpers import init_test_ledgers_dir

install_ibapi_mocks(ticktype=False, order_cancel=True, peg_best_constants=True)

from ibkr_app_support import seed_ledger_position  # noqa: E402
from mm_peg_best import MmPegBest, build_arg_parser  # noqa: E402
from market_maker import LiveOrder  # noqa: E402

_SESSION_CFG = {
    "market_timezone": "America/New_York",
    "market_open_hour": 9,
    "market_open_minute": 30,
    "market_close_hour": 16,
}


class TestMmPegBest(unittest.TestCase):
    def setUp(self):
        self._log_patcher = patch(
            "ibkr_bot_base.build_logger", return_value=MagicMock()
        )
        self._log_patcher.start()
        self.addCleanup(self._log_patcher.stop)

        self.ledgers_dir = init_test_ledgers_dir(self)
        self.base_config = {
            "ledgers_dir": self.ledgers_dir,
            "symbol": "OZ",
            "sec_type": "STK",
            "currency": "USD",
            "exchange": "SMART",
            "primary_exchange": "AMEX",
            "console": False,
            "base_qty": 100,
            "max_position": 300,
            "min_spread": 0.05,
            "quote_refresh_seconds": 3.0,
            "max_market_stale_seconds": 60.0,
            "mid_delta": 0.01,
            "price_round_digits": 2,
            "tif": "DAY",
            "sell_limit_multiplier": 0.98,
            "min_compete_size": 50,
            "mid_offset_whole": -0.01,
            "mid_offset_half": -0.005,
            "post_to_ats_seconds": 1,
            "peg_exchange": "IBKRATS",
            "client_id": 5,
            **_SESSION_CFG,
        }
        self.bot = MmPegBest(self.base_config)
        self._session_open_patcher = patch(
            "market_maker.regular_session_open", return_value=True
        )
        self._session_open_patcher.start()
        self.addCleanup(self._session_open_patcher.stop)
        self._progress_patcher = patch(
            "market_maker.session_progress_fraction", return_value=0.5
        )
        self._progress_patcher.start()
        self.addCleanup(self._progress_patcher.stop)

        self.bot.cancelOrder = Mock()
        self.bot.placeOrder = Mock()
        self.bot.reqMarketDataType = Mock()
        self.bot.reqContractDetails = Mock()
        self.bot.reqPositions = Mock()
        self.bot.reqOpenOrders = Mock()
        self.bot.reqAllOpenOrders = Mock()
        self.bot.reqAutoOpenOrders = Mock()
        self.bot.reqMktData = Mock()
        self.bot.disconnect = Mock()
        self.bot.cancelMktData = Mock()
        self.bot.next_order_id = 1000
        self.bot.connected_flag = True
        self.bot.shutdown_flag = False
        self.bot.open_orders_snapshot_done = True

    def _seed_pos(self, qty: int, avg_cost: float = 47.55) -> None:
        seed_ledger_position(
            self.bot.ledger,
            self.bot,
            qty,
            qty_attr="position_size",
            avg_attr="avg_cost",
            avg_cost=avg_cost,
            clamp_qty_nonneg=True,
        )

    def _set_nbbo(self, bid: float = 48.0, ask: float = 48.40, ts: float = 3_000_000.0):
        self.bot.quote.bid = bid
        self.bot.quote.ask = ask
        self.bot.quote.bid_size = 100
        self.bot.quote.ask_size = 100
        self.bot.quote.last_update_ts = ts
        self.bot._nbbo.bid = bid
        self.bot._nbbo.ask = ask
        self.bot._nbbo.satisfy_pair_for_quoting()
        # A confirmed NBBO, as a live feed produces: one update older than
        # the raise-confirm window (this bid has held), two recent (freshness).
        # Earlier bid levels are dropped: tests that need a spike note bids
        # directly.
        self.bot._bid_history.clear()
        self.bot._note_nbbo_ok(ts - 200.0)
        self.bot._note_nbbo_ok(ts - 1.0)
        self.bot._note_nbbo_ok(ts)

    def test_ledger_strategy_name_is_mm_peg_best(self):
        self.assertEqual(self.bot.ledger._data.get("strategy"), "mm_peg_best")

    def test_flat_places_lmt_buy_not_peg(self):
        ts = 3_000_000.0
        self._seed_pos(0, avg_cost=0.0)
        self._set_nbbo(ts=ts)
        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.bot.placeOrder.assert_called()
        oid, contract, order = self.bot.placeOrder.call_args[0]
        self.assertEqual(order.action, "BUY")
        self.assertEqual(order.orderType, "LMT")
        self.assertEqual(order.totalQuantity, 100)
        self.assertIsNone(self.bot.sell_order)

    def _peg_calls(self):
        return [
            c
            for c in self.bot.placeOrder.call_args_list
            if c[0][2].orderType == "PEG BEST"
        ]

    def _buy_calls(self):
        return [
            c
            for c in self.bot.placeOrder.call_args_list
            if c[0][2].orderType == "LMT" and c[0][2].action == "BUY"
        ]

    def test_long_keeps_working_buy_and_places_peg_best_sell(self):
        ts = 3_000_000.0
        self._seed_pos(150, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.buy_order = LiveOrder(
            order_id=50, side="BUY", price=48.0, qty=100, status="Submitted"
        )
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        # Buy stays working (repriced in place, never cancelled).
        cancel_ids = [c.args[0] for c in self.bot.cancelOrder.call_args_list]
        self.assertNotIn(50, cancel_ids)
        self.assertIsNotNone(self.bot.buy_order)
        self.assertEqual(self.bot.buy_order.order_id, 50)

        peg_calls = [
            c
            for c in self.bot.placeOrder.call_args_list
            if c[0][2].orderType == "PEG BEST"
        ]
        self.assertEqual(len(peg_calls), 1)
        order = peg_calls[0][0][2]
        self.assertEqual(order.action, "SELL")
        self.assertEqual(order.totalQuantity, 150)
        self.assertEqual(order.exchange, "IBKRATS")
        self.assertTrue(order.notHeld)
        self.assertEqual(order.minCompeteSize, 50)
        self.assertEqual(order.midOffsetAtWhole, -0.01)
        self.assertEqual(order.midOffsetAtHalf, -0.005)
        self.assertEqual(order.postToAts, 1)
        # IB requires contract.exchange=IBKRATS for NotHeld (error 10297 otherwise).
        peg_contract = peg_calls[0][0][1]
        self.assertEqual(peg_contract.exchange, "IBKRATS")
        self.assertEqual(self.bot.contract.exchange, "SMART")
        # Protective limit: mid 48.20 * 0.98 = 47.24, raised by self-trade
        # floor mid + mid_delta = 48.21. Avg cost must not raise it further.
        self.assertAlmostEqual(order.lmtPrice, 48.21)
        self.assertLess(self.bot.buy_order.price, order.lmtPrice)

    def test_long_quotes_both_sides_with_buy_strictly_below_sell_limit(self):
        ts = 3_000_000.0
        self._seed_pos(150, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertIsNotNone(self.bot.buy_order)
        self.assertIsNotNone(self.bot.sell_order)
        self.assertEqual(self.bot.buy_order.side, "BUY")
        self.assertEqual(self.bot.sell_order.side, "SELL")
        self.assertLess(self.bot.buy_order.price, self.bot.sell_order.price)

        buy_calls = self._buy_calls()
        self.assertEqual(len(buy_calls), 1)
        buy = buy_calls[0][0][2]
        # Engine buy: bid + 0.40*spread = 48.16 (capped at mid - edge = 48.16).
        self.assertAlmostEqual(buy.lmtPrice, 48.16)
        # Room to max_position (300 - 150) still allows a full lot.
        self.assertEqual(buy.totalQuantity, 100)
        self.assertEqual(buy_calls[0][0][1].exchange, "SMART")

        peg_calls = self._peg_calls()
        self.assertEqual(len(peg_calls), 1)
        self.assertEqual(peg_calls[0][0][2].totalQuantity, 150)

    def test_buy_limit_strictly_below_leaves_lower_buy_unchanged(self):
        self.assertAlmostEqual(
            self.bot._buy_limit_strictly_below(48.16, 48.21), 48.16
        )

    def test_buy_limit_strictly_below_moves_touching_buy_one_tick_under(self):
        self.assertAlmostEqual(
            self.bot._buy_limit_strictly_below(48.21, 48.21), 48.20
        )

    def test_buy_limit_strictly_below_moves_crossing_buy_one_tick_under(self):
        self.assertAlmostEqual(
            self.bot._buy_limit_strictly_below(48.90, 48.21), 48.20
        )

    def test_buy_limit_strictly_below_none_passthrough(self):
        self.assertIsNone(self.bot._buy_limit_strictly_below(None, 48.21))

    def test_buy_limit_strictly_below_returns_none_when_no_room_above_zero(self):
        self.assertIsNone(self.bot._buy_limit_strictly_below(0.01, 0.01))

    def test_long_zero_edge_buy_and_sell_straddle_mid_by_one_tick(self):
        """With zero edge and 0.5 fractions the engine buy wants mid; both sides
        must still end one tick apart on either side of mid, never touching."""
        cfg = {
            **self.base_config,
            "mid_delta": 0.0,
            "min_profit_per_share": 0.0,
            "commission_per_share": 0.0,
            "buy_spread_fractions": [0.5, 0.5, 0.5],
            "sell_limit_multiplier": 1.0,
        }
        bot = MmPegBest(cfg)
        self.bot = bot
        bot.cancelOrder = Mock()
        bot.placeOrder = Mock()
        bot.isConnected = Mock(return_value=True)
        bot.serverVersion = Mock(return_value=157)
        bot.next_order_id = 1000
        bot.connected_flag = True
        bot.shutdown_flag = False
        bot.open_orders_snapshot_done = True
        ts = 3_000_000.0
        self._seed_pos(100, avg_cost=48.0)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)

        with patch("market_maker.time.time", return_value=ts):
            bot.maybe_manage_quotes(force=True)

        peg_calls = self._peg_calls()
        self.assertEqual(len(peg_calls), 1)
        self.assertAlmostEqual(peg_calls[0][0][2].lmtPrice, 48.21)
        buy_calls = self._buy_calls()
        self.assertEqual(len(buy_calls), 1)
        self.assertAlmostEqual(buy_calls[0][0][2].lmtPrice, 48.19)
        self.assertLess(bot.buy_order.price, bot.sell_order.price)

    def test_quote_engine_params_disable_stuck_sell_buy_pause(self):
        self.assertFalse(self.bot._quote_engine_params().pause_buys_when_sell_stuck)

    def test_long_above_market_still_quotes_buy_below_sell_limit(self):
        """avg_cost above the ask must not suppress the buy (no avg-cost sell floor)."""
        ts = 3_000_000.0
        self._seed_pos(150, avg_cost=49.50)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        buy_calls = self._buy_calls()
        self.assertEqual(len(buy_calls), 1)
        self.assertAlmostEqual(buy_calls[0][0][2].lmtPrice, 48.16)
        self.assertEqual(len(self._peg_calls()), 1)
        self.assertLess(self.bot.buy_order.price, self.bot.sell_order.price)

    def test_buy_does_not_chase_its_own_bid_in_thin_book(self):
        """Reproduces the 44.20->44.38->44.54->... chase: our bid becomes the
        NBBO bid and the engine steps above it again every cycle."""
        ts = 3_000_000.0
        self._seed_pos(0, avg_cost=0.0)
        self._set_nbbo(bid=44.01, ask=46.00, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)
        self.assertAlmostEqual(self.bot.buy_order.price, 44.80)
        buy_id = self.bot.buy_order.order_id
        self.bot.placeOrder.reset_mock()

        # Our order is now the best bid. Several cycles must not move it up.
        for i in range(1, 4):
            self._set_nbbo(bid=44.80, ask=46.00, ts=ts + 10 * i)
            with patch("market_maker.time.time", return_value=ts + 10 * i):
                self.bot.maybe_manage_quotes(force=True)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertEqual(self.bot.buy_order.order_id, buy_id)
        self.assertAlmostEqual(self.bot.buy_order.price, 44.80)

        # A genuine competing bid above ours may be stepped over.
        self._set_nbbo(bid=44.90, ask=46.00, ts=ts + 100)
        with patch("market_maker.time.time", return_value=ts + 100):
            self.bot.maybe_manage_quotes(force=True)
        buy_calls = self._buy_calls()
        self.assertEqual(len(buy_calls), 1)
        self.assertAlmostEqual(buy_calls[0][0][2].lmtPrice, 45.34)

    def test_peg_sell_at_or_below_open_buy_is_refused(self):
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        self._seed_pos(100, avg_cost=47.0)
        self._set_nbbo(bid=40.0, ask=41.0)
        self.bot.buy_order = LiveOrder(
            order_id=60, side="BUY", price=44.00, qty=100, status="Submitted"
        )
        self.bot.place_or_replace_peg_sell(100, 44.00)
        self.assertEqual(len(self._peg_calls()), 0)
        self.assertIsNone(self.bot.sell_order)
        self.bot.place_or_replace_peg_sell(100, 43.90)
        self.assertEqual(len(self._peg_calls()), 0)
        self.bot.place_or_replace_peg_sell(100, 44.01)
        self.assertEqual(len(self._peg_calls()), 1)

    def test_buy_at_or_above_open_peg_sell_limit_is_refused(self):
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        self._seed_pos(100, avg_cost=47.0)
        self._set_nbbo(bid=48.0, ask=49.0)  # mid 48.5; sell limit below mid is fine for the test
        self.bot.sell_order = LiveOrder(
            order_id=61, side="SELL", price=48.20, qty=100, status="Submitted",
            remaining=100, total_qty=100,
        )
        self.bot.place_or_replace_buy(100, 48.20)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)
        self.bot.place_or_replace_buy(100, 48.19)
        self.assertEqual(len(self._buy_calls()), 1)

    def test_single_nbbo_snapshot_places_peg_sell_but_not_buy(self):
        """Reproduces 2026-10-26: one snapshot after a dead feed. The sell is
        pegged live by IB so it may go out; the buy must wait for confirmation."""
        ts = 3_000_000.0
        self._seed_pos(150, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot._nbbo_ok_history.clear()
        self.bot._note_nbbo_ok(ts)  # exactly one valid update
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 1)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)

        self.bot._note_nbbo_ok(ts + 15)
        with patch("market_maker.time.time", return_value=ts + 15):
            self.bot.maybe_manage_quotes(force=True)
        self.assertEqual(len(self._buy_calls()), 1)

    def test_wide_spread_posts_buy_two_ticks_ahead_when_flat(self):
        """2026-12-21 09:30 ET: 28.77 / 29.66. Step two ticks ahead of the
        bid for queue priority instead of holding the buy."""
        ts = 3_000_000.0
        self.bot.max_quote_spread = 2.0
        self.bot.buy_improve_ticks = 2
        self.bot.buy_spread_fractions = (0.0, 0.0, 0.10)  # production pacing
        self._seed_pos(0, avg_cost=0.0)
        self._set_nbbo(bid=28.77, ask=29.66, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts), patch(
            "market_maker.session_progress_fraction", return_value=0.0
        ):  # at the open: on pace, so the tick step governs
            self.bot.maybe_manage_quotes(force=True)

        buys = self._buy_calls()
        self.assertEqual(len(buys), 1)
        self.assertAlmostEqual(buys[0][0][2].lmtPrice, 28.79)

    def test_junk_spread_holds_buy_and_new_peg_sell(self):
        """A quote wider than max_quote_spread is junk: neither side can be
        priced from it. Nothing is placed until the book is sane."""
        ts = 3_000_000.0
        self.bot.max_quote_spread = 0.60
        self._seed_pos(100, avg_cost=47.0)
        self._set_nbbo(bid=47.00, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 0)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)
        self.assertIsNone(self.bot.sell_order)

    def test_junk_spread_leaves_working_peg_sell_limit_alone(self):
        """2026-12-23: a flickering 26.00 bid (26.00/29.83) must not drag the
        PEG BEST protective limit from 29.14 to 27.92."""
        ts = 3_000_000.0
        self.bot.max_quote_spread = 2.00
        self._seed_pos(100, avg_cost=29.85)
        self._set_nbbo(bid=28.50, ask=29.76, ts=ts)
        self.bot.sell_order = LiveOrder(
            order_id=60, side="SELL", price=29.14, qty=100, status="Submitted",
            remaining=100, total_qty=100,
        )
        self.bot._note_working_sell_qty(60, 100, status="Submitted")
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        self._set_nbbo(bid=26.00, ask=29.83, ts=ts + 10)
        with patch("market_maker.time.time", return_value=ts + 10):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 0)
        cancel_ids = [c.args[0] for c in self.bot.cancelOrder.call_args_list]
        self.assertNotIn(60, cancel_ids)
        self.assertAlmostEqual(self.bot.sell_order.price, 29.14)

        # Book sane again: the limit follows the real mid as before.
        self._set_nbbo(bid=28.55, ask=29.83, ts=ts + 20)
        with patch("market_maker.time.time", return_value=ts + 20):
            self.bot.maybe_manage_quotes(force=True)
        self.assertEqual(len(self._peg_calls()), 1)
        self.assertAlmostEqual(self._peg_calls()[0][0][2].lmtPrice, 29.20)

    def test_move_gate_holds_buy_but_still_places_peg_sell(self):
        ts = 3_000_000.0
        self.bot.buy_max_move_pct = 1.5
        self.bot.buy_move_window_seconds = 3600.0
        self._seed_pos(100, avg_cost=47.0)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        # An hour ago the mid was 46.80 (+3% since): step aside on the buy.
        self.bot._mid_history.clear()
        self.bot._mid_history.append((ts - 4000.0, 46.80))
        self.bot._mid_history.append((ts, 48.20))
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 1)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)

    def test_losing_peg_sell_pauses_buys_for_the_session(self):
        ts = 3_000_000.0
        self.bot.buy_pause_after_loss_mode = "session"
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        self._seed_pos(100, avg_cost=48.50)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)

        contract = MockContract()
        contract.symbol, contract.secType, contract.currency = "OZ", "STK", "USD"
        contract.primaryExchange = "AMEX"
        execution = MagicMock()
        execution.side, execution.shares, execution.price = "SLD", 100, 48.20
        execution.execId, execution.clientId = "peg-loss-1", self.bot.client_id
        with patch("market_maker.time.time", return_value=ts):
            self.bot.execDetails(0, contract, execution)

        self.assertEqual(self.bot.position_size, 0)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)

        with patch("market_maker.time.time", return_value=ts + 600):
            self.bot.maybe_manage_quotes(force=True)
        self.assertEqual(len(self._buy_calls()), 0)

    def test_buy_does_not_follow_bid_spike_until_it_holds(self):
        """Bid held at 48.00, then steps to 48.20: the working buy stays put
        until the new level has persisted for buy_raise_confirm_seconds."""
        ts = 3_000_000.0
        self._seed_pos(150, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)
        self.assertEqual(len(self._buy_calls()), 1)
        px_before = self.bot.buy_order.price

        # Spike seen in two updates, but only for 40s.
        self.bot.quote.bid, self.bot.quote.ask = 48.20, 48.60
        self.bot._nbbo.bid, self.bot._nbbo.ask = 48.20, 48.60
        self.bot.quote.last_update_ts = ts + 40
        self.bot._note_nbbo_ok(ts + 20)
        self.bot._note_nbbo_ok(ts + 40)
        with patch("market_maker.time.time", return_value=ts + 41):
            self.bot.maybe_manage_quotes(force=True)
        self.assertAlmostEqual(self.bot.buy_order.price, px_before)

        # Still there two minutes later: follow it.
        self.bot.quote.last_update_ts = ts + 170
        self.bot._note_nbbo_ok(ts + 150)
        self.bot._note_nbbo_ok(ts + 170)
        with patch("market_maker.time.time", return_value=ts + 171):
            self.bot.maybe_manage_quotes(force=True)
        self.assertGreater(self.bot.buy_order.price, px_before + 0.15)

    def test_inventory_skew_backs_buy_off_bid_when_long(self):
        # Far behind pace with a 0.40 spread: unskewed buy is 48.16 (mid-edge
        # cap); one lot held and one spread per lot -> 47.76.
        ts = 3_000_000.0
        self.bot.inventory_skew_spreads_per_lot = 1.0
        self._seed_pos(100, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 1)
        buys = self._buy_calls()
        self.assertEqual(len(buys), 1)
        self.assertAlmostEqual(buys[0][0][2].lmtPrice, 47.76)

    def test_inventory_pull_quotes_sell_only_past_pull_lots(self):
        ts = 3_000_000.0
        self.bot.inventory_pull_lots = 2.0
        self._seed_pos(200, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 1)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)

    def test_long_at_max_position_places_sell_only(self):
        ts = 3_000_000.0
        self._seed_pos(300, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertEqual(len(self._peg_calls()), 1)
        self.assertEqual(len(self._buy_calls()), 0)
        self.assertIsNone(self.bot.buy_order)
        self.assertIsNotNone(self.bot.sell_order)

    def _quote_two_sided_then_move_nbbo(self, bid: float, ask: float):
        ts = 3_000_000.0
        self._seed_pos(150, avg_cost=47.55)
        self._set_nbbo(bid=48.0, ask=48.40, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)
        self.assertAlmostEqual(self.bot.buy_order.price, 48.16)
        self.assertAlmostEqual(self.bot.sell_order.price, 48.21)
        self.bot.placeOrder.reset_mock()
        self.bot.cancelOrder.reset_mock()

        self._set_nbbo(bid=bid, ask=ask, ts=ts + 10)
        with patch("market_maker.time.time", return_value=ts + 10):
            self.bot.maybe_manage_quotes(force=True)
        return [c[0][2] for c in self.bot.placeOrder.call_args_list]

    def test_falling_mid_lowers_buy_before_replacing_sell(self):
        """New sell limit (47.71) is below the working buy (48.16): buy moves first."""
        placed = self._quote_two_sided_then_move_nbbo(bid=47.50, ask=47.90)

        self.assertEqual([o.action for o in placed], ["BUY", "SELL"])
        self.assertEqual(placed[0].orderType, "LMT")
        self.assertAlmostEqual(placed[0].lmtPrice, 47.66)
        self.assertEqual(placed[1].orderType, "PEG BEST")
        self.assertAlmostEqual(placed[1].lmtPrice, 47.71)
        self.assertLess(self.bot.buy_order.price, self.bot.sell_order.price)

    def test_rising_mid_replaces_sell_before_raising_buy(self):
        """New buy (48.66) is above the working sell limit (48.21): sell moves first."""
        placed = self._quote_two_sided_then_move_nbbo(bid=48.50, ask=48.90)

        self.assertEqual([o.action for o in placed], ["SELL", "BUY"])
        self.assertEqual(placed[0].orderType, "PEG BEST")
        self.assertAlmostEqual(placed[0].lmtPrice, 48.71)
        self.assertEqual(placed[1].orderType, "LMT")
        self.assertAlmostEqual(placed[1].lmtPrice, 48.66)
        self.assertLess(self.bot.buy_order.price, self.bot.sell_order.price)

    def test_peg_sell_limit_not_floored_by_avg_cost(self):
        """PEG BEST may sell below avg cost; profit comes from cheaper buys."""
        self.bot.config["mid_delta"] = 0.0
        self.bot.config["min_profit_per_share"] = 0.03
        self.bot.config["commission_per_share"] = 0.005
        ts = 3_000_000.0
        self._seed_pos(100, avg_cost=47.91)
        self._set_nbbo(bid=46.37, ask=47.91, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        peg_calls = [
            c
            for c in self.bot.placeOrder.call_args_list
            if c[0][2].orderType == "PEG BEST"
        ]
        self.assertEqual(len(peg_calls), 1)
        order = peg_calls[0][0][2]
        # mid 47.14 * 0.98 = 46.20, raised by self-trade floor mid+tick = 47.15.
        # Must not use avg_cost + required_edge (47.95).
        self.assertAlmostEqual(order.lmtPrice, 47.15)
        self.assertLess(order.lmtPrice, self.bot.avg_cost)
        self.assertLess(order.lmtPrice, self.bot.avg_cost + 0.04)

    def test_peg_sell_limit_change_cancels_then_places_new_id(self):
        """IB rejects in-place PEG BEST limit edits (error 105); cancel+replace."""
        ts = 3_000_000.0
        self._seed_pos(100, avg_cost=47.0)
        self._set_nbbo(bid=47.0, ask=48.0, ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)

        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)

        self.assertIsNotNone(self.bot.sell_order)
        first_id = self.bot.sell_order.order_id
        first_px = self.bot.sell_order.price
        self.bot.placeOrder.reset_mock()
        self.bot.cancelOrder.reset_mock()

        # Mid moves enough to change the protective limit.
        self._set_nbbo(bid=46.0, ask=47.0, ts=ts + 10)
        with patch("market_maker.time.time", return_value=ts + 10):
            self.bot.maybe_manage_quotes(force=True)

        cancel_ids = [c.args[0] for c in self.bot.cancelOrder.call_args_list]
        self.assertIn(first_id, cancel_ids)

        peg_calls = [
            c
            for c in self.bot.placeOrder.call_args_list
            if c[0][2].orderType == "PEG BEST"
        ]
        self.assertEqual(len(peg_calls), 1)
        new_id = peg_calls[0][0][0]
        self.assertNotEqual(new_id, first_id)
        self.assertNotAlmostEqual(peg_calls[0][0][2].lmtPrice, first_px)
        self.assertEqual(self.bot.sell_order.order_id, new_id)

    def _place_peg_sell(self, qty: int, px: float) -> int:
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        self._seed_pos(max(qty, self.bot.position_size), avg_cost=47.0)
        # Wide NBBO below the protective limits so self-trade clamp does not move px.
        self._set_nbbo(bid=40.0, ask=41.0)
        self.bot.place_or_replace_peg_sell(qty, px)
        self.assertIsNotNone(self.bot.sell_order)
        self.assertAlmostEqual(self.bot.sell_order.price, px)
        return self.bot.sell_order.order_id

    def test_peg_sell_one_tick_limit_move_does_not_cancel_replace(self):
        """Default deadband=1: 44.63↔44.64 must not thrash cancel+replace."""
        self.assertEqual(self.bot.peg_replace_deadband_ticks, 1)
        oid = self._place_peg_sell(100, 44.63)
        self.bot.placeOrder.reset_mock()
        with patch("market_maker.safe_cancel_order") as cancel:
            self.bot.place_or_replace_peg_sell(100, 44.64)
            cancel.assert_not_called()
        self.bot.placeOrder.assert_not_called()
        self.assertEqual(self.bot.sell_order.order_id, oid)
        self.assertAlmostEqual(self.bot.sell_order.price, 44.63)

    def test_peg_sell_two_tick_limit_move_cancels_and_replaces(self):
        oid = self._place_peg_sell(100, 44.63)
        self.bot.placeOrder.reset_mock()
        with patch("market_maker.safe_cancel_order") as cancel:
            self.bot.place_or_replace_peg_sell(100, 44.65)
            cancel.assert_called_once()
            self.assertEqual(cancel.call_args[0][1], oid)
        peg_calls = self._peg_calls()
        self.assertEqual(len(peg_calls), 1)
        self.assertNotEqual(peg_calls[0][0][0], oid)
        self.assertAlmostEqual(peg_calls[0][0][2].lmtPrice, 44.65)

    def test_peg_sell_qty_change_replaces_within_price_deadband(self):
        oid = self._place_peg_sell(100, 44.63)
        self._seed_pos(200, avg_cost=47.0)
        self.bot.placeOrder.reset_mock()
        with patch("market_maker.safe_cancel_order") as cancel:
            self.bot.place_or_replace_peg_sell(200, 44.64)
            cancel.assert_called_once()
            self.assertEqual(cancel.call_args[0][1], oid)
        peg_calls = self._peg_calls()
        self.assertEqual(len(peg_calls), 1)
        self.assertEqual(peg_calls[0][0][2].totalQuantity, 200)

    def test_peg_replace_deadband_ticks_from_config(self):
        bot = MmPegBest({**self.base_config, "peg_replace_deadband_ticks": 2})
        self.assertEqual(bot.peg_replace_deadband_ticks, 2)

    def test_lmt_buy_still_places_on_smart_contract(self):
        ts = 3_000_000.0
        self._seed_pos(0, avg_cost=0.0)
        self._set_nbbo(ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)
        buy_calls = [
            c
            for c in self.bot.placeOrder.call_args_list
            if c[0][2].orderType == "LMT" and c[0][2].action == "BUY"
        ]
        self.assertGreaterEqual(len(buy_calls), 1)
        self.assertEqual(buy_calls[0][0][1].exchange, "SMART")
        self.assertFalse(getattr(buy_calls[0][0][2], "notHeld", False))

    def test_flat_after_long_cancels_sell_and_keeps_lmt_buy_working(self):
        ts = 3_000_000.0
        self._seed_pos(100, avg_cost=47.0)
        self._set_nbbo(ts=ts)
        self.bot.isConnected = Mock(return_value=True)
        self.bot.serverVersion = Mock(return_value=157)
        with patch("market_maker.time.time", return_value=ts):
            self.bot.maybe_manage_quotes(force=True)
        self.assertIsNotNone(self.bot.sell_order)
        self.assertIsNotNone(self.bot.buy_order)
        sell_id = self.bot.sell_order.order_id
        buy_id = self.bot.buy_order.order_id

        self._seed_pos(0, avg_cost=0.0)
        self.bot.placeOrder.reset_mock()
        with patch("market_maker.time.time", return_value=ts + 10):
            self.bot.maybe_manage_quotes(force=True)

        cancel_ids = [c.args[0] for c in self.bot.cancelOrder.call_args_list]
        self.assertIn(sell_id, cancel_ids)
        self.assertNotIn(buy_id, cancel_ids)
        self.assertIsNone(self.bot.sell_order)
        self.assertIsNotNone(self.bot.buy_order)
        self.assertEqual(self.bot.buy_order.order_id, buy_id)

    def test_buy_spread_fractions_from_config_reach_quote_engine(self):
        cfg = {**self.base_config, "buy_spread_fractions": [0.0, 0.1, 0.2]}
        bot = MmPegBest(cfg)
        self.assertEqual(
            bot._quote_engine_params().buy_spread_fractions, (0.0, 0.1, 0.2)
        )

    def test_buy_spread_fractions_default_when_absent(self):
        self.assertEqual(
            self.bot._quote_engine_params().buy_spread_fractions,
            (0.0, 0.25, 0.40),
        )

    def test_build_arg_parser_accepts_peg_and_mm_flags(self):
        parser = build_arg_parser()
        args = parser.parse_args(
            [
                "--sell_limit_multiplier",
                "0.97",
                "--peg_exchange",
                "IBKRATS",
                "--daily_volume_target",
                "400",
                "--min_compete_size",
                "25",
            ]
        )
        self.assertAlmostEqual(args.sell_limit_multiplier, 0.97)
        self.assertEqual(args.peg_exchange, "IBKRATS")
        self.assertEqual(args.daily_volume_target, 400)
        self.assertEqual(args.min_compete_size, 25)

    def test_repo_config_pins_market_data_to_consolidated_book(self):
        from ibkr_app_support import load_config_file

        cfg = load_config_file("config/mm_peg_best.json")
        self.assertEqual(str(cfg.get("market_data_route")).lower(), "smart")

    def test_default_config_path(self):
        parser = build_arg_parser()
        args = parser.parse_args([])
        self.assertEqual(str(args.config), str(Path("config") / "mm_peg_best.json"))


if __name__ == "__main__":
    unittest.main()
