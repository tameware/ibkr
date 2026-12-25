#!/usr/bin/env python3

from __future__ import annotations

import argparse
import datetime
import math
import sys
import threading
import time
from dataclasses import dataclass
from collections import deque
from typing import Any, Deque, Dict, FrozenSet, List, Literal, Optional, Tuple, Union
from zoneinfo import ZoneInfo

from ibapi.common import TickerId
from ibapi.order import Order

from ibkr_app_support import (
    PositionLedger,
    add_config_argument,
    add_ib_connection_arguments,
    add_ignore_ledger_argument,
    add_logging_arguments,
    add_min_order_size_argument,
    add_session_hours_arguments,
    apply_order_account,
    average_cost_after_purchase,
    cfg_bool as _cfg_bool,
    execution_belongs_to_client,
    execution_fill_tuple,
    has_valid_nbbo,
    handle_ledger_ib_position,
    is_valid_quote_pair,
    NbboCoalesceSink,
    ib_client_id_from_config,
    idle_until_shutdown,
    clamp_buy_to_avoid_self_trade,
    clamp_quote_prices_to_avoid_self_trade,
    clamp_sell_to_avoid_self_trade,
    load_merged_config,
    log_session_transition,
    max_sell_shares,
    min_order_size_from_config,
    NbboThrottle,
    price_move_exceeds_ticks,
    trading_account_from_config,
    open_order_belongs_to_client,
    order_status_clients_match,
    regular_session_open,
    run_bot,
    safe_cancel_order,
    sync_attrs_from_ledger,
)
from ibkr_bot_base import ContractResolutionMixin, IbkrBotApp
from quote_engine import (
    DailyVolumeTracker,
    QuoteInputs,
    QuoteParams,
    buy_spread_fractions_from_config,
    decide_quotes,
    buy_improve_ticks_from_config,
    inventory_skew_from_config,
    session_progress_fraction,
)


@dataclass
class QuoteState:
    bid: Optional[float] = None
    ask: Optional[float] = None
    bid_size: int = 0
    ask_size: int = 0
    last_update_ts: float = 0.0


@dataclass
class LiveOrder:
    order_id: int
    side: str
    price: float
    qty: int
    status: str = "PendingSubmit"
    filled: int = 0
    remaining: int = 0
    total_qty: int = 0


@dataclass(frozen=True)
class QuoteMgmtSnapshot:
    """Point-in-time state for one quote-management cycle (built under ``self.lock``)."""

    connected_flag: bool
    shutdown_flag: bool
    open_orders_snapshot_done: bool
    position_size: int
    gross_shares_traded: int
    avg_cost: float
    max_sell: int
    bought_today: int
    sold_today: int
    session_progress: float
    last_quote_eval: float
    last_nbbo_snap: Optional[Tuple[Optional[float], Optional[float], int, int]]
    quote_bid: Optional[float]
    quote_ask: Optional[float]
    quote_bid_sz: int
    quote_ask_sz: int
    quote_luts: float
    buy_work_px: Optional[float]
    sell_work_px: Optional[float]
    sell_snap: Optional[Tuple[str, int, int]]


@dataclass(frozen=True)
class QuoteDecision:
    buy_qty: int
    buy_px: Optional[float]
    sell_qty: int
    sell_px: Optional[float]


@dataclass(frozen=True)
class QuotePipelineInvalidPair:
    """Desired bid/ask pair is unusable; ``after_compute`` selects the warning template."""

    after_compute: bool
    buy_px: Optional[float]
    sell_px: Optional[float]


def _parse_buy_pause_after_loss(raw: Any) -> Tuple[str, float]:
    """``buy_pause_after_loss`` -> ``(mode, seconds)``.

    ``"session"`` pauses for the rest of the market-timezone day; a positive
    number pauses that many seconds; ``0`` / ``None`` / ``"off"`` disables.
    """
    if raw is None:
        return "off", 0.0
    if isinstance(raw, str):
        word = raw.strip().lower()
        if word in ("", "off", "0", "none"):
            return "off", 0.0
        if word == "session":
            return "session", 0.0
        try:
            raw = float(word)
        except ValueError as exc:
            raise ValueError(
                "buy_pause_after_loss must be 'session', a number of seconds, or 0"
            ) from exc
    seconds = float(raw)
    if seconds < 0:
        raise ValueError("buy_pause_after_loss seconds must be >= 0")
    if seconds == 0:
        return "off", 0.0
    return "seconds", seconds


class MarketMaker(ContractResolutionMixin, IbkrBotApp):
    """Two-sided limit quoter with NBBO tick-improve and inventory skew."""

    _TERMINAL_ORDER_STATUSES: FrozenSet[str] = frozenset(
        {"Filled", "Cancelled", "ApiCancelled", "Inactive"}
    )
    # Terminal regardless of ``remaining`` (IB reports the unfilled qty there).
    _IB_CANCELLED_ORDER_STATUSES: FrozenSet[str] = frozenset(
        {"Cancelled", "ApiCancelled", "Inactive"}
    )
    # Do not send cancelOrder for these (avoids IB error 10148).
    _NON_CANCELLABLE_ORDER_STATUSES: FrozenSet[str] = _TERMINAL_ORDER_STATUSES | frozenset(
        {"PendingCancel"}
    )
    # IB errors that mean the order id is no longer live: 103 Duplicate order
    # id (modify of a dead id), 201 Order rejected, 202 Order Canceled,
    # 10147 cancel target not found.
    _ORDER_DEAD_ERROR_CODES: FrozenSet[int] = frozenset({103, 201, 202, 10147})

    def __init__(self, config: Dict[str, Any]):
        """Initialize :class:`MarketMaker`."""
        super().__init__(
            config,
            logger_name="market_maker",
            default_log_file="market_maker.log",
        )

        self.host = str(config.get("host", "127.0.0.1"))
        self.port = int(config.get("port", 7496))
        self.client_id = ib_client_id_from_config(config, default=2)
        raw_acct = config.get("account", "") or ""
        self.account_filter = str(raw_acct).strip() or None

        self.base_qty = int(config.get("base_qty", 100))
        self.max_position = int(config.get("max_position", 300))
        self.max_gross_shares = int(config.get("max_gross_shares", 1500))
        self.min_spread = float(config.get("min_spread", 0.20))
        self.max_spread = float(config.get("max_spread", 4.00))
        self.daily_volume_target = int(config.get("daily_volume_target", 400))
        self.min_profit_per_share = float(
            config.get("min_profit_per_share", 0.03)
        )
        self.commission_per_share = float(
            config.get("commission_per_share", 0.005)
        )
        self.buy_spread_fractions = buy_spread_fractions_from_config(config)
        _skew = inventory_skew_from_config(config)
        self.inventory_skew_spreads_per_lot = _skew["inventory_skew_spreads_per_lot"]
        self.inventory_pull_lots = _skew["inventory_pull_lots"]
        self.buy_improve_ticks = buy_improve_ticks_from_config(config)
        self.volume = DailyVolumeTracker(str(config["market_timezone"]))
        self.quote_refresh_seconds = float(config.get("quote_refresh_seconds", 3.0))
        self._nbbo_throttle = NbboThrottle(
            self.quote_refresh_seconds,
            clock=time.time,
        )
        self.max_market_stale_seconds = float(
            config.get("max_market_stale_seconds", 15.0)
        )
        self.cancel_on_invalid_market = _cfg_bool(
            config, "cancel_on_invalid_market", True
        )
        self.require_live_data = _cfg_bool(config, "require_live_data", False)

        self.log_bid_ask_ticks = _cfg_bool(config, "log_bid_ask_ticks", False)
        self.log_invalid_market_reasons = _cfg_bool(
            config, "log_invalid_market_reasons", False
        )
        self.nbbo_watchdog_seconds = float(
            config.get("nbbo_watchdog_seconds", 30.0)
        )
        self.watchdog_repeat_seconds = float(
            config.get("watchdog_repeat_seconds", 60.0)
        )
        self.min_tick = float(config.get("min_tick", 0.01))
        self.ignore_ledger = _cfg_bool(config, "ignore_ledger", False)
        self.min_order_size = min_order_size_from_config(config)

        self.lock = threading.RLock()
        self.connected_flag = False
        self.started = False

        self.next_order_id: Optional[int] = None
        self.market_data_req_id: TickerId = 1001
        self.contract_details_req_id: int = 2001
        self._init_contract_resolution(
            config,
            contract_details_req_id=self.contract_details_req_id,
        )

        self.quote = QuoteState()
        self._nbbo = NbboCoalesceSink(
            self.config, self._on_coalesced_nbbo, logger=self.logger
        )
        self.position_size = 0
        self.avg_cost = 0.0
        self.account = None
        self.contract_resolved = False
        self.market_data_type = None

        self.buy_order: Optional[LiveOrder] = None
        self.sell_order: Optional[LiveOrder] = None

        self.gross_shares_traded = 0
        self.realized_pnl = 0.0

        self.last_quote_eval = 0.0
        self._session_nbbo_logged = False
        self._last_nbbo_log_prices: Optional[Tuple[float, float]] = None
        self.start_time = time.time()
        self.last_nbbo_ok_ts = 0.0
        self.last_watchdog_log_ts = 0.0
        # Buy freshness gate: a new or raised buy needs at least this many valid
        # NBBO updates inside the window. One snapshot after a dead feed is not
        # a market; IB pegs our sells to the live book we cannot see.
        self.buy_place_min_nbbo_updates = int(
            config.get("buy_place_min_nbbo_updates", 2)
        )
        self.buy_place_nbbo_window_seconds = float(
            config.get("buy_place_nbbo_window_seconds", 120.0)
        )
        self._nbbo_ok_history: Deque[float] = deque(maxlen=256)
        # Bid persistence: a buy may be raised only to a level the bid has
        # held for this long. Follows a rise with a lag; a drop is immediate.
        self.buy_raise_confirm_seconds = float(
            config.get("buy_raise_confirm_seconds", 120.0)
        )
        if self.buy_raise_confirm_seconds < 0:
            raise ValueError("buy_raise_confirm_seconds must be >= 0")
        self._bid_history: Deque[Tuple[float, float]] = deque(maxlen=4096)
        self._raise_cap_announced = False
        # Step aside on the buy when the mid has moved more than this (percent,
        # either direction) over the window. Joining the bid at the top of a
        # rally or in the middle of a slide is where the losing fills come from.
        self.buy_max_move_pct = float(config.get("buy_max_move_pct", 0.0))
        if self.buy_max_move_pct < 0:
            raise ValueError("buy_max_move_pct must be >= 0")
        self.buy_move_window_seconds = float(
            config.get("buy_move_window_seconds", 3600.0)
        )
        if self.buy_move_window_seconds <= 0:
            raise ValueError("buy_move_window_seconds must be > 0")
        # Hysteresis: once tripped, the move gate stays shut until |move| is
        # back within this (default: the trip level, i.e. no hysteresis).
        self.buy_move_rearm_pct = float(
            config.get("buy_move_rearm_pct", self.buy_max_move_pct)
        )
        if self.buy_max_move_pct > 0 and not (
            0 < self.buy_move_rearm_pct <= self.buy_max_move_pct + 1e-12
        ):
            raise ValueError("buy_move_rearm_pct must be in (0, buy_max_move_pct]")
        self._mid_history: Deque[Tuple[float, float]] = deque(maxlen=8192)
        self._move_gate_announced = False
        # Buy-side spread cap: no buy while ask - bid exceeds this. A fill at
        # the bid of a wide, empty book is someone unloading into it. Quotes
        # wider than the cap are also kept out of the move-gate history.
        self.max_quote_spread = float(config.get("max_quote_spread", 0.0))
        if self.max_quote_spread < 0:
            raise ValueError("max_quote_spread must be >= 0")
        self._sell_spread_gate_announced = False
        self._spread_gate_announced = False
        # Skip lowering a working buy by at most this many ticks (0 = send all).
        self.buy_lower_deadband_ticks = int(config.get("buy_lower_deadband_ticks", 0))
        if self.buy_lower_deadband_ticks < 0:
            raise ValueError("buy_lower_deadband_ticks must be >= 0")
        # Cancel working buys this long before the regular close: a DAY limit
        # resting at the bell is filled by the closing auction.
        self.cancel_buys_before_close_seconds = float(
            config.get("cancel_buys_before_close_seconds", 0.0)
        )
        if self.cancel_buys_before_close_seconds < 0:
            raise ValueError("cancel_buys_before_close_seconds must be >= 0")
        self._pre_close_cancel_announced = False
        # Buy pause after a losing round trip: a realized loss is evidence the
        # day is going against us; do not re-enter for the rest of the session
        # ("session"), for N seconds (number), or never pause (0 / "off").
        self.buy_pause_after_loss_mode, self.buy_pause_after_loss_seconds = (
            _parse_buy_pause_after_loss(config.get("buy_pause_after_loss"))
        )
        self._market_tz = ZoneInfo(str(config["market_timezone"]))
        self._buy_pause_until_ts = 0.0
        self._buy_pause_day: Optional[datetime.date] = None
        self._buy_pause_announced = False
        self._cycle_realized_pnl = 0.0  # realized P&L since the position was last flat

        self.target_conid: Optional[int] = None
        self.open_orders_snapshot_done = False
        self.adoption_phase = False
        self._adoption_seen_sells: List[LiveOrder] = []
        self._working_sell_qty_by_order: Dict[int, int] = {}
        self._prev_us_regular_hours: bool | None = None
        self._last_order_update_log_key: Dict[int, Tuple[int, int, int, float]] = {}

        self.ledger = PositionLedger.open(
            "market_maker", config, client_id=self.client_id, account=raw_acct
        )
        if not self.ignore_ledger:
            sync_attrs_from_ledger(
                self.ledger,
                self,
                qty_attr="position_size",
                avg_attr="avg_cost",
                clamp_qty_nonneg=True,
            )
        self.logger.info(
            "market_maker %s %s/%s client_id=%s ignore_ledger=%s "
            "ledger_qty=%s ledger_avg=%.4f pos=%s avg=%.4f",
            self.contract.symbol,
            self.contract.exchange,
            self.contract.primaryExchange,
            self.client_id,
            self.ignore_ledger,
            self.ledger.qty,
            self.ledger.avg_cost_per_share,
            self.position_size,
            self.avg_cost,
        )

    def market_data_req_ids(self):
        """Market data request ids to cancel on shutdown."""
        return (self.market_data_req_id,)

    def assign_next_order_id(self, order_id: int) -> None:
        """Store the next usable order id from IB."""
        with self.lock:
            self.next_order_id = order_id

    def on_api_ready(self, order_id: int) -> None:
        """Mark connected and run ``startup`` on each ``nextValidId`` (incl. reconnect)."""
        with self.lock:
            self.connected_flag = True
            self.started = True
        self.logger.info("Connected to IBKR. nextValidId=%s", order_id)
        self.startup()

    def on_connection_closed(self) -> None:
        """Clear ``connected_flag`` when IB closes the socket."""
        with self.lock:
            self.connected_flag = False

    def _mark_shutdown(self) -> None:
        """Set ``shutdown_flag`` for the main loop."""
        with self.lock:
            self.shutdown_flag = True

    def shutdown_quotes(self) -> None:
        """Cancel working quotes and clear local order tracking."""
        self._nbbo.cancel()
        if self.cancel_open_orders_on_shutdown:
            if self.buy_order:
                self.cancel_live_order(self.buy_order)
            if self.sell_order:
                self.cancel_live_order(self.sell_order)
        else:
            self.logger.info(
                "Leaving open orders at IBKR (cancel_open_orders_on_shutdown=false)"
            )

    def marketDataType(self, reqId, marketDataType):
        """IB callback: record live/delayed data type."""
        if not self.is_nbbo_market_data_req(reqId):
            return
        self.market_data_type = marketDataType
        self.logger.debug(
            "Market data type update reqId=%s type=%s", reqId, marketDataType
        )
        if self.require_live_data and marketDataType != 1:
            self.logger.warning("Live data required, but market data type is %s", marketDataType)

    def startup(self):
        """Subscribe to market data and request startup snapshots."""
        self._nbbo.reset()
        self._market_data_subscribed = False
        with self.lock:
            self.open_orders_snapshot_done = False
            self.adoption_phase = True
            self.buy_order = None
            self.sell_order = None
            self._adoption_seen_sells = []
            self._working_sell_qty_by_order = {}

        self.request_contract_details()
        self.reqPositions()

        if self.client_id == 0:
            self.reqOpenOrders()          # binds currently open manual/TWS orders
            self.reqAutoOpenOrders(True)  # binds future manual/TWS orders
        else:
            self.reqAllOpenOrders()       # visibility only, not cancelable if id=0

        self.logger.debug(
            "Requested contract details, positions, open orders, and live market data."
        )

    def on_contract_resolved(self, contractDetails) -> None:
        """Record min tick and target conId after IB resolves the contract."""
        summary = contractDetails.contract
        mt = getattr(contractDetails, "minTick", None)
        new_min_tick: Optional[float] = None
        if mt is not None:
            try:
                v = float(mt)
                if v > 0:
                    new_min_tick = v
            except (TypeError, ValueError):
                pass

        with self.lock:
            self.contract_resolved = True
            self.target_conid = getattr(summary, "conId", None)
            if new_min_tick is not None:
                self.min_tick = new_min_tick

        self.logger.debug(
            "Resolved contract: conId=%s symbol=%s localSymbol=%s exchange=%s primaryExchange=%s currency=%s minTick=%s",
            getattr(summary, "conId", None),
            getattr(summary, "symbol", None),
            getattr(summary, "localSymbol", None),
            getattr(summary, "exchange", None),
            getattr(summary, "primaryExchange", None),
            getattr(summary, "currency", None),
            getattr(contractDetails, "minTick", None),
        )

    def _is_target_contract(self, contract) -> bool:
        """True if contract matches configured symbol/secType."""
        if getattr(contract, "secType", None) != self.contract.secType:
            return False
        if getattr(contract, "currency", None) != self.contract.currency:
            return False

        if self.target_conid is not None and getattr(contract, "conId", None):
            return contract.conId == self.target_conid

        return (
            getattr(contract, "symbol", None) == self.contract.symbol
            and getattr(contract, "primaryExchange", None) == self.contract.primaryExchange
        )

    def _should_keep_order(self, incumbent: LiveOrder, candidate: LiveOrder) -> bool:
        """True if open order should be adopted by this bot."""
        if incumbent.remaining > 0 and candidate.remaining <= 0:
            return True
        if candidate.remaining > 0 and incumbent.remaining <= 0:
            return False

        active_statuses = {"PreSubmitted", "PendingSubmit", "Submitted"}
        incumbent_active = incumbent.status in active_statuses
        candidate_active = candidate.status in active_statuses
        if incumbent_active and not candidate_active:
            return True
        if candidate_active and not incumbent_active:
            return False

        return incumbent.order_id < candidate.order_id

    def _cancel_adopted_extra(self, live: LiveOrder):
        """Cancel a duplicate adopted order that lost the adoption tie-break."""
        try:
            safe_cancel_order(self, live.order_id)
            with self.lock:
                self._drop_working_sell(live.order_id)
            self.logger.warning(
                "Cancelling extra adopted order id=%s side=%s px=%.2f qty=%s status=%s",
                live.order_id,
                live.side,
                live.price,
                live.qty,
                live.status,
            )
        except Exception as e:
            self.logger.exception(
                "Failed to cancel extra adopted order id=%s side=%s: %s",
                live.order_id,
                live.side,
                e,
            )

    def _cancel_orphan_open_sell(self, live: LiveOrder) -> None:
        """Cancel a working sell that is not our tracked ``sell_order``."""
        if live.status in self._NON_CANCELLABLE_ORDER_STATUSES:
            with self.lock:
                self._drop_working_sell(live.order_id)
            self.logger.debug(
                "Skipping cancel of non-cancellable orphan sell id=%s "
                "px=%.2f qty=%s status=%s",
                live.order_id,
                live.price,
                live.qty,
                live.status,
            )
            return
        try:
            safe_cancel_order(self, live.order_id)
            with self.lock:
                self._drop_working_sell(live.order_id)
            self.logger.warning(
                "Cancelling orphan sell id=%s px=%.2f qty=%s status=%s",
                live.order_id,
                live.price,
                live.qty,
                live.status,
            )
        except Exception as e:
            self.logger.exception(
                "Failed to cancel orphan sell id=%s: %s",
                live.order_id,
                e,
            )

    def _record_adoption_seen_sell(self, live: LiveOrder) -> None:
        """Track every working sell reported during the open-order snapshot."""
        for i, seen in enumerate(self._adoption_seen_sells):
            if seen.order_id == live.order_id:
                self._adoption_seen_sells[i] = live
                return
        self._adoption_seen_sells.append(live)

    def _cancel_adoption_sell_stragglers(self) -> None:
        """Cancel working sells seen at startup except the one we kept."""
        with self.lock:
            keep_id = self.sell_order.order_id if self.sell_order is not None else None
            stragglers = [
                seen
                for seen in self._adoption_seen_sells
                if keep_id is None or seen.order_id != keep_id
            ]
            self._adoption_seen_sells = []

        for seen in stragglers:
            self._cancel_adopted_extra(seen)

    def _note_working_sell_qty(self, order_id: int, working: int, *, status: str) -> None:
        """Track open sell size by order id for short-prevention caps."""
        oid = int(order_id)
        if working <= 0 or status in self._TERMINAL_ORDER_STATUSES:
            self._working_sell_qty_by_order.pop(oid, None)
        else:
            self._working_sell_qty_by_order[oid] = int(working)

    def _drop_working_sell(self, order_id: int) -> None:
        self._working_sell_qty_by_order.pop(int(order_id), None)

    def _other_working_sell_exposure(self, exclude_order_id: Optional[int] = None) -> int:
        """Sum working sell qty excluding the order being amended."""
        exclude = int(exclude_order_id) if exclude_order_id is not None else None
        return sum(
            qty
            for oid, qty in self._working_sell_qty_by_order.items()
            if exclude is None or oid != exclude
        )

    def _format_nbbo_for_log(self) -> str:
        """Current NBBO snapshot for log lines (call under ``self.lock`` or accept race)."""
        with self.lock:
            bid = self.quote.bid
            ask = self.quote.ask
            bid_sz = self.quote.bid_size
            ask_sz = self.quote.ask_size
        if bid is None or ask is None:
            return "NBBO bid=? ask=?"
        return (
            f"NBBO bid={float(bid):.2f} ask={float(ask):.2f} "
            f"bid_sz={bid_sz} ask_sz={ask_sz}"
        )

    def _log_session_nbbo_once(self) -> None:
        """Log NBBO once per session when the first paired quote arrives."""
        with self.lock:
            if self._session_nbbo_logged:
                return
            self._session_nbbo_logged = True
            bid = self.quote.bid
            ask = self.quote.ask
        self.logger.info("%s (session start)", self._format_nbbo_for_log())
        if bid is not None and ask is not None:
            self._last_nbbo_log_prices = (round(float(bid), 2), round(float(ask), 2))

    def _note_nbbo_ok(self, now: float) -> None:
        """Record a valid NBBO update (caller holds ``self.lock`` or is single-threaded)."""
        self.last_nbbo_ok_ts = now
        self._nbbo_ok_history.append(float(now))
        bid, ask = self.quote.bid, self.quote.ask
        if bid is None:
            return
        bid = float(bid)
        # Quotes wider than the buy spread cap are junk prints (28.51 against
        # 30.99); keep them out of both the raise-cap and move-gate histories.
        if ask is None:
            self._bid_history.append((float(now), bid))
            return
        ask = float(ask)
        if not self._spread_ok_for_quoting(bid, ask):
            return
        self._bid_history.append((float(now), bid))
        self._mid_history.append((float(now), (bid + ask) / 2.0))

    def _spread_ok_for_quoting(self, bid: float, ask: float) -> bool:
        return self.max_quote_spread <= 0 or (ask - bid) <= self.max_quote_spread + 1e-9

    def _gate_buy_on_spread(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        """No buy (and pull a working one) while the spread exceeds ``max_quote_spread``."""
        if buy_px is None or buy_qty <= 0 or self.max_quote_spread <= 0:
            return buy_qty, buy_px
        with self.lock:
            bid, ask = self.quote.bid, self.quote.ask
        if bid is None or ask is None or self._spread_ok_for_quoting(float(bid), float(ask)):
            self._spread_gate_announced = False
            return buy_qty, buy_px
        if not self._spread_gate_announced:
            self._spread_gate_announced = True
            self.logger.info(
                "Buy held: spread %.2f exceeds max_quote_spread %.2f [%s]",
                float(ask) - float(bid),
                self.max_quote_spread,
                self._format_nbbo_for_log(),
            )
        return 0, None

    def _gate_sell_on_spread(
        self, sell_qty: int, sell_px: Optional[float]
    ) -> Tuple[int, Optional[float]]:
        """Do not price a sell from a junk quote (spread > ``max_quote_spread``).

        A working sell keeps its current limit; a new sell waits for a sane
        book. Cancel requests pass through.
        """
        if sell_px is None or sell_qty <= 0 or self.max_quote_spread <= 0:
            return sell_qty, sell_px
        with self.lock:
            bid, ask = self.quote.bid, self.quote.ask
            working = self.sell_order.price if self.sell_order else None
        if bid is None or ask is None or self._spread_ok_for_quoting(float(bid), float(ask)):
            self._sell_spread_gate_announced = False
            return sell_qty, sell_px
        if not self._sell_spread_gate_announced:
            self._sell_spread_gate_announced = True
            if working is None:
                self.logger.info(
                    "Sell held: spread %.2f exceeds max_quote_spread %.2f [%s]",
                    float(ask) - float(bid),
                    self.max_quote_spread,
                    self._format_nbbo_for_log(),
                )
            else:
                self.logger.info(
                    "Sell limit held at %.2f (wanted %.2f): spread %.2f exceeds "
                    "max_quote_spread %.2f [%s]",
                    float(working),
                    float(sell_px),
                    float(ask) - float(bid),
                    self.max_quote_spread,
                    self._format_nbbo_for_log(),
                )
        if working is None:
            return 0, None
        return sell_qty, float(working)

    def _seconds_until_close(self, *, now: float) -> float:
        """Seconds until ``market_close_hour`` today in the market timezone (negative after)."""
        local = datetime.datetime.fromtimestamp(float(now), tz=self._market_tz)
        close = local.replace(
            hour=int(self.config["market_close_hour"]), minute=0, second=0, microsecond=0
        )
        return (close - local).total_seconds()

    def _in_pre_close_window(self, *, now: float) -> bool:
        if self.cancel_buys_before_close_seconds <= 0:
            return False
        left = self._seconds_until_close(now=now)
        return 0.0 <= left <= self.cancel_buys_before_close_seconds

    def _gate_buy_on_pre_close(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        if buy_px is None or buy_qty <= 0 or not self._in_pre_close_window(now=now):
            return buy_qty, buy_px
        return 0, None

    def _cancel_buy_before_close(self, *, now: float) -> None:
        """Watchdog hook: pull a working buy inside the pre-close window."""
        if not self._in_pre_close_window(now=now):
            self._pre_close_cancel_announced = False
            return
        with self.lock:
            working = self.buy_order is not None
        if not working:
            return
        if not self._pre_close_cancel_announced:
            self._pre_close_cancel_announced = True
            self.logger.info(
                "Cancelling working buy %.0fs before the close (closing auction would fill it)",
                self._seconds_until_close(now=now),
            )
        self.place_or_replace_buy(0, None)

    def _recent_move_pct(self, *, now: float) -> Optional[float]:
        """Signed percent change of the mid versus the latest mid at or before
        ``now - buy_move_window_seconds``; ``None`` when history is shorter."""
        cutoff = float(now) - float(self.buy_move_window_seconds)
        then: Optional[float] = None
        latest: Optional[float] = None
        for ts, mid in self._mid_history:
            if ts <= cutoff:
                then = mid
            latest = mid
        if then is None or latest is None or then <= 0:
            return None
        return (latest - then) / then * 100.0

    def _gate_buy_on_recent_move(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        """No buy (and pull a working one) while the mid has moved more than
        ``buy_max_move_pct`` over the window.

        Once tripped, stays shut until |move| is back within
        ``buy_move_rearm_pct`` so a move hovering at the limit does not
        place and cancel the buy every cycle.
        """
        if buy_px is None or buy_qty <= 0 or self.buy_max_move_pct <= 0:
            return buy_qty, buy_px
        with self.lock:
            move = self._recent_move_pct(now=now)
        tripped = self._move_gate_announced
        limit = self.buy_move_rearm_pct if tripped else self.buy_max_move_pct
        if move is None or abs(move) <= limit:
            if tripped:
                self._move_gate_announced = False
                self.logger.info(
                    "Buy move gate re-armed: mid move %+.2f%% back within %.2f%% [%s]",
                    move if move is not None else 0.0,
                    self.buy_move_rearm_pct,
                    self._format_nbbo_for_log(),
                )
            return buy_qty, buy_px
        if not self._move_gate_announced:
            self._move_gate_announced = True
            self.logger.info(
                "Buy held: mid moved %+.2f%% in %.0fs (limit %.2f%%) [%s]",
                move,
                self.buy_move_window_seconds,
                self.buy_max_move_pct,
                self._format_nbbo_for_log(),
            )
        return 0, None

    def _confirmed_bid(self, *, now: float) -> Optional[float]:
        """Lowest bid seen over the raise-confirm window.

        Includes the last update at or before the window start, since that is
        the level prevailing when the window opened. ``None`` when no update is
        that old: the bid has not been observed for a full window yet.
        """
        cutoff = float(now) - float(self.buy_raise_confirm_seconds)
        prior: Optional[float] = None
        lowest: Optional[float] = None
        for ts, bid in self._bid_history:
            if ts <= cutoff:
                prior = bid
            elif lowest is None or bid < lowest:
                lowest = bid
        if prior is None:
            return None
        return prior if lowest is None else min(prior, lowest)

    def _cap_buy_raise_to_confirmed_bid(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        """Do not follow a rising bid faster than it is confirmed.

        A raise (or a new buy) is shifted down by however much the live bid
        exceeds the bid level that has held for ``buy_raise_confirm_seconds``.
        Lowering a working buy is never delayed.
        """
        if buy_px is None or buy_qty <= 0 or self.buy_raise_confirm_seconds <= 0:
            return buy_qty, buy_px
        with self.lock:
            bid = self.quote.bid
            working = self.buy_order.price if self.buy_order else None
            confirmed = self._confirmed_bid(now=now)
        if bid is None:
            return buy_qty, buy_px
        if working is not None and float(buy_px) <= float(working) + 1e-9:
            return buy_qty, buy_px
        if confirmed is None:
            if working is None:
                self.logger.info(
                    "Buy held: bid not yet observed for %.0fs [%s]",
                    self.buy_raise_confirm_seconds,
                    self._format_nbbo_for_log(),
                )
                return 0, None
            return buy_qty, float(working)
        unconfirmed_rise = float(bid) - float(confirmed)
        if unconfirmed_rise <= 1e-9:
            self._raise_cap_announced = False
            return buy_qty, buy_px
        tick = self._effective_min_tick()
        capped = max(tick, float(buy_px) - unconfirmed_rise)
        capped = math.floor(capped / tick + 1e-6) * tick
        capped = round(capped, 10)
        if working is not None and capped <= float(working) + 1e-9:
            capped = float(working)
        if not self._raise_cap_announced:
            self._raise_cap_announced = True
            self.logger.info(
                "Buy raise capped at %.2f (wanted %.2f): bid %.2f above %.2f held for %.0fs [%s]",
                capped,
                buy_px,
                bid,
                confirmed,
                self.buy_raise_confirm_seconds,
                self._format_nbbo_for_log(),
            )
        return buy_qty, capped

    def _market_day(self, now: float) -> datetime.date:
        return datetime.datetime.fromtimestamp(float(now), tz=self._market_tz).date()

    def _start_buy_pause(self, *, now: float) -> None:
        """Begin the post-loss buy pause per ``buy_pause_after_loss_mode``."""
        mode = self.buy_pause_after_loss_mode
        if mode == "session":
            self._buy_pause_day = self._market_day(now)
            until = "rest of session"
        elif mode == "seconds":
            self._buy_pause_until_ts = float(now) + float(self.buy_pause_after_loss_seconds)
            until = f"{self.buy_pause_after_loss_seconds:.0f}s"
        else:
            return
        self._buy_pause_announced = False
        self.logger.info(
            "Buy pause started after losing round trip (%s) [%s]",
            until,
            self._format_nbbo_for_log(),
        )

    def _buy_paused(self, *, now: float) -> bool:
        mode = self.buy_pause_after_loss_mode
        if mode == "session":
            return (
                self._buy_pause_day is not None
                and self._market_day(now) == self._buy_pause_day
            )
        if mode == "seconds":
            return float(now) < self._buy_pause_until_ts
        return False

    def _note_fill_for_loss_pause(
        self, side: str, pnl_delta: float, position_after: int, *, now: float
    ) -> None:
        """Track realized P&L per position cycle; pause buys when a cycle closes at a loss.

        Caller holds ``self.lock``.
        """
        if side == "BUY":
            return
        self._cycle_realized_pnl += float(pnl_delta)
        if int(position_after) > 0:
            return
        if self._cycle_realized_pnl < -1e-9:
            self._start_buy_pause(now=now)
        self._cycle_realized_pnl = 0.0

    def _gate_buy_on_loss_pause(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        """No buys while paused after a losing round trip (a working buy is cancelled)."""
        if buy_px is None or buy_qty <= 0:
            return buy_qty, buy_px
        if not self._buy_paused(now=now):
            return buy_qty, buy_px
        if not self._buy_pause_announced:
            self._buy_pause_announced = True
            self.logger.info(
                "Buy held: paused after losing round trip [%s]",
                self._format_nbbo_for_log(),
            )
        return 0, None

    def _gate_buy(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        """All pre-placement buy gates, cheapest first: pre-close, loss pause,
        spread, recent move, NBBO freshness, bid persistence."""
        buy_qty, buy_px = self._gate_buy_on_pre_close(buy_qty, buy_px, now=now)
        buy_qty, buy_px = self._gate_buy_on_loss_pause(buy_qty, buy_px, now=now)
        buy_qty, buy_px = self._gate_buy_on_spread(buy_qty, buy_px, now=now)
        buy_qty, buy_px = self._gate_buy_on_recent_move(buy_qty, buy_px, now=now)
        buy_qty, buy_px = self._gate_buy_on_nbbo_freshness(buy_qty, buy_px, now=now)
        return self._cap_buy_raise_to_confirmed_bid(buy_qty, buy_px, now=now)

    def _nbbo_confirmed_for_buy(self, *, now: float) -> bool:
        """True when enough valid NBBO updates arrived inside the freshness window."""
        need = int(self.buy_place_min_nbbo_updates)
        if need <= 0:
            return True
        cutoff = float(now) - float(self.buy_place_nbbo_window_seconds)
        recent = sum(1 for ts in self._nbbo_ok_history if ts >= cutoff)
        return recent >= need

    def _gate_buy_on_nbbo_freshness(
        self, buy_qty: int, buy_px: Optional[float], *, now: float
    ) -> Tuple[int, Optional[float]]:
        """Suppress new/raised buys until the NBBO is confirmed; lowering is free.

        Returns the ``(qty, px)`` to hand to :meth:`place_or_replace_buy`.
        """
        if buy_px is None or buy_qty <= 0:
            return buy_qty, buy_px
        with self.lock:
            confirmed = self._nbbo_confirmed_for_buy(now=now)
            working = self.buy_order.price if self.buy_order else None
        if confirmed:
            return buy_qty, buy_px
        if working is None:
            self.logger.info(
                "Buy held: NBBO not confirmed (%s valid updates in %.0fs needed) [%s]",
                self.buy_place_min_nbbo_updates,
                self.buy_place_nbbo_window_seconds,
                self._format_nbbo_for_log(),
            )
            return 0, None
        if float(buy_px) > float(working):
            self.logger.info(
                "Buy raise held at %.2f (wanted %.2f): NBBO not confirmed [%s]",
                working,
                buy_px,
                self._format_nbbo_for_log(),
            )
            return buy_qty, float(working)
        return buy_qty, buy_px

    def _on_coalesced_nbbo(self, bid: float, ask: float) -> None:
        """Update ``ref_price`` from coalesced bid/ask mid."""
        log_msg = None
        with self.lock:
            self.quote.bid = bid
            self.quote.ask = ask
            self._nbbo.satisfy_pair_for_quoting()
            now = time.time()
            self.quote.last_update_ts = now
            self._note_nbbo_ok(now)
            if self.log_bid_ask_ticks:
                prices = (round(float(bid), 2), round(float(ask), 2))
                if prices != self._last_nbbo_log_prices:
                    self._last_nbbo_log_prices = prices
                    log_msg = (
                        f"NBBO coalesced bid={bid:.2f} ask={ask:.2f} "
                        f"bid_sz={self.quote.bid_size} ask_sz={self.quote.ask_size}"
                    )
        self._log_session_nbbo_once()
        if log_msg:
            self.logger.info(log_msg)
        self.maybe_manage_quotes()

    def tickPrice(self, reqId, tickType, price, attrib):
        """IB callback: stage bid/ask ticks for NBBO coalescing."""
        if not self.is_nbbo_market_data_req(reqId):
            return
        self.note_market_data_tick()
        self._nbbo.stage_tick_price(int(tickType), float(price))

    def tickSize(self, reqId, tickType, size):
        """IB callback: update bid/ask size from market data."""
        if not self.is_nbbo_market_data_req(reqId):
            return
        self.note_market_data_tick()

        updated = False
        with self.lock:
            if tickType == 0:
                self.quote.bid_size = int(size)
                updated = True
            elif tickType == 3:
                self.quote.ask_size = int(size)
                updated = True
            else:
                return

            # Size-only ticks still mean live NBBO data; refresh freshness for staleness / watchdog.
            now = time.time()
            self.quote.last_update_ts = now
            if (
                self.quote.bid is not None
                and self.quote.ask is not None
                and self.quote.bid < self.quote.ask
            ):
                self._note_nbbo_ok(now)

        if updated:
            self.maybe_manage_quotes()

    def _apply_ib_position(self, qty: int, avg_cost: float) -> None:
        """Set ``position_size`` / ``avg_cost`` from IB (caller holds ``self.lock``)."""
        self.position_size = max(0, int(qty))
        self.avg_cost = float(avg_cost) if self.position_size > 0 else 0.0

    def _apply_fill_to_trading_position(
        self, side: str, shares: int, px: float
    ) -> None:
        """Update in-memory position from a fill when ``ignore_ledger`` (caller holds lock)."""
        shares = int(shares)
        if shares <= 0:
            return
        px = float(px)
        pos = int(self.position_size)
        avg = float(self.avg_cost)
        if side == "BUY":
            if pos >= 0:
                avg = average_cost_after_purchase(pos, avg, shares, px)
            pos += shares
        else:
            sold = min(shares, max(0, pos))
            if sold > 0 and avg > 0:
                self.realized_pnl += sold * (px - avg)
            pos -= sold
            if pos <= 0:
                avg = 0.0
        self.position_size = max(0, pos)
        self.avg_cost = avg if self.position_size > 0 else 0.0

    def _max_sell_qty(self) -> int:
        """Shares available to sell (ledger-capped, or full IB position when ignoring ledger)."""
        if self.ignore_ledger:
            return max(0, int(self.position_size))
        return max_sell_shares(self.ledger)

    def position(self, account, contract, position, avgCost):
        """IB callback: reconcile IB position snapshot with ledger."""
        if contract.symbol != self.contract.symbol or contract.secType != self.contract.secType:
            return
        if self.account_filter and account != self.account_filter:
            return

        ib_qty = int(position)
        ib_avg = float(avgCost)
        with self.lock:
            self.account = account
            if self.ignore_ledger:
                self.ledger.record_ib_snapshot(account, ib_qty)
                self.ledger.save()
                self._apply_ib_position(ib_qty, ib_avg)
            else:
                handle_ledger_ib_position(
                    self.ledger,
                    account,
                    ib_qty,
                    ib_avg,
                    contract=contract,
                    logger=self.logger,
                )
                sync_attrs_from_ledger(
                    self.ledger,
                    self,
                    qty_attr="position_size",
                    avg_attr="avg_cost",
                    clamp_qty_nonneg=True,
                )

        self.logger.debug(
            "Position update account=%s symbol=%s ignore_ledger=%s pos=%s "
            "avg=%.4f ledger_qty=%s ib_snapshot_qty=%s",
            account,
            contract.symbol,
            self.ignore_ledger,
            self.position_size,
            self.avg_cost,
            self.ledger.qty,
            self.ledger.ib_snapshot_qty,
        )

    def positionEnd(self):
        """IB callback: position snapshot complete."""
        self.logger.debug("Initial position snapshot complete.")

    @staticmethod
    def _sell_working_remaining_from_ib(
        total_qty: int, filled: int, raw_remaining: Optional[int]
    ) -> int:
        """Shares still open on a sell, from IB ``openOrder`` / ``orderStatus`` fields.

        IB sometimes sets ``remaining`` equal to ``totalQuantity`` before ``filled`` is
        applied; prefer ``totalQuantity - filled`` when that yields a smaller value.
        """
        total = max(0, int(total_qty))
        filled_i = max(0, int(filled))
        implied = max(0, total - filled_i)
        if raw_remaining is None:
            return implied
        raw = max(0, int(raw_remaining))
        if filled_i > 0 and raw > implied:
            return implied
        if raw > total:
            return implied
        return raw

    def _log_order_qty_update_if_changed(
        self,
        order_id: int,
        side: str,
        *,
        prior_working: int,
        working: int,
        total_qty: int,
        filled: int,
        px: float,
    ) -> None:
        """INFO once per distinct working-size/price snapshot; DEBUG on repeats."""
        key = (int(working), int(total_qty), int(filled), round(float(px), 2))
        prev = self._last_order_update_log_key.get(int(order_id))
        if side == "SELL":
            msg = (
                "Order update id=%s side=SELL working_remaining %s->%s "
                "(totalQty=%s filled=%s) px=%.2f"
            )
            args = (order_id, prior_working, working, total_qty, filled, px)
        else:
            msg = "Order update id=%s side=%s qty %s->%s px=%.2f"
            args = (order_id, side, prior_working, working, px)
        if prev == key:
            self.logger.debug(msg, *args)
            return
        self._last_order_update_log_key[int(order_id)] = key
        self.logger.info(msg, *args)

    def openOrder(self, orderId, contract, order, orderState):
        """IB callback: track working orders for this symbol."""
        if not self._is_target_contract(contract):
            return
        if not open_order_belongs_to_client(order, self.client_id):
            return

        side = order.action.upper()
        if side not in {"BUY", "SELL"}:
            return
        if getattr(order, "orderType", "") != "LMT":
            return

        filled = int(getattr(orderState, "filled", 0) or 0)
        total_qty = int(float(order.totalQuantity))
        raw_remaining = getattr(orderState, "remaining", None)
        if side == "SELL":
            working = self._sell_working_remaining_from_ib(
                total_qty, filled, raw_remaining
            )
            live_qty = working
            remaining = working
        else:
            if raw_remaining is None:
                remaining = max(0, total_qty - filled)
            else:
                remaining = int(raw_remaining)
            live_qty = total_qty

        live = LiveOrder(
            order_id=orderId,
            side=side,
            price=float(order.lmtPrice) if getattr(order, "lmtPrice", None) is not None else 0.0,
            qty=live_qty,
            status=orderState.status,
            filled=filled,
            remaining=remaining,
            total_qty=total_qty,
        )

        if not self.adoption_phase:
            if side == "SELL":
                with self.lock:
                    tracked_id = (
                        self.sell_order.order_id if self.sell_order is not None else None
                    )
                if tracked_id != orderId:
                    self._cancel_orphan_open_sell(live)
                    return

        if side == "SELL":
            with self.lock:
                self._note_working_sell_qty(orderId, live.qty, status=live.status)

        if not self.adoption_phase:
            prior_qty: Optional[int] = None
            with self.lock:
                if side == "BUY" and self.buy_order and self.buy_order.order_id == orderId:
                    prior_qty = self.buy_order.qty
                    self.buy_order = live
                elif side == "SELL" and self.sell_order and self.sell_order.order_id == orderId:
                    prior_qty = self._sell_working_open_qty(self.sell_order)
                    self.sell_order = live
            if prior_qty is not None and prior_qty != live.qty:
                self._log_order_qty_update_if_changed(
                    orderId,
                    live.side,
                    prior_working=prior_qty,
                    working=live.qty,
                    total_qty=live.total_qty,
                    filled=live.filled,
                    px=live.price,
                )
            else:
                self.logger.debug(
                    "openOrder refresh id=%s side=%s working=%s totalQty=%s filled=%s "
                    "px=%.2f status=%s",
                    orderId,
                    live.side,
                    live.qty,
                    live.total_qty,
                    live.filled,
                    live.price,
                    live.status,
                )
            return

        extra_to_cancel = None

        with self.lock:
            if side == "SELL":
                self._record_adoption_seen_sell(live)
            if side == "BUY":
                incumbent = self.buy_order
                if incumbent is None:
                    self.buy_order = live
                    action = "adopted"
                elif self._should_keep_order(incumbent, live):
                    extra_to_cancel = live
                    action = "kept-incumbent-cancel-candidate"
                else:
                    extra_to_cancel = incumbent
                    self.buy_order = live
                    action = "replaced-incumbent-cancel-old"
            else:
                incumbent = self.sell_order
                if incumbent is None:
                    self.sell_order = live
                    action = "adopted"
                elif self._should_keep_sell_adoption(incumbent, live):
                    extra_to_cancel = live
                    action = "kept-incumbent-cancel-candidate"
                else:
                    extra_to_cancel = incumbent
                    self.sell_order = live
                    action = "replaced-incumbent-cancel-old"

        self.logger.debug(
            "openOrder adoption id=%s side=%s totalQty=%s filled=%s working=%s "
            "px=%.2f status=%s action=%s",
            orderId,
            live.side,
            int(order.totalQuantity),
            filled,
            live.qty,
            live.price,
            live.status,
            action,
        )

        if extra_to_cancel is not None and extra_to_cancel.order_id != live.order_id:
            self._cancel_adopted_extra(extra_to_cancel)

    def _log_session_working_order(self, label: str, live: Optional[LiveOrder]) -> None:
        if live is None:
            return
        if live.side == "SELL":
            self.logger.info(
                "Session working %s id=%s totalQty=%s filled=%s working_remaining=%s "
                "px=%.2f status=%s",
                label,
                live.order_id,
                live.total_qty or (live.filled + live.qty),
                live.filled,
                live.qty,
                live.price,
                live.status,
            )
        else:
            self.logger.info(
                "Session working %s id=%s qty=%s px=%.2f status=%s",
                label,
                live.order_id,
                live.qty,
                live.price,
                live.status,
            )

    def openOrderEnd(self):
        """IB callback: open-order snapshot complete."""
        self._cancel_adoption_sell_stragglers()
        with self.lock:
            self.open_orders_snapshot_done = True
            self.adoption_phase = False
            buy = self.buy_order
            sell = self.sell_order
        if buy is None and sell is None:
            self.logger.debug("Open-order snapshot complete (no working orders for symbol)")
            return
        self._log_session_working_order("buy", buy)
        self._log_session_working_order("sell", sell)

    def orderStatus(
        self,
        orderId,
        status,
        filled,
        remaining,
        avgFillPrice,
        permId,
        parentId,
        lastFillPrice,
        clientId,
        whyHeld,
        mktCapPrice,
    ):
        """IB callback: track fills and trigger resync on terminal status."""
        if not order_status_clients_match(clientId, self.client_id):
            return
        ib_cancelled = False
        with self.lock:
            target = None
            if self.buy_order and self.buy_order.order_id == orderId:
                target = self.buy_order
            elif self.sell_order and self.sell_order.order_id == orderId:
                target = self.sell_order

            if target:
                target.status = status
                target.filled = int(filled)
                if target.side == "SELL":
                    total = target.total_qty or (
                        int(target.filled) + max(int(target.qty), int(remaining))
                    )
                    working = self._sell_working_remaining_from_ib(
                        total, int(filled), int(remaining)
                    )
                    target.total_qty = total
                    target.qty = working
                    target.remaining = working
                else:
                    target.remaining = int(remaining)

                # A cancel/inactive status is terminal whatever ``remaining``
                # says (IB reports the unfilled qty, not 0). Our own cancels
                # clear tracking first, so reaching here means IB killed it.
                ib_cancelled = status in self._IB_CANCELLED_ORDER_STATUSES
                if ib_cancelled or (
                    status in self._TERMINAL_ORDER_STATUSES and int(remaining) == 0
                ):
                    if target.side == "BUY":
                        self.buy_order = None
                    elif target.side == "SELL":
                        self.sell_order = None
                    self._drop_working_sell(orderId)
                elif target.side == "SELL":
                    self._note_working_sell_qty(orderId, target.qty, status=status)

        if target is not None and ib_cancelled:
            self.logger.warning(
                "Order %s by IB id=%s side=%s px=%.2f remaining=%s; dropped from "
                "tracking, will re-quote [%s]",
                status,
                orderId,
                target.side,
                float(target.price),
                int(remaining),
                self._format_nbbo_for_log(),
            )

        if status == "Filled":
            self.logger.info(
                "orderStatus id=%s Filled filled=%s avgFill=%.4f",
                orderId,
                filled,
                float(avgFillPrice or 0.0),
            )
        else:
            self.logger.debug(
                "orderStatus id=%s status=%s filled=%s remaining=%s avgFill=%.4f",
                orderId,
                status,
                filled,
                remaining,
                float(avgFillPrice or 0.0),
            )

    def error(
        self,
        reqId: Any,
        errorTime: Any,
        errorCode: Any,
        errorString: Any,
        advancedOrderReject: str = "",
    ) -> None:
        """IB callback: log, then drop a tracked order IB reports as dead."""
        super().error(reqId, errorTime, errorCode, errorString, advancedOrderReject)
        self._drop_tracked_order_on_dead_error(reqId, errorCode, errorString)

    def _drop_tracked_order_on_dead_error(
        self, req_id: Any, error_code: Any, error_string: Any
    ) -> None:
        """Forget a tracked order whose id IB says is not live, so it is re-quoted.

        Without this a buy IB cancelled (202 is suppressed by config) stays
        tracked, every modify draws 103 Duplicate order id, and the bot sits
        with no bid in the market believing it has one.
        """
        try:
            code = int(error_code)
            oid = int(req_id)
        except (TypeError, ValueError):
            return
        if code not in self._ORDER_DEAD_ERROR_CODES:
            return
        with self.lock:
            if self.buy_order is not None and self.buy_order.order_id == oid:
                dead = self.buy_order
                self.buy_order = None
            elif self.sell_order is not None and self.sell_order.order_id == oid:
                dead = self.sell_order
                self.sell_order = None
                self._drop_working_sell(oid)
            else:
                return
        self.logger.warning(
            "Tracked %s id=%s px=%.2f qty=%s is not live at IB (error %s: %s); "
            "dropped from tracking, will re-quote [%s]",
            dead.side,
            oid,
            float(dead.price),
            dead.qty,
            code,
            str(error_string or "").strip(),
            self._format_nbbo_for_log(),
        )

    def execDetails(self, reqId, contract, execution):
        """IB callback: apply fills to the position ledger."""
        if not self._is_target_contract(contract):
            return
        if not execution_belongs_to_client(execution, self.client_id):
            return

        fill = execution_fill_tuple(execution)
        if fill is None:
            return
        side, shares, px = fill
        side_raw = str(getattr(execution, "side", "")).upper()

        with self.lock:
            self.gross_shares_traded += shares
            self.volume.record_fill(side, shares)
            pnl_before = self.realized_pnl

            if self.ignore_ledger:
                self._apply_fill_to_trading_position(side, shares, px)
            else:
                if (
                    side_raw in ("SLD", "SELL")
                    and self.ledger.qty > 0
                    and self.ledger.avg_cost > 0
                ):
                    sellable = min(self.ledger.qty, shares)
                    self.realized_pnl += sellable * (px - self.ledger.avg_cost)

                exec_id = getattr(execution, "execId", None)
                if self.ledger.apply_fill(side, shares, px, exec_id=exec_id):
                    sync_attrs_from_ledger(
                        self.ledger,
                        self,
                        qty_attr="position_size",
                        avg_attr="avg_cost",
                        clamp_qty_nonneg=True,
                    )
                    self.ledger.save()

            self._note_fill_for_loss_pause(
                side,
                self.realized_pnl - pnl_before,
                self.position_size,
                now=time.time(),
            )

        self.logger.info(
            "Fill %s %s @ %.4f pos=%s gross=%s pnl=%.2f",
            side_raw,
            shares,
            px,
            self.position_size,
            self.gross_shares_traded,
            self.realized_pnl,
        )

        self.maybe_manage_quotes(force=True)

    def next_id(self) -> int:
        """Allocate and return the next order id (thread-safe)."""
        with self.lock:
            if self.next_order_id is None:
                raise RuntimeError("next_order_id not initialized")
            oid = self.next_order_id
            self.next_order_id += 1
            return oid

    @staticmethod
    def round_down_cent(x: float) -> float:
        """Round a price down to the nearest cent."""
        return math.floor(x * 100.0) / 100.0

    @staticmethod
    def round_up_cent(x: float) -> float:
        """Round a price up to the nearest cent."""
        return math.ceil(x * 100.0) / 100.0

    def _effective_min_tick(self) -> float:
        """Minimum price increment from contract details (fallback 0.01)."""
        with self.lock:
            t = float(self.min_tick)
            return t if t > 0 else 0.01

    def _quantize_to_tick(self, x: float) -> float:
        """Round ``x`` to the nearest valid tick increment."""
        t = self._effective_min_tick()
        n = round(x / t)
        return round(n * t, 10)

    def _order_account(self) -> Optional[str]:
        """Account id for ``placeOrder`` (config or first ``position`` callback)."""
        return trading_account_from_config(
            self.config, learned_account=self.account
        )

    def build_lmt_order(self, action: str, qty: int, px: float) -> Order:
        """Build a DAY limit order at ``px``."""
        o = Order()
        o.action = action
        o.orderType = "LMT"
        o.totalQuantity = qty
        o.lmtPrice = round(px, 2)
        o.tif = "DAY"
        o.outsideRth = False
        apply_order_account(o, self._order_account())
        return o

    def contract_for_place_order(self, order: Order):
        """Contract used with ``placeOrder`` (override to retarget exchange)."""
        return self.contract

    def can_open_new_long(self) -> bool:
        """True if position and gross share caps allow another buy."""
        with self.lock:
            if self.position_size >= self.max_position:
                return False
            if self.gross_shares_traded >= self.max_gross_shares:
                return False
            return True

    def max_sellable_qty(self) -> int:
        """Shares available to sell (non-negative qty)."""
        return self._max_sell_qty()

    def _market_invalid_reason_for_nbbo(
        self,
        bid: Optional[float],
        ask: Optional[float],
        last_update_ts: float,
    ) -> Optional[str]:
        """Return a reason string when NBBO is unusable for quoting, else None."""
        if bid is None:
            return "missing bid"
        if ask is None:
            return "missing ask"
        if not has_valid_nbbo(bid, ask):
            try:
                b = float(bid)
                a = float(ask)
            except (TypeError, ValueError):
                return "invalid nbbo"
            if b <= 0:
                return f"nonpositive bid {bid}"
            if a <= 0:
                return f"nonpositive ask {ask}"
            return f"crossed_or_locked bid={b:.2f} ask={a:.2f}"

        age = time.time() - last_update_ts
        if age > self.max_market_stale_seconds:
            return f"stale quote age={age:.1f}s max={self.max_market_stale_seconds:.1f}s"

        spread = ask - bid
        if spread < self.min_spread:
            return f"spread too small spread={spread:.2f} min={self.min_spread:.2f}"
        if spread > self.max_spread:
            return f"spread too wide spread={spread:.2f} max={self.max_spread:.2f}"

        if self.require_live_data and self.market_data_type not in (None, 1):
            return f"market data type not live type={self.market_data_type}"

        return None

    def market_invalid_reason(self) -> Optional[str]:
        """Why current ``quote`` state cannot support quoting (or None if OK)."""
        if self._nbbo._awaiting_pair_after_reset:
            return "awaiting paired NBBO (bid and ask since reset)"
        return self._market_invalid_reason_for_nbbo(
            self.quote.bid,
            self.quote.ask,
            self.quote.last_update_ts,
        )

    def us_regular_hours(self) -> bool:
        """True during configured regular session hours."""
        return regular_session_open(self.config)

    def _poll_session_hours(self) -> None:
        """Log session transitions and cancel quotes when the regular session closes."""
        in_hours = self.us_regular_hours()
        log_session_transition(
            self.logger,
            self.config,
            prev_in_hours=self._prev_us_regular_hours,
            in_hours=in_hours,
        )
        if not in_hours and self._prev_us_regular_hours is not False:
            self._cancel_working_quotes_flat_inventory()
        self._prev_us_regular_hours = in_hours

    def _cancel_working_quotes_flat_inventory(self) -> None:
        """Cancel working buy; cancel sell only when flat or short (no inventory to lift)."""
        self.place_or_replace_buy(0, None)
        if self.position_size <= 0:
            self.place_or_replace_sell(0, None)

    def _invalid_market_should_cancel_working(self, reason: str) -> bool:
        """Only cancel working orders for structural invalidity, not missing NBBO at startup."""
        if not self.cancel_on_invalid_market:
            return False
        transient = (
            "missing bid",
            "missing ask",
            "awaiting paired NBBO",
        )
        return not any(reason.startswith(prefix) for prefix in transient)

    def _abort_for_market_invalid_reason(self, reason: Optional[str]) -> bool:
        """If ``reason`` is set, optionally cancel working quotes and log; return True."""
        if reason is None:
            return False
        if self._invalid_market_should_cancel_working(reason):
            self._cancel_working_quotes_flat_inventory()
        if self.log_invalid_market_reasons:
            self.logger.debug("Not quoting: %s", reason)
        return True

    def _abort_quotes_if_market_invalid(self) -> bool:
        """If the book is not quotable, optionally cancel and log; return True to skip the rest."""
        return self._abort_for_market_invalid_reason(self.market_invalid_reason())

    @staticmethod
    def _quotes_pair_is_valid(buy_px: Optional[float], sell_px: Optional[float]) -> bool:
        """Quotes pair is valid."""
        return is_valid_quote_pair(buy_px, sell_px)

    def _abort_quotes_on_invalid_pair(
        self,
        buy_px: Optional[float],
        sell_px: Optional[float],
        warning_msg: str,
    ) -> bool:
        """If the buy/sell quote pair is unusable, cancel working quotes, log, return True."""
        if self._quotes_pair_is_valid(buy_px, sell_px):
            return False
        self._cancel_working_quotes_flat_inventory()
        self.logger.warning(warning_msg, buy_px, sell_px)
        return True

    def market_is_valid(self) -> bool:
        """Market is valid."""
        return self.market_invalid_reason() is None

    def _quote_engine_params(self) -> QuoteParams:
        """Engine parameters from live attributes (min tick may update at runtime)."""
        return QuoteParams(
            max_position=self.max_position,
            lot_size=self.base_qty,
            min_order_size=self.min_order_size,
            daily_volume_target=self.daily_volume_target,
            min_profit_per_share=self.min_profit_per_share,
            commission_per_share=self.commission_per_share,
            tick=self._effective_min_tick(),
            buy_spread_fractions=self.buy_spread_fractions,
            inventory_skew_spreads_per_lot=self.inventory_skew_spreads_per_lot,
            inventory_pull_lots=self.inventory_pull_lots,
            buy_improve_ticks=self.buy_improve_ticks,
        )

    def _sell_working_open_qty(self, live: LiveOrder) -> int:
        """Working size for a sell (prefer IB ``remaining``, else last ``qty``)."""
        if live.remaining > 0:
            return int(live.remaining)
        return int(live.qty)

    def _sell_order_total_quantity(
        self, desired_remaining: int, prior: Optional[LiveOrder]
    ) -> int:
        """IB ``totalQuantity`` for sells; amends must add shares already filled."""
        remaining = max(0, int(desired_remaining))
        if prior is None:
            return remaining
        return max(0, int(prior.filled)) + remaining

    def _needs_quote_despite_nbbo_throttle_with(
        self,
        position_size: int,
        sell_snap: Optional[Tuple[str, int, int]],
    ) -> bool:
        """Bypass NBBO throttle when inventory needs a sell quote refresh."""
        if position_size <= 0:
            return False
        if sell_snap is None:
            return True
        st, remaining, qty = sell_snap
        if st in {"Filled", "Cancelled", "ApiCancelled", "Inactive"}:
            return True
        if remaining <= 0 and st not in {
            "PreSubmitted",
            "PendingSubmit",
            "Submitted",
        }:
            return True
        open_qty = int(remaining) if remaining > 0 else int(qty)
        return open_qty < position_size

    def _needs_quote_despite_nbbo_throttle(self) -> bool:
        """If True, run a quote cycle even when bid/ask and NBBO sizes are unchanged.

        Covers: long inventory with no working sell, or a sell smaller than the position
        (e.g. after adding to the position, or stale adoption), so we place or bump size
        without waiting for an NBBO tick.
        """
        sell_snap = (
            (self.sell_order.status, self.sell_order.remaining, self.sell_order.qty)
            if self.sell_order
            else None
        )
        return self._needs_quote_despite_nbbo_throttle_with(self.position_size, sell_snap)

    def _should_keep_sell_adoption(self, incumbent: LiveOrder, candidate: LiveOrder) -> bool:
        """During ``reqOpenOrders`` adoption: prefer the sell that covers more shares."""
        pos = self.position_size
        ir = self._sell_working_open_qty(incumbent)
        cr = self._sell_working_open_qty(candidate)
        active_statuses = {"PreSubmitted", "PendingSubmit", "Submitted"}
        i_act = incumbent.status in active_statuses and ir > 0
        c_act = candidate.status in active_statuses and cr > 0
        if pos > 0 and i_act and c_act and ir != cr:
            return ir > cr
        return self._should_keep_order(incumbent, candidate)

    def is_same_order(self, live: Optional[LiveOrder], side: str, qty: int, px: float) -> bool:
        """True if working order already matches desired side, qty, and price."""
        if live is None:
            return False
        if live.side != side:
            return False

        if side == "SELL":
            live_open_qty = self._sell_working_open_qty(live)
        else:
            live_open_qty = live.qty
        if live_open_qty != qty:
            return False

        if not self._prices_match_for_replace(live, px):
            return False
        if live.status in {"Cancelled", "ApiCancelled", "Inactive"}:
            return False
        return True

    def _prices_match_for_replace(self, live: LiveOrder, px: float) -> bool:
        """True when ``px`` is close enough to ``live.price`` to skip replace.

        Same tick: no replace (also absorbs float noise). Buys additionally
        skip a *lowering* of at most ``buy_lower_deadband_ticks``: skew and
        spread jitter nudge the buy down a tick at a time, each nudge is a
        modification at IB for no benefit. Raises always go through so the
        tick ladder can follow a competing bid.
        """
        tick = self._effective_min_tick()
        diff_ticks = round(float(px) / tick) - round(float(live.price) / tick)
        if diff_ticks == 0:
            return True
        if live.side == "BUY" and diff_ticks < 0:
            return -diff_ticks <= self.buy_lower_deadband_ticks
        return False

    def cancel_live_order(self, live: Optional[LiveOrder]):
        """Cancel a tracked working order and clear local state."""
        if live is None:
            return

        oid = live.order_id
        side = live.side
        px = live.price
        qty = live.qty

        def _clear_local() -> None:
            with self.lock:
                if side == "BUY" and self.buy_order and self.buy_order.order_id == oid:
                    self.buy_order = None
                elif side == "SELL" and self.sell_order and self.sell_order.order_id == oid:
                    self.sell_order = None
                if side == "SELL":
                    self._drop_working_sell(oid)

        if live.status in self._NON_CANCELLABLE_ORDER_STATUSES:
            _clear_local()
            self.logger.debug(
                "Skip cancel; order already %s id=%s side=%s px=%.2f qty=%s",
                live.status,
                oid,
                side,
                px,
                qty,
            )
            return

        try:
            safe_cancel_order(self, oid)
            _clear_local()
            self.logger.info("Cancel order id=%s side=%s px=%.2f qty=%s", oid, side, px, qty)
        except Exception as e:
            self.logger.exception("Cancel failed for order id=%s side=%s: %s", oid, side, e)

    def _would_cross_open_order(self, side: str, px: float) -> bool:
        """True when ``px`` sits at/above our open sell (BUY) or at/below our open buy (SELL)."""
        if side == "BUY":
            other = self.sell_order
            return other is not None and float(px) >= float(other.price) - 1e-9
        other = self.buy_order
        return other is not None and float(px) <= float(other.price) + 1e-9

    def _refuse_crossing_order(
        self, side: str, qty: int, px: float, prior: Optional[LiveOrder]
    ) -> None:
        """Log and drop a crossing order; pull ``prior`` only if it crosses too."""
        other = self.sell_order if side == "BUY" else self.buy_order
        self.logger.warning(
            "Refusing %s qty=%s px=%.2f: would cross open %s id=%s px=%.2f [%s]",
            side,
            qty,
            px,
            other.side if other else "?",
            other.order_id if other else None,
            other.price if other else float("nan"),
            self._format_nbbo_for_log(),
        )
        if prior is not None and self._would_cross_open_order(side, prior.price):
            self.logger.warning(
                "Working %s id=%s px=%.2f also crosses; cancelling it.",
                side,
                prior.order_id,
                prior.price,
            )
            self.cancel_live_order(prior)

    def _place_or_replace_lmt(
        self, side: Literal["BUY", "SELL"], qty: int, px: Optional[float]
    ) -> None:
        """Place or replace lmt."""
        if side == "BUY":
            prior = self.buy_order
        else:
            prior = self.sell_order
            with self.lock:
                exclude_id = prior.order_id if prior is not None else None
                other_committed = self._other_working_sell_exposure(exclude_id)
                sell_cap = max(0, self.max_sellable_qty() - other_committed)
            qty = min(qty, sell_cap)

        if px is None:
            if prior:
                self.cancel_live_order(prior)
            return
        if qty <= 0:
            if prior:
                self.cancel_live_order(prior)
            return
        if qty < self.min_order_size:
            return

        bid = self.quote.bid
        ask = self.quote.ask
        if side == "BUY":
            px = clamp_buy_to_avoid_self_trade(px, self.config, bid=bid, ask=ask)
        else:
            px = clamp_sell_to_avoid_self_trade(px, self.config, bid=bid, ask=ask)

        if side == "BUY" and not self.can_open_new_long():
            if self.buy_order:
                self.cancel_live_order(self.buy_order)
            return

        # Hard override: never send a buy at/above the open sell, nor a sell
        # at/below the open buy. Refuse (do not clamp) and warn: a crossing
        # price reaching this layer means the quote pipeline ran on bad data.
        if self._would_cross_open_order(side, px):
            self._refuse_crossing_order(side, qty, px, prior)
            return

        if px <= 0 or qty <= 0:
            if prior:
                self.cancel_live_order(prior)
            return

        if self.is_same_order(prior, side, qty, px):
            return

        if prior is not None and side == "SELL":
            prior_qty = self._sell_working_open_qty(prior)
        else:
            prior_qty = prior.qty if prior is not None else None
        ib_qty = (
            self._sell_order_total_quantity(qty, prior)
            if side == "SELL"
            else qty
        )
        order = self.build_lmt_order(side, ib_qty, px)

        # PEG BEST (and similar) reject in-place limit edits with IB error 105.
        if prior is not None and self._replace_requires_new_order_id(order):
            self.cancel_live_order(prior)
            prior = None
            prior_qty = None
            ib_qty = qty if side != "SELL" else self._sell_order_total_quantity(qty, None)
            order = self.build_lmt_order(side, ib_qty, px)

        oid = prior.order_id if prior is not None else self.next_id()
        if side == "BUY":
            self.buy_order = LiveOrder(
                order_id=oid,
                side="BUY",
                price=px,
                qty=qty)
        else:
            filled = int(prior.filled) if prior is not None else 0
            self.sell_order = LiveOrder(
                order_id=oid,
                side="SELL",
                price=px,
                qty=qty,
                filled=filled,
                remaining=qty,
                total_qty=ib_qty,
            )
            with self.lock:
                self._note_working_sell_qty(oid, qty, status="PendingSubmit")
        self.placeOrder(oid, self.contract_for_place_order(order), order)
        if prior is None:
            self.logger.info(
                "Order placed id=%s side=%s qty=%s px=%.2f [%s]",
                oid,
                side,
                qty,
                px,
                self._format_nbbo_for_log(),
            )
        elif prior_qty != qty:
            if side == "SELL" and int(prior.filled) > 0:
                self.logger.info(
                    "Order qty change id=%s side=%s remaining %s->%s "
                    "totalQuantity %s->%s px=%.2f [%s]",
                    oid,
                    side,
                    prior_qty,
                    qty,
                    int(prior.filled) + int(prior_qty),
                    ib_qty,
                    px,
                    self._format_nbbo_for_log(),
                )
            else:
                self.logger.info(
                    "Order qty change id=%s side=%s qty %s->%s px=%.2f [%s]",
                    oid,
                    side,
                    prior_qty,
                    qty,
                    px,
                    self._format_nbbo_for_log(),
                )
        elif price_move_exceeds_ticks(
            prior.price, px, min_tick=self._effective_min_tick(), ticks=0
        ):
            # Every modification sent to IB is logged; silent one-tick
            # modifies hid dead-order (103) episodes for months.
            self.logger.info(
                "Order price change id=%s side=%s qty=%s px %.2f->%.2f [%s]",
                oid,
                side,
                qty,
                prior.price,
                px,
                self._format_nbbo_for_log(),
            )

    def place_or_replace_buy(self, qty: int, px: Optional[float]):
        """Place or replace buy."""
        self._place_or_replace_lmt("BUY", qty, px)

    def place_or_replace_sell(self, qty: int, px: Optional[float]):
        """Place or replace sell."""
        self._place_or_replace_lmt("SELL", qty, px)

    def _replace_requires_new_order_id(self, order: Order) -> bool:
        """True when an existing working order must be cancelled before replace.

        Default False keeps LMT modify-in-place. Subclasses override for order
        types IB rejects on attribute/limit edits (e.g. PEG BEST → error 105).
        """
        return False

    def _capture_quote_mgmt_snapshot(self) -> QuoteMgmtSnapshot:
        """Capture quote mgmt snapshot."""
        with self.lock:
            return QuoteMgmtSnapshot(
                connected_flag=self.connected_flag,
                shutdown_flag=self.shutdown_flag,
                open_orders_snapshot_done=self.open_orders_snapshot_done,
                position_size=self.position_size,
                gross_shares_traded=self.gross_shares_traded,
                avg_cost=self.avg_cost,
                max_sell=self._max_sell_qty(),
                bought_today=self.volume.bought_today(),
                sold_today=self.volume.sold_today(),
                session_progress=session_progress_fraction(self.config),
                last_quote_eval=self.last_quote_eval,
                last_nbbo_snap=self._nbbo_throttle.last_key,
                quote_bid=self.quote.bid,
                quote_ask=self.quote.ask,
                quote_bid_sz=self.quote.bid_size,
                quote_ask_sz=self.quote.ask_size,
                quote_luts=self.quote.last_update_ts,
                buy_work_px=self.buy_order.price if self.buy_order else None,
                sell_work_px=self.sell_order.price if self.sell_order else None,
                sell_snap=(
                    (self.sell_order.status, self.sell_order.remaining, self.sell_order.qty)
                    if self.sell_order
                    else None
                ),
            )

    @staticmethod
    def _never_improve_on_own_bid(
        buy_px: Optional[float], bid: float, working_buy_px: Optional[float]
    ) -> Optional[float]:
        """Cap a buy at the working buy unless a competing bid sits above it.

        In thin books our own bid becomes the NBBO bid; stepping a fraction of
        the spread above it every cycle chases our own order upward. Only a
        bid strictly above our working price is external and may be improved on.
        Lowering is always allowed.
        """
        if buy_px is None or working_buy_px is None:
            return buy_px
        if bid > working_buy_px + 1e-9:
            return buy_px
        return min(buy_px, working_buy_px)

    @staticmethod
    def _never_undercut_own_ask(
        sell_px: Optional[float], ask: float, working_sell_px: Optional[float]
    ) -> Optional[float]:
        """Floor a sell at the working sell unless a competing ask sits below it.

        Mirror of :meth:`_never_improve_on_own_bid`: when our offer is the NBBO
        ask, stepping a fraction of the spread below it chases our own order
        downward. Only an ask strictly below our working price is external.
        Raising is always allowed.
        """
        if sell_px is None or working_sell_px is None:
            return sell_px
        if ask < working_sell_px - 1e-9:
            return sell_px
        return max(sell_px, working_sell_px)

    def _compute_quote_decision(
        self, snap: QuoteMgmtSnapshot
    ) -> Union[QuoteDecision, QuotePipelineInvalidPair]:
        """Turn a snapshot into final desired sizes/prices (no orders placed, no lock held)."""
        qb, qa = snap.quote_bid, snap.quote_ask
        if qb is None or qa is None:
            return QuotePipelineInvalidPair(True, qb, qa)
        bid = float(qb)
        ask = float(qa)

        proposal = decide_quotes(
            self._quote_engine_params(),
            QuoteInputs(
                bid=bid,
                ask=ask,
                position=snap.position_size,
                avg_cost=snap.avg_cost,
                bought_today=snap.bought_today,
                sold_today=snap.sold_today,
                session_progress=snap.session_progress,
            ),
        )
        buy_qty = proposal.buy_qty
        buy_px = self._never_improve_on_own_bid(
            proposal.buy_px, bid, snap.buy_work_px
        )
        sell_qty = min(proposal.sell_qty, max(0, snap.max_sell))
        sell_px = proposal.sell_px if sell_qty > 0 else None
        sell_px = self._never_undercut_own_ask(sell_px, ask, snap.sell_work_px)

        if buy_px is not None and sell_px is not None:
            if not self._quotes_pair_is_valid(buy_px, sell_px):
                return QuotePipelineInvalidPair(True, buy_px, sell_px)
            buy_px, sell_px = clamp_quote_prices_to_avoid_self_trade(
                buy_px, sell_px, self.config, bid=bid, ask=ask
            )
            if buy_px >= sell_px:
                sell_qty = 0
                sell_px = None

        sw = snap.sell_work_px
        if sw is not None and buy_px is not None and buy_px >= sw:
            buy_px = self.round_down_cent(sw - 0.01)

        bw = snap.buy_work_px
        if bw is not None and sell_px is not None and sell_px <= bw:
            sell_px = self.round_up_cent(bw + 0.01)

        if buy_px is not None and sell_px is not None and buy_px >= sell_px:
            self.logger.warning(
                "Final anti-self-trade guard triggered; suppressing sell quote."
            )
            sell_qty = 0
            sell_px = None

        return QuoteDecision(
            buy_qty=buy_qty,
            buy_px=buy_px,
            sell_qty=sell_qty,
            sell_px=sell_px,
        )

    def maybe_manage_quotes(self, force=False):
        """Evaluate NBBO and place/replace/cancel two-sided quotes."""
        now = time.time()
        snap = self._capture_quote_mgmt_snapshot()

        self.logger.debug(
            "maybe_manage_quotes force=%s connected=%s shutdown=%s pos=%s gross=%s "
            "bid=%s ask=%s bid_sz=%s ask_sz=%s",
            force,
            snap.connected_flag,
            snap.shutdown_flag,
            snap.position_size,
            snap.gross_shares_traded,
            snap.quote_bid,
            snap.quote_ask,
            snap.quote_bid_sz,
            snap.quote_ask_sz,
        )

        if not snap.connected_flag or snap.shutdown_flag:
            return

        if not snap.open_orders_snapshot_done:
            self.logger.debug(
                "Open-order snapshot not complete; skipping quote management this cycle."
            )
            return

        if not self.us_regular_hours():
            return

        inv_reason = self._market_invalid_reason_for_nbbo(
            snap.quote_bid, snap.quote_ask, snap.quote_luts
        )
        if self._abort_for_market_invalid_reason(inv_reason):
            return

        nbbo_key = (
            snap.quote_bid,
            snap.quote_ask,
            snap.quote_bid_sz,
            snap.quote_ask_sz,
        )
        if not self._nbbo_throttle.should_run(
            nbbo_key,
            force=force,
            bypass_if=lambda: self._needs_quote_despite_nbbo_throttle_with(
                snap.position_size, snap.sell_snap
            ),
        ):
            return

        with self.lock:
            self.last_quote_eval = now

        pipeline = self._compute_quote_decision(snap)
        if isinstance(pipeline, QuotePipelineInvalidPair):
            msg = (
                "Computed invalid quotes buy=%s sell=%s; cancelling."
                if pipeline.after_compute
                else "Quotes invalid after NBBO clamp buy=%s sell=%s; cancelling."
            )
            self._abort_quotes_on_invalid_pair(pipeline.buy_px, pipeline.sell_px, msg)
            return

        buy_qty = pipeline.buy_qty
        buy_px = pipeline.buy_px if pipeline.buy_qty > 0 else None
        sell_qty = pipeline.sell_qty
        sell_px = pipeline.sell_px
        buy_qty, buy_px = self._gate_buy(buy_qty, buy_px, now=now)
        sell_qty, sell_px = self._gate_sell_on_spread(
            sell_qty, sell_px if sell_qty > 0 else None
        )

        self.place_or_replace_buy(buy_qty, buy_px)
        self.place_or_replace_sell(sell_qty, sell_px if sell_qty > 0 else None)

        with self.lock:
            self._nbbo_throttle.mark_ran(nbbo_key)

    def watchdog_loop(self):
        """Background loop: session hours, stale-quote cancel, and quote refresh."""
        while not self.shutdown_flag:
            time.sleep(1.0)
            self._watchdog_tick(now=time.time())

    def _watchdog_tick(self, *, now: float) -> None:
        """One watchdog pass: log NBBO health and run market-data recovery only
        when the quote is genuinely missing or older than ``max_market_stale_seconds``.

        Recovery resubscribes and alternates SMART/primary routing, so calling it
        while the NBBO is merely quiet (thin names) flips venues every cycle.
        """
        self._poll_session_hours()
        self._cancel_buy_before_close(now=now)

        with self.lock:
            bid = self.quote.bid
            ask = self.quote.ask
            bid_sz = self.quote.bid_size
            ask_sz = self.quote.ask_size
            last_update_ts = self.quote.last_update_ts
            last_nbbo_ok_ts = self.last_nbbo_ok_ts
            market_data_type = self.market_data_type

            since_start = now - self.start_time

            if last_nbbo_ok_ts <= 0:
                if (
                    since_start >= self.nbbo_watchdog_seconds
                    and (now - self.last_watchdog_log_ts) >= self.watchdog_repeat_seconds
                ):
                    age = None if last_update_ts <= 0 else (now - last_update_ts)
                    self.logger.warning(
                        "NBBO watchdog: no valid bid/ask yet after %.1fs; bid=%s ask=%s "
                        "bid_sz=%s ask_sz=%s last_quote_age=%s marketDataType=%s",
                        since_start,
                        bid,
                        ask,
                        bid_sz,
                        ask_sz,
                        f"{age:.1f}s" if age is not None else "never",
                        market_data_type,
                    )
                    self.last_watchdog_log_ts = now
                self.maybe_recover_stalled_market_data()
                self.maybe_watchdog_recover_market_data(nbbo_ok=False)
                return

            age_ok = now - last_nbbo_ok_ts
            stale = age_ok >= self.max_market_stale_seconds
            if stale and (now - self.last_watchdog_log_ts) >= self.watchdog_repeat_seconds:
                self.logger.warning(
                    "NBBO watchdog: last valid NBBO is stale age=%.1fs bid=%s ask=%s "
                    "bid_sz=%s ask_sz=%s marketDataType=%s",
                    age_ok,
                    bid,
                    ask,
                    bid_sz,
                    ask_sz,
                    market_data_type,
                )
                self.last_watchdog_log_ts = now
            self.maybe_watchdog_recover_market_data(nbbo_ok=not stale)

def build_arg_parser() -> argparse.ArgumentParser:
    """Build the argparse parser for this bot script."""
    parser = argparse.ArgumentParser(
        description="IBKR market-making bot (JSON config with CLI overrides)"
    )
    add_config_argument(parser, __file__)
    add_ib_connection_arguments(parser, include_account=True)

    parser.add_argument("--base_qty", type=int)
    parser.add_argument(
        "--max_position",
        type=int,
        help="Never hold more than this many shares (default: 300)",
    )
    parser.add_argument("--max_gross_shares", type=int)
    parser.add_argument("--min_spread", type=float)
    parser.add_argument(
        "--max_spread",
        type=float,
        help="Do not quote when NBBO spread exceeds this (default: 4.00)",
    )
    parser.add_argument(
        "--daily_volume_target",
        type=int,
        help="Shares to buy and to sell per day; paces quote aggressiveness (default: 400)",
    )
    parser.add_argument(
        "--min_profit_per_share",
        type=float,
        help="Minimum net profit per share; floors sells above avg cost (default: 0.03)",
    )
    parser.add_argument(
        "--commission_per_share",
        type=float,
        help="Estimated commission per share, counted twice per round trip (default: 0.005)",
    )
    parser.add_argument("--quote_refresh_seconds", type=float)
    parser.add_argument("--max_market_stale_seconds", type=float)

    parser.add_argument(
        "--cancel_on_invalid_market",
        action=argparse.BooleanOptionalAction,
    )
    parser.add_argument(
        "--require_live_data",
        action=argparse.BooleanOptionalAction,
    )
    parser.add_argument(
        "--cancel_open_orders_on_shutdown",
        action=argparse.BooleanOptionalAction,
        help="Cancel tracked BUY/SELL quotes before disconnect (default: false)",
    )
    add_ignore_ledger_argument(parser)
    add_min_order_size_argument(parser)

    parser.add_argument(
        "--log_bid_ask_ticks",
        action=argparse.BooleanOptionalAction,
    )
    parser.add_argument(
        "--log_invalid_market_reasons",
        action=argparse.BooleanOptionalAction,
    )
    parser.add_argument("--nbbo_watchdog_seconds", type=float)
    parser.add_argument("--watchdog_repeat_seconds", type=float)
    parser.add_argument("--min_tick", type=float)
    parser.add_argument(
        "--mid_delta",
        type=float,
        help="Half-width around NBBO mid for quote caps (default from JSON; >= one tick)",
    )

    add_session_hours_arguments(parser)
    add_logging_arguments(parser)
    return parser


def main():
    """CLI entry point."""
    parser = build_arg_parser()
    args = parser.parse_args()

    config = load_merged_config(
        args,
        required=[
            "host",
            "port",
            "symbol",
            "sec_type",
            "currency",
            "exchange",
            "primary_exchange",
            "market_timezone",
            "market_open_hour",
            "market_open_minute",
            "market_close_hour",
        ],
    )
    app = MarketMaker(config)

    sys.exit(
        run_bot(
            app,
            config,
            is_ready=lambda: app.api_ready,
            main_loop=lambda: idle_until_shutdown(app),
            extra_daemon_threads=[("Watchdog", app.watchdog_loop)],
            ready_label="nextValidId",
        )
    )


if __name__ == "__main__":
    main()