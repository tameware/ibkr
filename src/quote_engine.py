"""Pure quote-decision engine for the market maker.

Encodes the strategy goals directly:

* never quote a sell larger than the current position (never go short),
* never let a buy fill push the position above ``max_position``,
* floor every sell at avg_cost + round-trip commission + minimum profit,
  so a completed round trip is always net profitable,
* pause buys when that profit floor sits above the NBBO ask (sell is stuck;
  do not add inventory) -- optional via ``pause_buys_when_sell_stuck``, off
  for bots whose sells are not floored at avg cost,
* pace both sides toward a daily share-volume target: quote passively
  (join the bid / ask) when on schedule, and step toward the mid by
  fractions of the NBBO spread when behind,
* skew the buy below the bid as inventory builds
  (``inventory_skew_spreads_per_lot``) and pull it entirely once the
  position reaches ``inventory_pull_lots`` lots -- off by default.

Everything here is deterministic and free of IB API dependencies.
"""

from __future__ import annotations

import datetime
import math
from dataclasses import dataclass
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

# Fraction of the NBBO spread to step inside, indexed by urgency level.
_URGENCY_SPREAD_FRACTION = (0.0, 0.25, 0.40)


def _parse_spread_fractions(raw: Any) -> tuple[float, float, float]:
    """Validate a 3-item ``[on_pace, slightly_behind, far_behind]`` list in [0, 0.5]."""
    try:
        values = tuple(float(v) for v in raw)
    except TypeError as exc:
        raise ValueError("buy_spread_fractions must be a list of 3 numbers") from exc
    if len(values) != 3:
        raise ValueError("buy_spread_fractions must have exactly 3 entries")
    for v in values:
        if not (0.0 <= v <= 0.5):
            raise ValueError("buy_spread_fractions entries must be within [0, 0.5]")
    return values  # type: ignore[return-value]


def _non_negative_float(config: Dict[str, Any], key: str, default: float) -> float:
    value = float(config.get(key, default))
    if value < 0.0:
        raise ValueError(f"{key} must be >= 0")
    return value


def session_progress_fraction(
    config: Dict[str, Any],
    now: Optional[datetime.datetime] = None,
) -> float:
    """Fraction of the regular session elapsed, clamped to [0, 1]."""
    tz = ZoneInfo(str(config["market_timezone"]))
    if now is None:
        now = datetime.datetime.now(tz=tz)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=tz)
    else:
        now = now.astimezone(tz)
    open_dt = now.replace(
        hour=int(config["market_open_hour"]),
        minute=int(config["market_open_minute"]),
        second=0,
        microsecond=0,
    )
    close_dt = now.replace(
        hour=int(config["market_close_hour"]), minute=0, second=0, microsecond=0
    )
    total = (close_dt - open_dt).total_seconds()
    if total <= 0:
        return 1.0
    elapsed = (now - open_dt).total_seconds()
    return min(1.0, max(0.0, elapsed / total))


class DailyVolumeTracker:
    """Per-side share volume for the current market-timezone day."""

    def __init__(self, market_timezone: str):
        self._tz = ZoneInfo(market_timezone)
        self._day: Optional[datetime.date] = None
        self._bought = 0
        self._sold = 0

    def _roll(self, now: Optional[datetime.datetime]) -> None:
        if now is None:
            now = datetime.datetime.now(tz=self._tz)
        day = now.astimezone(self._tz).date()
        if day != self._day:
            self._day = day
            self._bought = 0
            self._sold = 0

    def record_fill(
        self, side: str, qty: int, now: Optional[datetime.datetime] = None
    ) -> None:
        """Add a fill to today's totals (side ``BUY`` or ``SELL``)."""
        self._roll(now)
        qty = int(qty)
        if qty <= 0:
            return
        if side.upper() == "BUY":
            self._bought += qty
        else:
            self._sold += qty

    def bought_today(self, now: Optional[datetime.datetime] = None) -> int:
        self._roll(now)
        return self._bought

    def sold_today(self, now: Optional[datetime.datetime] = None) -> int:
        self._roll(now)
        return self._sold


@dataclass(frozen=True)
class QuoteParams:
    """Static strategy parameters (from config)."""

    max_position: int = 300
    lot_size: int = 100
    min_order_size: int = 10
    daily_volume_target: int = 400
    min_profit_per_share: float = 0.03
    commission_per_share: float = 0.005
    tick: float = 0.01
    # Fraction of the spread to step above the bid when on pace / slightly
    # behind / far behind. Smaller values keep buys further below mid.
    buy_spread_fractions: tuple[float, float, float] = _URGENCY_SPREAD_FRACTION
    # Stop adding inventory when avg_cost + required_edge sits above the ask
    # (the LMT sell cannot fill). Bots whose sells are not floored at avg cost
    # (PEG BEST) disable this so they can keep buying lower.
    pause_buys_when_sell_stuck: bool = True
    # Inventory skew: lower the buy by this many NBBO spreads per lot held
    # (fractional lots count pro rata). Fills at the best bid in a thin book
    # are mostly sweeps; adding to an existing long compounds that.
    inventory_skew_spreads_per_lot: float = 0.0
    # Pull the buy entirely once position >= this many lots (0 = never).
    inventory_pull_lots: float = 0.0
    # Post the buy at least this many ticks above the bid for queue priority
    # (still capped at mid - required_edge, so tight books fall back to
    # joining the bid). A bid that merely joins ours is not re-stepped
    # (see MarketMaker._never_improve_on_own_bid). 0 disables.
    buy_improve_ticks: int = 0

    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> "QuoteParams":
        return cls(
            max_position=int(config.get("max_position", 300)),
            lot_size=int(config.get("base_qty", 100)),
            min_order_size=int(config.get("min_order_size", 10)),
            daily_volume_target=int(config.get("daily_volume_target", 400)),
            min_profit_per_share=float(
                config.get("min_profit_per_share", 0.03)
            ),
            commission_per_share=float(
                config.get("commission_per_share", 0.005)
            ),
            tick=float(config.get("min_tick", 0.01)),
            buy_spread_fractions=buy_spread_fractions_from_config(config),
            **inventory_skew_from_config(config),
            buy_improve_ticks=buy_improve_ticks_from_config(config),
        )

    @property
    def required_edge(self) -> float:
        """Round-trip commission plus minimum profit, per share."""
        return 2.0 * self.commission_per_share + self.min_profit_per_share


@dataclass(frozen=True)
class QuoteInputs:
    """Point-in-time market and inventory state."""

    bid: float
    ask: float
    position: int
    avg_cost: float
    bought_today: int
    sold_today: int
    session_progress: float


@dataclass(frozen=True)
class QuoteProposal:
    """Desired quotes; price is None when the side is not quoted."""

    buy_qty: int
    buy_px: Optional[float]
    sell_qty: int
    sell_px: Optional[float]


def _quantize_down(px: float, tick: float) -> float:
    return round(math.floor(px / tick + 1e-9) * tick, 10)


def _quantize_up(px: float, tick: float) -> float:
    return round(math.ceil(px / tick - 1e-9) * tick, 10)


def _pacing_urgency(target_so_far: float, done: int, lot: int) -> int:
    """0 = on/ahead of schedule, 1 = slightly behind, 2 = far behind."""
    deficit = target_so_far - done
    if deficit <= 0:
        return 0
    if deficit <= lot:
        return 1
    return 2


def buy_spread_fractions_from_config(
    config: Dict[str, Any],
) -> tuple[float, float, float]:
    """``buy_spread_fractions`` from config, or the engine default."""
    raw = config.get("buy_spread_fractions")
    if raw is None:
        return _URGENCY_SPREAD_FRACTION
    return _parse_spread_fractions(raw)


def inventory_skew_from_config(config: Dict[str, Any]) -> Dict[str, float]:
    """``inventory_skew_spreads_per_lot`` / ``inventory_pull_lots`` (>= 0, default 0)."""
    return {
        "inventory_skew_spreads_per_lot": _non_negative_float(
            config, "inventory_skew_spreads_per_lot", 0.0
        ),
        "inventory_pull_lots": _non_negative_float(
            config, "inventory_pull_lots", 0.0
        ),
    }


def buy_improve_ticks_from_config(config: Dict[str, Any]) -> int:
    """``buy_improve_ticks``: a non-negative whole number of ticks (default 0)."""
    raw = config.get("buy_improve_ticks", 0)
    value = float(raw)
    if value < 0 or value != int(value):
        raise ValueError("buy_improve_ticks must be a non-negative integer")
    return int(value)


def _buy_price(params: QuoteParams, inp: QuoteInputs, urgency: int) -> float:
    spread = inp.ask - inp.bid
    mid = (inp.bid + inp.ask) / 2.0
    # Step above the bid by the urgency fraction or the priority ticks,
    # whichever is larger.
    step = max(
        params.buy_spread_fractions[urgency] * spread,
        params.buy_improve_ticks * params.tick,
    )
    px = inp.bid + step
    # Keep enough room that selling at avg_cost + required_edge stays near
    # the mid; on tight spreads fall back to joining the bid.
    px = min(px, mid - params.required_edge)
    px = max(px, inp.bid)
    # Inventory skew applies after the bid floor: it is the one case where
    # the buy is meant to sit below the best bid.
    lots_held = max(0, inp.position) / params.lot_size
    px -= params.inventory_skew_spreads_per_lot * lots_held * spread
    px = max(px, params.tick)
    return _quantize_down(px, params.tick)


def _inventory_pulls_buy(params: QuoteParams, inp: QuoteInputs) -> bool:
    if params.inventory_pull_lots <= 0.0:
        return False
    return inp.position >= params.inventory_pull_lots * params.lot_size - 1e-9


def _sell_price(params: QuoteParams, inp: QuoteInputs, urgency: int) -> float:
    spread = inp.ask - inp.bid
    px = inp.ask - _URGENCY_SPREAD_FRACTION[urgency] * spread
    if inp.avg_cost > 0:
        px = max(px, inp.avg_cost + params.required_edge)
    px = max(px, inp.bid + params.tick)
    return _quantize_up(px, params.tick)


def decide_quotes(params: QuoteParams, inp: QuoteInputs) -> QuoteProposal:
    """Compute desired buy/sell quotes from market, inventory, and pacing."""
    target_so_far = params.daily_volume_target * inp.session_progress

    buy_room = max(0, params.max_position - max(0, inp.position))
    buy_qty = min(params.lot_size, buy_room)
    if buy_qty < params.min_order_size:
        buy_qty = 0
    if _inventory_pulls_buy(params, inp):
        buy_qty = 0
    # Profit floor above the ask means the sell cannot fill; stop adding inventory.
    if (
        params.pause_buys_when_sell_stuck
        and buy_qty > 0
        and inp.avg_cost > 0
        and inp.avg_cost + params.required_edge > inp.ask
    ):
        buy_qty = 0

    sell_qty = max(0, inp.position)
    if sell_qty < params.min_order_size:
        sell_qty = 0

    buy_px: Optional[float] = None
    if buy_qty > 0:
        buy_urgency = _pacing_urgency(
            target_so_far, inp.bought_today, params.lot_size
        )
        buy_px = _buy_price(params, inp, buy_urgency)

    sell_px: Optional[float] = None
    if sell_qty > 0:
        sell_urgency = _pacing_urgency(
            target_so_far, inp.sold_today, params.lot_size
        )
        # Full or heavy inventory blocks buying (and thus volume); escalate
        # selling so shares keep cycling.
        if inp.position >= params.max_position:
            sell_urgency = 2
        elif 3 * inp.position >= 2 * params.max_position:
            sell_urgency = max(sell_urgency, 1)
        sell_px = _sell_price(params, inp, sell_urgency)

    return QuoteProposal(
        buy_qty=buy_qty, buy_px=buy_px, sell_qty=sell_qty, sell_px=sell_px
    )
