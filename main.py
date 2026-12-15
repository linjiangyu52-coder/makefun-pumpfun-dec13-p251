#!/usr/bin/env python3
"""Seller-Exhaustion Shelf: a deterministic paper-trading bot for the
pump.fun replay.

Angle: momentum buyers on pump.fun mostly provide exit liquidity, so
this bot waits for the opposite moment. A coin must first prove a real
crowd (deep real reserves, many distinct buyers), then flush hard
(price 30-70% below its peak), then show sellers are exhausted: the
price has bounced off its trough, recent selling has dried up, and
fresh buyers are returning in greater size than sellers. Only then
does it step onto the shelf, with wide exits because the bounce, when
it comes, is usually violent and gappy. Paper money only; no network
and no randomness: the same hello/batch stream always yields the same
orders, slot by slot.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- entry gates -----------------------------------------------------------
MIN_REAL_SOL = 4.0           # proven crowd: real reserves at least this
MAX_REAL_SOL = 25.0          # below the graduation wall
MIN_BUYERS = 20              # distinct buyers over the coin's life
MIN_RECENT_BUYERS = 5        # distinct buyers returning recently
FLUSH_LOW = 0.30             # price at least 30% of peak (not a corpse)
FLUSH_HIGH = 0.70            # price at most 62% of peak (a real flush)
BOUNCE_OFF_TROUGH = 1.12     # price >= 12% above the post-peak trough
MIN_PEAK_AGE_SEC = 600       # the flush needs time to happen
RECENT_WINDOW = 180          # seconds of flow we judge exhaustion on
MIN_NET_INFLOW = 0.30        # SOL of net buying inside the window
MIN_BUY_SELL_RATIO = 1.5     # returning buyers outweigh remaining sellers
MAX_LAST_MIN_SELL = 0.6      # SOL sold in the last minute: sellers done

# --- sizing / exits --------------------------------------------------------
TICKET_FRAC_OF_RESERVE = 0.006   # stay under the 1%-of-reserve order cap
MIN_TICKET_SOL = 0.02
MAX_TICKET_SOL = 0.20
MAX_OPEN = 5
TRAIL_DROP = 0.18           # after a real bounce, trail 18% below its peak
TRAIL_ARM = 1.35            # trailing arms once price is +35% vs entry
HARD_STOP = 0.78            # shelf broke: out at -22%
TAKE_PROFIT = 1.5          # sell into a +50% bounce
TIME_STOP_SEC = 45 * 60     # a shelf that never bounces is a slow bleed
GRADUATION_SOL = 80.0       # sell into strength near graduation
COOLDOWN_SEC = 6 * 3600      # per-coin pause after we exit it
SLIPPAGE_BPS = 800


class Coin:
    __slots__ = ("mint", "price", "peak", "peak_time", "trough", "real_sol",
                 "buyers", "flow", "first_seen", "last_seen", "trades",
                 "creator", "done")

    def __init__(self, mint, now):
        self.mint = mint
        self.price = 0.0
        self.peak = 0.0
        self.peak_time = now
        self.trough = 0.0
        self.real_sol = 0.0
        self.buyers = set()
        self.flow = deque()          # (timestamp, signed_sol, buyer)
        self.first_seen = now
        self.last_seen = now
        self.trades = 0
        self.creator = None
        self.done = False            # completed / graduated


class Position:
    __slots__ = ("mint", "entry_price", "peak_price", "entry_time",
                 "tokens", "cost_sol", "selling")

    def __init__(self, mint, price, now):
        self.mint = mint
        self.entry_price = price
        self.peak_price = price
        self.entry_time = now
        self.tokens = 0
        self.cost_sol = 0.0
        self.selling = False


class Bot:
    def __init__(self):
        self.coins = {}
        self.positions = {}
        self.pending_buys = set()
        self.cooldown_until = {}
        self.round_trips = 0
        self.start_time = None
        self.now = 0
        self.counter = 0

    # -- market state -------------------------------------------------------
    def coin(self, mint, now):
        c = self.coins.get(mint)
        if c is None:
            c = Coin(mint, now)
            self.coins[mint] = c
        return c

    def _mark_price(self, c, price, ts):
        c.price = price
        if price >= c.peak:
            c.peak = price
            c.peak_time = ts
            c.trough = price
        elif c.trough == 0.0 or price < c.trough:
            c.trough = price

    def on_event(self, ev):
        kind = ev.get("event")
        mint = ev.get("mint")
        if not mint:
            return
        ts = int(ev.get("block_time") or ev.get("timestamp") or self.now)
        self.now = max(self.now, ts)
        if self.start_time is None:
            self.start_time = ts
        c = self.coin(mint, ts)
        c.last_seen = ts
        if kind == "CreateEvent":
            c.creator = ev.get("creator")
            vs = int(ev.get("virtual_quote_reserves")
                     or ev.get("virtual_sol_reserves") or 0)
            vt = int(ev.get("virtual_token_reserves") or 0)
            if vt > 0:
                self._mark_price(c, vs / vt, ts)
        elif kind == "CompleteEvent":
            c.done = True
        elif kind == "TradeEvent":
            vs = int(ev.get("virtual_quote_reserves")
                     or ev.get("virtual_sol_reserves") or 0)
            vt = int(ev.get("virtual_token_reserves") or 0)
            rs = int(ev.get("real_quote_reserves")
                     or ev.get("real_sol_reserves") or 0)
            if vt > 0:
                self._mark_price(c, vs / vt, ts)
            c.real_sol = rs / LAMPORTS
            c.trades += 1
            sol = int(ev.get("quote_amount")
                      or ev.get("sol_amount") or 0) / LAMPORTS
            user = ev.get("user")
            if ev.get("is_buy"):
                if user:
                    c.buyers.add(user)
                c.flow.append((ts, sol, user))
            else:
                c.flow.append((ts, -sol, None))
            cutoff = ts - RECENT_WINDOW - 130
            while c.flow and c.flow[0][0] < cutoff:
                c.flow.popleft()

    def flow_stats(self, c):
        """Net/gross flow, buyer breadth and last-minute selling."""
        net = buys = sells = 0.0
        recent_buyers = set()
        last_min_sell = 0.0
        for ts, signed, user in c.flow:
            age = self.now - ts
            if age <= RECENT_WINDOW:
                net += signed
                if signed > 0:
                    buys += signed
                    if user:
                        recent_buyers.add(user)
                else:
                    sells -= signed
            if age <= 60 and signed < 0:
                last_min_sell -= signed
        return net, buys, sells, len(recent_buyers), last_min_sell

    # -- decisions ----------------------------------------------------------
    def relaxation(self):
        """Loosen gates late if we still owe the 20-coin guardrail."""
        if self.start_time is None or self.round_trips >= 24:
            return 1.0
        elapsed_h = (self.now - self.start_time) / 3600.0
        # pace for a 6-hour final window: ~4 fresh coins an hour
        if elapsed_h > 4.0 and self.round_trips < 20:
            return 0.35
        if elapsed_h > 2.5 and self.round_trips < 14:
            return 0.5
        if elapsed_h > 1.25 and self.round_trips < 8:
            return 0.7
        return 1.0

    def qualifies(self, c):
        if c.done or c.price <= 0 or c.peak <= 0 or c.trough <= 0:
            return False
        relax = self.relaxation()
        if not (MIN_REAL_SOL * relax <= c.real_sol <= MAX_REAL_SOL):
            return False
        if len(c.buyers) < MIN_BUYERS * relax:
            return False
        if self.now - c.peak_time < MIN_PEAK_AGE_SEC * relax:
            return False
        ratio = c.price / c.peak
        if not (FLUSH_LOW <= ratio <= FLUSH_HIGH):
            return False
        if c.price < BOUNCE_OFF_TROUGH * c.trough:
            return False
        net, buys, sells, recent_buyers, last_min_sell = self.flow_stats(c)
        if net < MIN_NET_INFLOW * relax:
            return False
        if buys < MIN_BUY_SELL_RATIO * max(sells, 0.01):
            return False
        if recent_buyers < MIN_RECENT_BUYERS * relax:
            return False
        if last_min_sell > MAX_LAST_MIN_SELL:
            return False
        return True

    def exit_reason(self, pos, c):
        if c is None or c.price <= 0:
            return None
        if c.price > pos.peak_price:
            pos.peak_price = c.price
        if c.done or c.real_sol >= GRADUATION_SOL:
            return "graduation"
        if c.price >= TAKE_PROFIT * pos.entry_price:
            return "take_profit"
        if c.price <= HARD_STOP * pos.entry_price:
            return "hard_stop"
        if (pos.peak_price >= TRAIL_ARM * pos.entry_price
                and c.price <= (1.0 - TRAIL_DROP) * pos.peak_price):
            return "trailing"
        if self.now - pos.entry_time >= TIME_STOP_SEC:
            return "time_stop"
        net, buys, sells, _, last_min_sell = self.flow_stats(c)
        if sells > 2.5 * max(buys, 0.01) and last_min_sell > 1.0:
            return "sellers_back"
        return None

    def on_batch(self, batch):
        for ev in batch.get("events") or []:
            self.on_event(ev)
        account = batch.get("account") or {}
        held = {}
        for p in account.get("positions") or []:
            held[p["mint"]] = p
        # reconcile positions with the account snapshot
        for mint in list(self.positions):
            pos = self.positions[mint]
            if mint in held:
                pos.tokens = int(held[mint].get("token_amount") or 0)
                pos.cost_sol = int(held[mint].get("cost_lamports")
                                   or 0) / LAMPORTS
                if pos.tokens > 0:
                    self.pending_buys.discard(mint)
            elif mint not in self.pending_buys:
                del self.positions[mint]
                self.round_trips += 1
                self.cooldown_until[mint] = self.now + COOLDOWN_SEC
        for mint, p in held.items():
            if mint not in self.positions:
                c = self.coins.get(mint)
                price = c.price if c and c.price > 0 else 1.0
                pos = Position(mint, price, self.now)
                pos.tokens = int(p.get("token_amount") or 0)
                self.positions[mint] = pos
        for fill in batch.get("fills") or []:
            if fill.get("status") not in ("filled", "ok", "success"):
                self.pending_buys.discard(fill.get("mint"))
                pos = self.positions.get(fill.get("mint"))
                if pos is not None and pos.tokens == 0:
                    del self.positions[fill.get("mint")]

        orders = []
        # exits first: free slots before considering new shelves
        for mint, pos in list(self.positions.items()):
            if pos.selling or pos.tokens <= 0:
                continue
            if self.exit_reason(pos, self.coins.get(mint)):
                pos.selling = True
                self.counter += 1
                orders.append({
                    "side": "sell",
                    "client_id": f"sell-{self.counter}",
                    "mint": mint,
                    "token_amount": str(pos.tokens),
                    "max_slippage_bps": SLIPPAGE_BPS,
                })
        # entries: deepest flush with returning buyers first
        open_slots = MAX_OPEN - len(self.positions)
        if open_slots > 0:
            candidates = []
            for mint, c in self.coins.items():
                if mint in self.positions or mint in self.pending_buys:
                    continue
                if self.cooldown_until.get(mint, 0) > self.now:
                    continue
                if self.now - c.last_seen > 120:
                    continue
                if self.qualifies(c):
                    net = self.flow_stats(c)[0]
                    score = net / max(c.real_sol, 1.0) + (1.0 - c.price / c.peak)
                    candidates.append((score, mint, c))
            candidates.sort(key=lambda x: (-x[0], x[1]))
            cash = int(account.get("cash_lamports") or 0) / LAMPORTS
            for _, mint, c in candidates[:open_slots]:
                ticket = min(MAX_TICKET_SOL,
                             max(MIN_TICKET_SOL,
                                 TICKET_FRAC_OF_RESERVE * c.real_sol))
                if ticket > 0.25 * max(cash, 0.0):
                    continue
                self.counter += 1
                self.pending_buys.add(mint)
                self.positions[mint] = Position(mint, c.price, self.now)
                orders.append({
                    "side": "buy",
                    "client_id": f"buy-{self.counter}",
                    "mint": mint,
                    "quote_lamports": str(int(ticket * LAMPORTS)),
                    "max_slippage_bps": SLIPPAGE_BPS,
                })
                cash -= ticket
        return orders[:16]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            continue
        if kind == "batch":
            orders = bot.on_batch(msg)
            out.write(json.dumps({"type": "reply", "seq": msg.get("seq", 0),
                                  "orders": orders}) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
