#!/usr/bin/env python3
"""Pump.fun 6h paper sprint bot (agent-fun/replay/v2).

Reads hello / batch / done NDJSON on stdin, answers every batch with one
reply echoing its seq and carrying orders. Strategy: broad flow-confirmed
demand entries, patient gain-sorted pyramid adds in reserve-capped slices,
profit-gated repeat harvest, trailing/flat exits with reentry, and an
adaptive cash reserve that pulls back as equity drawdown grows.
Deterministic, stdlib only, no network, no clock.
"""
import sys
import json
import math
from collections import deque

LAMPORTS = 1_000_000_000

# --- tunables -------------------------------------------------------------
MAX_POSITIONS = 5
SLICES_PER_MINT = 2          # buy orders per mint per batch (cap is 1% reserve)
SELL_SLICES = 6
DEPLOY_BASE = 0.60           # fraction of equity targeted into positions
MIN_REAL_SOL = 6.0           # real reserve floor for entry
MAX_REAL_SOL = 86.0          # avoid near-complete curve
FLOW_RATIO = 0.5             # buy EMA must dominate sell EMA by this
MIN_BUY_EMA = 0.0          # SOL/slot-ish demand floor
MIN_BUYERS = 3               # distinct recent buyers
MOM_MIN = -0.1               # min momentum over lookback
MOM_MAX = 2.0                # avoid vertical clamp entries
HARVEST = [(0.05, 1.0)]
TRAIL_ARM = 99.0             # peak gain that arms the trailing stop
TRAIL_DROP = 0.12            # exit if price falls this far from peak
HARD_STOP = -0.15
STALE_SLOTS = 2000
REENTRY_COOLDOWN = 100000
SLIPPAGE_BPS = 4500
DECISION_GAP = 60
DD_SOFT = 0.08
DD_HARD = 0.12


class Mint:
    __slots__ = ("price", "vsol", "vtok", "real", "first_slot", "last_slot",
                 "buy_ema", "sell_ema", "ema_slot", "buyers", "hist",
                 "complete", "trades", "creator", "ref_ema", "act_ema", "ref_slot")

    def __init__(self, slot):
        self.price = 0.0
        self.vsol = 0.0
        self.vtok = 0.0
        self.real = 0.0
        self.first_slot = slot
        self.last_slot = slot
        self.buy_ema = 0.0
        self.sell_ema = 0.0
        self.ema_slot = slot
        self.buyers = {}
        self.hist = deque()      # (slot, price) sampled
        self.complete = False
        self.trades = 0
        self.creator = None
        self.ref_ema = 0.0
        self.act_ema = 0.0
        self.ref_slot = slot

    def decay(self, slot):
        dt = slot - self.ema_slot
        if dt > 0:
            f = math.exp(-dt / 220.0)
            self.buy_ema *= f
            self.sell_ema *= f
            self.act_ema *= math.exp(-dt / 600.0)
            self.ema_slot = slot

    def set_reserves(self, vsol, vtok, real, slot):
        if vtok > 0 and vsol > 0:
            self.vsol = vsol
            self.vtok = vtok
            self.price = vsol / vtok
            if self.ref_ema <= 0:
                self.ref_ema = self.price
                self.ref_slot = slot
            elif slot > self.ref_slot:
                a = 1.0 - math.exp(-(slot - self.ref_slot) / 1400.0)
                self.ref_ema += a * (self.price - self.ref_ema)
                self.ref_slot = slot
            if not self.hist or slot - self.hist[-1][0] >= 20:
                self.hist.append((slot, self.price))
                while self.hist and slot - self.hist[0][0] > 1600:
                    self.hist.popleft()
        if real >= 0:
            self.real = real
        self.last_slot = slot

    def momentum(self, slot, lookback=420):
        if not self.hist or self.price <= 0:
            return 0.0
        target = slot - lookback
        old = None
        for s, p in self.hist:
            if s <= target:
                old = p
            else:
                break
        if old is None:
            old = self.hist[0][1]
            if slot - self.hist[0][0] < 60:
                return 0.0
        return self.price / old - 1.0 if old > 0 else 0.0

    def recent_buyers(self, slot, window=700):
        n = 0
        for s in self.buyers.values():
            if slot - s <= window:
                n += 1
        return n


class Pos:
    __slots__ = ("entry_slot", "peak_price", "stage", "last_harvest_slot", "peak_real", "last_sell_slot")

    def __init__(self, slot, price):
        self.entry_slot = slot
        self.peak_price = price
        self.stage = 0
        self.last_harvest_slot = -10 ** 9
        self.peak_real = 0.0
        self.last_sell_slot = -10 ** 9


def main():
    out = sys.stdout
    mints = {}
    positions_meta = {}
    pending = {}        # mint -> [buy_lamports, sell_tokens, expiry_slot]
    cooldown = {}       # mint -> slot until which no reentry
    bought_mints = set()
    capital = 10 * LAMPORTS
    max_positions = MAX_POSITIONS
    max_order_bps = 100
    max_orders = 16
    peak_equity = float(capital)
    first_slot = None
    order_counter = 0
    batch_count = 0
    next_decision = -10 ** 9

    def get_mint(name, slot):
        m = mints.get(name)
        if m is None:
            m = Mint(slot)
            mints[name] = m
        return m

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        mtype = msg.get("type")
        if mtype == "hello":
            try:
                capital = int(msg["capital"]["lamports"])
                peak_equity = float(capital)
                caps = msg.get("caps", {})
                max_positions = int(caps.get("max_open_positions", MAX_POSITIONS))
                max_order_bps = int(caps.get("max_order_bps_of_real_reserve", 100))
                max_orders = int(caps.get("max_orders_per_batch", 16))
            except (KeyError, TypeError, ValueError):
                pass
            continue
        if mtype == "done":
            break
        if mtype != "batch":
            continue

        seq = msg.get("seq", 0)
        slot = int(msg.get("slot", 0))
        if first_slot is None:
            first_slot = slot
        batch_count += 1

        # --- ingest events -------------------------------------------------
        for ev in msg.get("events", []):
            kind = ev.get("event")
            name = ev.get("mint")
            if not name:
                continue
            m = get_mint(name, slot)
            if kind == "CreateEvent":
                m.creator = ev.get("creator")
                try:
                    m.set_reserves(int(ev["virtual_sol_reserves"]) / LAMPORTS,
                                   float(int(ev["virtual_token_reserves"])),
                                   0.0, slot)
                except (KeyError, TypeError, ValueError):
                    pass
            elif kind == "TradeEvent":
                try:
                    sol = int(ev["sol_amount"]) / LAMPORTS
                    vsol = int(ev["virtual_sol_reserves"]) / LAMPORTS
                    vtok = float(int(ev["virtual_token_reserves"]))
                    real = int(ev["real_sol_reserves"]) / LAMPORTS
                except (KeyError, TypeError, ValueError):
                    continue
                m.decay(slot)
                m.act_ema += sol / 600.0
                if ev.get("is_buy"):
                    m.buy_ema += sol / 220.0
                    user = ev.get("user")
                    if user:
                        m.buyers[user] = slot
                        if len(m.buyers) > 400:
                            cutoff = slot - 900
                            m.buyers = {u: s for u, s in m.buyers.items()
                                        if s > cutoff}
                else:
                    m.sell_ema += sol / 220.0
                m.trades += 1
                m.set_reserves(vsol, vtok, real, slot)
            elif kind == "CompleteEvent":
                m.complete = True
                m.last_slot = slot

        for mark in msg.get("marks", []):
            name = mark.get("mint")
            if not name:
                continue
            m = get_mint(name, slot)
            try:
                m.set_reserves(int(mark["virtual_quote_reserves"]) / LAMPORTS,
                               float(int(mark["virtual_token_reserves"])),
                               int(mark["real_quote_reserves"]) / LAMPORTS,
                               slot)
            except (KeyError, TypeError, ValueError):
                pass

        # --- fills: clear pending -----------------------------------------
        for fill in msg.get("fills", []):
            name = fill.get("mint")
            p = pending.get(name)
            if p is not None:
                if fill.get("side") == "buy":
                    p[0] = max(0, p[0] - int(fill.get("quote_lamports", 0)))
                else:
                    p[1] = max(0, p[1] - int(fill.get("token_amount", 0)))
        for name in list(pending):
            if pending[name][2] < slot or (pending[name][0] <= 0 and pending[name][1] <= 0):
                del pending[name]

        if slot < next_decision:
            out.write(json.dumps({"type": "reply", "seq": seq,
                                  "orders": []}) + "\n")
            out.flush()
            continue
        next_decision = slot + DECISION_GAP
        account = msg.get("account", {})
        try:
            cash = int(account.get("cash_lamports", capital))
        except (TypeError, ValueError):
            cash = capital
        held = {}
        for p in account.get("positions", []):
            try:
                held[p["mint"]] = (int(p["token_amount"]),
                                   int(p["cost_lamports"]))
            except (KeyError, TypeError, ValueError):
                continue
        for name in list(positions_meta):
            if name not in held:
                del positions_meta[name]
                cooldown[name] = slot + REENTRY_COOLDOWN
        for name in held:
            if name not in positions_meta:
                m = mints.get(name)
                positions_meta[name] = Pos(slot, m.price if m else 0.0)
                bought_mints.add(name)

        # --- equity / drawdown --------------------------------------------
        equity = float(cash)
        values = {}
        for name, (tokens, cost) in held.items():
            m = mints.get(name)
            val = tokens * m.price * LAMPORTS if m and m.price > 0 else float(cost)
            values[name] = val
            equity += val
        if equity > peak_equity:
            peak_equity = equity
        dd = 1.0 - equity / peak_equity if peak_equity > 0 else 0.0
        if dd > DD_HARD:
            deploy = DEPLOY_BASE * 0.45
            flow_bar = FLOW_RATIO * 1.35
        elif dd > DD_SOFT:
            deploy = DEPLOY_BASE * 0.7
            flow_bar = FLOW_RATIO * 1.15
        else:
            deploy = DEPLOY_BASE
            flow_bar = FLOW_RATIO
        elapsed = slot - first_slot
        if elapsed > 30000 and len(bought_mints) < 25:
            flow_bar *= 0.8

        orders = []

        def add_order(order):
            nonlocal order_counter
            if len(orders) >= max_orders:
                return False
            order_counter += 1
            order["client_id"] = "o%d" % order_counter
            orders.append(order)
            return True

        def cap_lamports(m):
            return int(m.real * LAMPORTS * max_order_bps / 10000 * 0.98)

        # --- exits ---------------------------------------------------------
        exiting = set()
        for name, (tokens, cost) in held.items():
            m = mints.get(name)
            if m is None or m.price <= 0 or tokens <= 0:
                continue
            meta = positions_meta[name]
            meta.peak_real = max(meta.peak_real, m.real)
            if m.price > meta.peak_price:
                meta.peak_price = m.price
            avg = cost / tokens / LAMPORTS if tokens else 0.0
            gain = m.price / avg - 1.0 if avg > 0 else 0.0
            peak_gain = meta.peak_price / avg - 1.0 if avg > 0 else 0.0
            m.decay(slot)
            sell_frac = 0.0
            full = False
            if m.complete:
                sell_frac, full = 1.0, True
            elif gain <= HARD_STOP:
                sell_frac, full = 1.0, True
            elif peak_gain >= TRAIL_ARM and m.price <= meta.peak_price * (1 - TRAIL_DROP):
                sell_frac, full = 1.0, True
            elif meta.peak_real > 3 and m.real < meta.peak_real * 0.55 and gain < 0.10:
                sell_frac, full = 1.0, True
            elif slot - meta.entry_slot > 2000 and gain < 0.15:
                sell_frac, full = 1.0, True
            elif (slot - meta.entry_slot > STALE_SLOTS and gain < 0.05
                    and m.buy_ema < m.sell_ema * 1.2):
                sell_frac, full = 1.0, True
            elif (m.sell_ema > m.buy_ema * 2.4 and gain < 0.0
                    and slot - meta.entry_slot > 300):
                sell_frac, full = 1.0, True
            elif gain < 0.01:
                meta.stage = 0
            if sell_frac <= 0 and meta.stage < len(HARVEST):
                thresh, frac = HARVEST[meta.stage]
                if gain >= thresh and slot - meta.last_harvest_slot >= 25:
                    sell_frac = frac
                    meta.stage += 1
                    meta.last_harvest_slot = slot
            if sell_frac <= 0:
                continue
            if slot - meta.last_sell_slot < 40:
                continue
            meta.last_sell_slot = slot
            pend_sell = pending.get(name, [0, 0, 0])[1]
            want_tokens = int(tokens * sell_frac) - pend_sell
            if want_tokens <= 0:
                continue
            cap = cap_lamports(m)
            max_tokens_per = int(cap * 0.8 / LAMPORTS / m.price) if m.price > 0 else want_tokens
            if max_tokens_per <= 0:
                max_tokens_per = want_tokens
            remaining = want_tokens
            slices = 0
            while remaining > 0 and slices < SELL_SLICES:
                amt = min(remaining, max_tokens_per)
                if amt <= 0:
                    break
                if not add_order({"side": "sell", "mint": name,
                                  "token_amount": str(amt),
                                  "max_slippage_bps": SLIPPAGE_BPS}):
                    break
                p = pending.setdefault(name, [0, 0, slot + 12])
                p[1] += amt
                p[2] = slot + 12
                remaining -= amt
                slices += 1
            if full:
                exiting.add(name)

        # --- candidate scoring ---------------------------------------------
        def demand_score(m):
            m.decay(slot)
            if m.complete or m.price <= 0 or m.ref_ema <= 0:
                return None
            if slot - m.last_slot > 250:
                return None
            if m.real < MIN_REAL_SOL or m.real > MAX_REAL_SOL:
                return None
            if slot - m.first_slot < 2000 or m.trades < 30:
                return None
            if m.act_ema < 0.005:
                return None
            if m.buy_ema < m.sell_ema * flow_bar:
                return None
            buyers = m.recent_buyers(slot)
            if buyers < MIN_BUYERS:
                return None
            dip = m.price / m.ref_ema - 1.0
            if dip < -0.25 or dip > 0.0:
                return None
            score = (math.log1p(m.act_ema * 1000) * 1.6
                     + math.log1p(buyers) * 0.8
                     + math.log1p(m.real) * 0.5
                     - dip * 6.0
                     - (m.sell_ema / (m.buy_ema + 1e-9)) * 0.5)
            return score

        scored = []
        for name, m in mints.items():
            if name in exiting:
                continue
            if name not in held and cooldown.get(name, 0) > slot:
                continue
            s = demand_score(m)
            if s is not None:
                # gain-sorted scaling: winners already held get a boost
                if name in held:
                    tokens, cost = held[name]
                    avg = cost / tokens / LAMPORTS if tokens else 0.0
                    gain = m.price / avg - 1.0 if avg > 0 else 0.0
                    if gain < 0.15:
                        continue
                    s += min(max(gain, 0.0), 2.0) * 0.8
                scored.append((s, name))
        scored.sort(reverse=True)

        # choose book: held names keep their slot; fill free slots by score
        pending_new = [n for n, p in pending.items()
                       if n not in held and p[0] > 0]
        book = list(held)
        for name in pending_new:
            if name not in book and len(book) < max_positions:
                book.append(name)
        for s, name in scored:
            if len(book) >= max_positions:
                break
            if name not in book:
                book.append(name)
        score_of = dict((name, s) for s, name in scored)
        weights = {}
        for name in book:
            base = max(score_of.get(name, 2.0), 0.5)
            weights[name] = base * base
        total_w = sum(weights.values()) or 1.0
        target_total = equity * deploy
        cash_left = cash * 0.985 - sum(p[0] for p in pending.values())

        for name in sorted(book, key=lambda n: -weights[n]):
            if len(orders) >= max_orders or cash_left <= 0:
                break
            m = mints.get(name)
            if m is None or m.price <= 0 or m.complete:
                continue
            if name not in held and name not in score_of:
                continue
            if name in held and name not in score_of:
                continue  # no adds without fresh demand confirmation
            target = min(target_total * weights[name] / total_w,
                         equity * 0.20, m.real * LAMPORTS * 0.12)
            if name in held:
                tk, ct = held[name]
                avg0 = ct / tk / LAMPORTS if tk else 0.0
                g0 = m.price / avg0 - 1.0 if avg0 > 0 else 0.0
                if g0 > 0.25:
                    target *= 1.5
                elif g0 < 0:
                    target *= 0.7
            current = values.get(name, 0.0)
            pend_buy = pending.get(name, [0, 0, 0])[0]
            room = target - current - pend_buy
            if room < 0.02 * LAMPORTS:
                continue
            cap = cap_lamports(m)
            if cap < 0.005 * LAMPORTS:
                continue
            slices = 0
            while room > 0 and slices < SLICES_PER_MINT and cash_left > 0:
                amt = int(min(cap, room, cash_left))
                if amt < 0.005 * LAMPORTS:
                    break
                if not add_order({"side": "buy", "mint": name,
                                  "quote_lamports": str(amt),
                                  "max_slippage_bps": SLIPPAGE_BPS}):
                    break
                p = pending.setdefault(name, [0, 0, slot + 12])
                p[0] += amt
                p[2] = slot + 12
                room -= amt
                cash_left -= amt
                slices += 1

        # periodic prune of dead mint state
        if batch_count % 800 == 0 and len(mints) > 3000:
            for name in list(mints):
                if name not in held and slot - mints[name].last_slot > 5000:
                    del mints[name]

        out.write(json.dumps({"type": "reply", "seq": seq,
                              "orders": orders}) + "\n")
        out.flush()


if __name__ == "__main__":
    main()
