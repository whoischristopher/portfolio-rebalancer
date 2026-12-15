"""
services/optimizer.py – Rebalancing as a mixed-integer linear program (MILP).

This module is deliberately pure: no Flask, no SQLAlchemy.  The caller
(rebalancer.py) builds a `Problem` snapshot from the database, calls
`solve()`, and turns the returned `Trade`s into RebalanceTransaction rows.
That keeps the maths unit-testable without a database.

All money values are in the user's BASE currency unless the name says
`_native`.  FX is treated at spot rate (no conversion spread).

What the optimiser minimises (every term is in "dollar-equivalent pain"):

  drift_out  × $ an asset class sits OUTSIDE the balanced band
  drift_in   × percentage points a class sits inside the band (tiny – breaks ties;
               per point rather than per $, so a $6M portfolio isn't fussier than a $200k one)
  gain       × $ capital gain realised by selling in a taxable account
  ticket     × number of trades (+ the user's real per-trade cost)
  position   × number of open positions left after trading
               (discourages new positions, rewards consolidating
                small scattered positions when it is cheap to do so)
  priority   × $ bought in a lower-priority account, per priority level
  idle_cash  × $ cash left undeployed
  turnover   × $ traded (prefers the smallest moves that achieve the same result)
  migrate    × $ of a phased-out security sold (a tie-breaker: when something in its
               asset class has to be sold anyway, sell the security being replaced)

Stage 3 ("prefer losses"): with the plan's shape frozen – same number of trades, no
more realised gain, every asset class ending where stage 2 put it – re-pick WHO sells
so that taxable holdings at a loss are sold rather than registered ones (a loss in an
RRSP/TFSA has no tax value; a taxable one offsets gains). It never adds trades.

Hard constraints:
  * no account's cash goes negative (trades are funded inside the account)
  * cannot sell more than held; restricted securities only in allowed accounts
  * taxable sells only when allowed (the "Ask" flow solves twice) – except, with
    allow_loss_sells, a taxable holding at a loss (it realises no gain)
  * superficial-loss rule: a security sold at a loss in a taxable account
    cannot be bought in ANY account in the same plan; securities bought in
    the last 30 days cannot be sold at a loss in a taxable account; and
    securities sold at a loss in the last 30 days cannot be bought.
    Securities sharing an sl_group (a phased-out security and its replacements,
    when the user treats them as identical property) count as one security here.
  * per-account maximum allocation (Problem.holding_limits): a buy never takes a holding
    past its limit – e.g. a private equity fund the broker caps at $220k per account. A
    holding already over it (grown past) is simply not added to; never trimmed for it.
  * a security being phased out in an account (replaced_in[account] set) is never
    bought there. A phase-out is a by-product of rebalancing: it's never sold just to
    switch – except a loss switch the user accepted (Problem.loss_switch): a taxable
    holding at a loss sold in full, the proceeds going to that account's replacement.
  * no swaps inside an account: a plan never sells one security and buys a different
    one of the same asset class in the same account (that's churn, not rebalancing –
    e.g. closing a position to save the position cost). Accepted loss switches excepted.

Hybrid securities (SecurityIn.mix): one product that holds several asset classes, e.g. a
private market fund that is 40% private equity / 35% infrastructure / 25% private credit.
Every $ bought, sold or held counts toward each class by its share, so the solver weighs
what a purchase fixes in one class against what it overshoots in another. "Same asset
class" rules above apply to any two securities that share a class.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field

import numpy as np
from scipy.optimize import Bounds, LinearConstraint, milp
from scipy.sparse import lil_matrix

from services.money import fmt_money

log = logging.getLogger(__name__)

_GAP_ANCHOR = 10_000.0   # see solve(): turns the relative MIP gap into ~absolute dollars
_ABS_TOL = 2.0           # stop when provably within ~$2 of optimal (a ticket is $10)


# --------------------------------------------------------------------------- #
# Inputs / outputs
# --------------------------------------------------------------------------- #
@dataclass
class AccountIn:
    id: int
    name: str
    taxable: bool
    cash: float                       # base currency
    currency: str = "CAD"             # currency the account's cash is held in


@dataclass
class SecurityIn:
    id: int
    ticker: str
    asset_class_id: int
    price: float                      # base currency, per share
    price_native: float               # security currency, per share
    currency: str
    sellable: bool = True             # False = illiquid (e.g. private fund, redemption takes months)
    managed: bool = False             # provider-managed (direct indexing): no superficial-loss rule
    # Phase-out: account_id -> the security replacing this one in that account. In those
    # accounts it's never bought and is sold first when that's no worse for tax.
    replaced_in: dict = field(default_factory=dict)
    sl_group: int | None = None       # superficial-loss identity (None = itself)
    # Hybrid product: asset_class_id -> share of its value (fractions adding up to 1).
    # None = everything is in asset_class_id.
    mix: dict | None = None

    @property
    def exposure(self) -> dict:
        """asset_class_id -> fraction of this security's value in that class."""
        return self.mix or {self.asset_class_id: 1.0}

    def overlaps(self, other) -> bool:
        return not self.exposure.keys().isdisjoint(other.exposure)

    @property
    def sl_key(self) -> int:
        return self.sl_group if self.sl_group is not None else self.id


@dataclass
class PositionIn:
    account_id: int
    security_id: int
    quantity: float
    book_value: float | None = None   # total ACB in base currency; None = unknown


@dataclass
class HoldingLimit:
    """The broker's maximum allocation for one (account, security), by market value."""
    room: float                       # base currency still allowed in (≥ 0)
    limit: float                      # base currency: per-broker-account limit × broker_accounts
    broker_accounts: int = 1          # broker accounts the holding is spread over


@dataclass
class Weights:
    drift_out: float = 1.0
    drift_in_pp: float = 1.0           # $-equivalent per percentage point inside the band (scale-free)
    gain: float = 1.0
    unknown_gain_fraction: float = 1.0   # missing ACB → assume proceeds are all gain
    ticket: float = 10.0
    position: float = 30.0
    priority: float = 0.002
    idle_cash: float = 0.01
    turnover: float = 0.0005             # per $ traded – prefers small moves over big swaps
    loss: float = 0.25                   # stage 3: value per $ of capital loss realised in a taxable
                                         # account (≈ 50% inclusion × a high marginal rate)
    migrate: float = 0.001               # per $ of a phased-out security sold – a tie-breaker only,
                                         # far below a ticket or any tax, so it never adds trades
    # Stage 2 ("aim for target"): convex in-band cost per $, by quarter of the band.
    # Rising costs mean the furthest-from-target classes are fixed first.
    target_pull: tuple = (0.01, 0.02, 0.04, 0.08)


@dataclass
class Problem:
    accounts: list[AccountIn]
    securities: list[SecurityIn]
    positions: list[PositionIn]
    targets: dict[int, float]                 # asset_class_id -> target %
    class_names: dict[int, str]
    # (account_id, security_id) -> priority level (0 = best). Missing = not allowed to BUY.
    buy_levels: dict[tuple[int, int], int]
    threshold_pp: float = 0.5
    trade_cost: float = 0.0                   # base currency per trade
    allow_taxable_sells: bool = True
    allow_loss_sells: bool = False            # taxable sells at a loss even when taxable sells aren't allowed
    # Accepted loss switches: (account_id, security_id) of phased-out taxable holdings at a
    # loss to sell in full now and replace (see loss_switch_candidates()).
    loss_switch: set = field(default_factory=set)
    # (account_id, security_id) -> HoldingLimit. Missing = no limit.
    holding_limits: dict = field(default_factory=dict)
    # Securities that take no new positions (product closed by the provider), for the notes
    # only – buy_levels already leaves the accounts out.
    closed_to_new: set = field(default_factory=set)
    # Classes the user set no target for, in `targets` at 0% because a hybrid holds some of
    # them: planned around like any 0% class, but no redemption is suggested for them.
    no_target: set = field(default_factory=set)
    prefer_loss_sales: bool = True            # stage 3: sell taxable losers rather than registered holdings
    recent_buys: set[int] = field(default_factory=set)        # sec ids bought ≤30d ago (any account)
    recent_loss_sells: set[int] = field(default_factory=set)  # sec ids sold at a loss ≤30d ago (taxable)
    fractional_final: bool = True
    base_currency: str = "CAD"               # for amounts in notes only
    aim_for_target: bool = True     # stage 2: same trade count & tax, sized toward target
    weights: Weights = field(default_factory=Weights)
    time_limit: float = 10.0


@dataclass
class Trade:
    account_id: int
    security_id: int
    action: str                       # BUY / SELL
    quantity: float
    price_native: float
    currency: str
    amount_base: float
    is_final: bool = False
    realized_gain: float | None = None   # base currency, taxable SELLs only


@dataclass
class Result:
    status: str
    trades: list[Trade]
    total_value: float
    effective_targets: dict[int, float]   # % after re-normalising around unsellable holdings
    redemptions: dict[int, float]         # asset_class_id -> base $ to redeem from illiquid holdings
    drift_before: dict[int, float]    # asset_class_id -> percentage points vs effective target
    drift_after: dict[int, float]
    out_of_band: list[int]            # asset classes still outside the band after trading
    realized_gain: float                  # net (gains minus losses)
    realized_loss: float                  # capital losses realised (positive $)
    taxable_sells: int
    cash_left: dict[int, float]
    notes: list[str]
    objective: float = 0.0

    @property
    def max_out_of_band(self) -> float:
        return max((abs(self.drift_after[k]) for k in self.out_of_band), default=0.0)


# --------------------------------------------------------------------------- #
# Solver
# --------------------------------------------------------------------------- #
class _Vars:
    """Tiny allocator so the constraint code can refer to variables by name."""

    def __init__(self):
        self.n = 0
        self.lb, self.ub, self.c, self.integ = [], [], [], []

    def add(self, lb=0.0, ub=np.inf, cost=0.0, integer=False):
        self.lb.append(lb); self.ub.append(ub); self.c.append(cost); self.integ.append(1 if integer else 0)
        self.n += 1
        return self.n - 1


def solve(p: Problem) -> Result:
    W = p.weights
    notes: list[str] = []
    acc = {a.id: a for a in p.accounts}
    sec = {s.id: s for s in p.securities}

    # ---- aggregate holdings per (account, security) --------------------- #
    held: dict[tuple[int, int], list] = {}
    for pos in p.positions:
        if pos.account_id not in acc or pos.security_id not in sec or pos.quantity <= 0:
            continue
        q, bv = held.get((pos.account_id, pos.security_id), [0.0, 0.0])
        bv = None if (bv is None or pos.book_value is None) else bv + pos.book_value
        held[(pos.account_id, pos.security_id)] = [q + pos.quantity, bv]

    # ---- current state ------------------------------------------------- #
    cur_by_class: dict[int, float] = {k: 0.0 for k in p.targets}
    untargeted: dict[int, float] = {}
    total = sum(a.cash for a in p.accounts)
    for (a_id, s_id), (q, _) in held.items():
        v = q * sec[s_id].price
        total += v
        for k, w in sec[s_id].exposure.items():
            if k in cur_by_class:
                cur_by_class[k] += v * w
            else:
                untargeted[k] = untargeted.get(k, 0.0) + v * w
    if total <= 0:
        raise ValueError("Portfolio value is zero; cannot rebalance.")
    tsum = sum(p.targets.values())
    if abs(tsum - 100) > 0.01:
        notes.append(f"Targets add up to {tsum:.2f}%, not 100% – the plan cannot fully converge.")
    if untargeted:
        notes.append(f"{fmt_money(sum(untargeted.values()), None, p.base_currency, 0)} is held in asset classes "
                     "with no target; "
                     "those holdings are left untouched.")

    # Holdings that can't be sold may alone exceed their class's target. That excess
    # can't be fixed by trading, so treat it as given: the class's effective target
    # becomes what's locked in, and the other targets shrink proportionally.
    locked = {k: 0.0 for k in p.targets}
    for (a_id, s_id), (q, _) in held.items():
        if not sec[s_id].sellable:
            for k, w in sec[s_id].exposure.items():
                if k in locked:
                    locked[k] += q * sec[s_id].price * w
    eff = dict(p.targets)
    pinned: set = set()
    while True:
        newly = {k for k in p.targets if k not in pinned and locked[k] / total * 100 > eff[k] + 1e-9}
        if not newly:
            break
        pinned |= newly
        free = [k for k in p.targets if k not in pinned]
        for k in pinned:
            eff[k] = locked[k] / total * 100
        free_orig = sum(p.targets[k] for k in free)
        room = sum(p.targets.values()) - sum(eff[k] for k in pinned)
        for k in free:
            eff[k] = p.targets[k] * room / free_orig if free_orig > 0 else 0.0
    redemptions: dict[int, float] = {}
    for k in sorted(pinned, key=lambda k: -locked[k]):
        name = p.class_names.get(k, str(k))
        over_pp = eff[k] - p.targets[k]
        notes.append(f"{name}: {eff[k]:.2f}% is in holdings that can't be sold (target {p.targets[k]:.2f}%) – "
                     f"the other targets were reduced proportionally to compensate.")
        if over_pp > p.threshold_pp and k not in p.no_target:
            # Redeeming x also shrinks the total, so solve (L - x) = t·(T - x)  →  x = (L - t·T) / (1 - t)
            t = p.targets[k] / 100
            redemptions[k] = over_pp / 100 * total / (1 - t) if t < 1 else over_pp / 100 * total

    target_val = {k: total * pct / 100 for k, pct in eff.items()}
    band = p.threshold_pp / 100 * total
    drift_before = {k: (cur_by_class[k] - target_val[k]) / total * 100 for k in p.targets}

    # Upper bound on what an account can buy: its cash plus what it may sell.
    capacity = {a.id: a.cash for a in p.accounts}
    for (a_id, s_id), (q, bv) in held.items():
        at_loss = bv is not None and q * sec[s_id].price < bv and not sec[s_id].managed
        if (not acc[a_id].taxable or p.allow_taxable_sells or (p.allow_loss_sells and at_loss)
                or (a_id, s_id) in p.loss_switch):
            capacity[a_id] += q * sec[s_id].price

    # ---- decision variables per (account, security) pair --------------- #
    # Trade sizes are CONTINUOUS (shares); only the yes/no decisions are integer.
    # Whole-share rounding happens afterwards (sells up, buys down → cash stays ≥ 0)
    # and the fractional final buy absorbs the remainder.  This keeps solves fast.
    V = _Vars()
    pairs = []
    const_offset = 0.0
    keys = set(held) | _buy_candidates(p, acc, sec, held)
    missing_acb = set()
    switched: set = set()                 # (account, security) loss switches applied
    for (a_id, s_id) in sorted(keys):
        a, s = acc[a_id], sec[s_id]
        if not any(k in p.targets for k in s.exposure) or s.price <= 0:
            continue
        q_held, bv = held.get((a_id, s_id), [0.0, 0.0])
        level = p.buy_levels.get((a_id, s_id))
        # Superficial loss doesn't apply to a provider-managed sleeve as a whole: what's
        # actually disposed of is the provider's choice of underlying stocks.
        sl_applies = not s.managed
        phasing_out = a_id in s.replaced_in
        can_buy = (level is not None and not phasing_out
                   and not (sl_applies and s_id in p.recent_loss_sells))

        # realised gain per share if sold (taxable accounts only)
        gain_ps = 0.0
        if a.taxable and q_held > 0:
            if bv is None:
                gain_ps = s.price * W.unknown_gain_fraction
                missing_acb.add(s.ticker)
            else:
                gain_ps = s.price - bv / q_held
        is_loss = a.taxable and q_held > 0 and bv is not None and gain_ps < 0
        # A provider-managed sleeve's book value goes stale (its tax-loss harvesting lowers it),
        # so an apparent loss there may be a gain: it never counts as a loss sale.
        loss_ps = -gain_ps if is_loss and not s.managed else 0.0
        loss_switch = (a_id, s_id) in p.loss_switch and phasing_out and loss_ps > 0
        can_sell = q_held > 0 and s.sellable and (not a.taxable or p.allow_taxable_sells
                                                   or (p.allow_loss_sells and loss_ps > 0) or loss_switch)
        if is_loss and sl_applies and s_id in p.recent_buys:
            can_sell = False   # loss would be superficial
            notes.append(f"{s.ticker} in {a.name}: sale at a loss blocked – bought within the last 30 days.")

        max_buy = capacity[a_id] / s.price if can_buy else 0.0
        lim = p.holding_limits.get((a_id, s_id))
        if lim is not None:
            max_buy = min(max_buy, max(lim.room, 0.0) / s.price)
            if max_buy < 1e-6:
                max_buy = 0.0
        sell_cost = (W.idle_cash + W.turnover) * s.price + (W.gain * max(gain_ps, 0.0) if a.taxable else 0.0)
        if phasing_out:
            sell_cost -= W.migrate * s.price

        i = dict(acct=a, sec=s, held=q_held, gain_ps=gain_ps, loss_ps=loss_ps,
                 is_loss=is_loss, level=level or 0)
        i["b"] = V.add(0, max_buy, cost=s.price * (W.priority * (level or 0) - W.idle_cash + W.turnover))
        i["s"] = V.add(0, q_held if can_sell else 0, cost=sell_cost)
        i["yb"] = V.add(0, 1 if max_buy > 0 else 0, cost=W.ticket + p.trade_cost, integer=True)
        i["ys"] = V.add(0, 1 if can_sell else 0, cost=W.ticket + p.trade_cost, integer=True)
        # z = position open after trading.  Held positions get a reward for closing
        # (cost −position on 1−z ≡ +position on z minus a constant) so the objective
        # carries no large constant and the solver's optimality gap means real dollars.
        i["z"] = V.add(0, 1, cost=W.position, integer=True)
        if q_held > 0:
            const_offset += W.position
        if loss_switch and can_sell:
            # Accepted loss switch: sell the whole position now (realises the loss).
            V.lb[i["s"]] = q_held
            V.lb[i["ys"]] = 1
            V.ub[i["z"]] = 0
            switched.add((a_id, s_id))
        pairs.append(i)

    if missing_acb and p.allow_taxable_sells:
        notes.append("Book value missing for " + ", ".join(sorted(missing_acb)) +
                     " in taxable accounts – treated as 100% gain (most conservative).")

    drift_in = W.drift_in_pp * 100.0 / total      # per $ of in-band drift
    cls_vars = {}
    for k in p.targets:
        cls_vars[k] = dict(
            oo=V.add(cost=W.drift_out), uo=V.add(cost=W.drift_out),
            # in-band deviation split into 4 tiers (flat cost in stage 1, convex in stage 2)
            oi=[V.add(0, band / 4, cost=drift_in) for _ in W.target_pull],
            ui=[V.add(0, band / 4, cost=drift_in) for _ in W.target_pull],
        )

    # ---- constraints --------------------------------------------------- #
    rows, lo, hi = [], [], []

    def row(coefs, l, h):
        rows.append(coefs); lo.append(l); hi.append(h)

    for i in pairs:
        pr = i["sec"].price
        row({i["b"]: 1, i["yb"]: -V.ub[i["b"]]}, -np.inf, 0)                       # buy ⇒ ticket
        row({i["s"]: 1, i["ys"]: -i["held"]}, -np.inf, 0)                         # sell ⇒ ticket
        # position-open flag z (tight form): buying ⇒ open; closed ⇒ entire holding sold
        row({i["yb"]: 1, i["z"]: -1}, -np.inf, 0)
        row({i["yb"]: 1, i["ys"]: 1}, -np.inf, 1)                                 # never buy+sell same line
        if i["held"] > 0:
            row({i["s"]: 1, i["z"]: i["held"]}, i["held"], np.inf)

    for a in p.accounts:  # cash feasibility per account
        coefs = {}
        for i in pairs:
            if i["acct"].id != a.id:
                continue
            pr = i["sec"].price
            coefs[i["b"]] = pr
            coefs[i["s"]] = -pr
            coefs[i["yb"]] = p.trade_cost
            coefs[i["ys"]] = p.trade_cost
        if coefs:
            row(coefs, -np.inf, a.cash)

    for k, cv in cls_vars.items():  # drift definition per asset class
        coefs = {cv["oo"]: -1, cv["uo"]: 1, **{v: -1 for v in cv["oi"]}, **{v: 1 for v in cv["ui"]}}
        for i in pairs:
            w = i["sec"].exposure.get(k)
            if w:
                pr = i["sec"].price * w
                coefs[i["b"]] = pr
                coefs[i["s"]] = -pr
        rhs = target_val[k] - cur_by_class[k]
        row(coefs, rhs, rhs)

    # superficial loss inside this plan: a loss sale of X forbids buying X anywhere
    # (X = the security, or its sl_group – e.g. a phased-out ETF and its replacement)
    for i in pairs:
        if not i["is_loss"] or i["sec"].managed:
            continue
        for j in pairs:
            if j["sec"].sl_key == i["sec"].sl_key and j is not i and V.ub[j["yb"]] > 0:
                row({i["ys"]: 1, j["yb"]: 1}, -np.inf, 1)

    # no swaps inside an account (sell X, buy a different Y of the same asset class)
    by_account: dict[int, list] = {}
    for i in pairs:
        by_account.setdefault(i["acct"].id, []).append(i)
    for a_id, group in by_account.items():
        for i in group:
            if V.ub[i["ys"]] <= 0:
                continue
            allowed = i["sec"].replaced_in.get(a_id) if (a_id, i["sec"].id) in switched else None
            for j in group:
                if (j is not i and j["sec"].id != allowed and V.ub[j["yb"]] > 0
                        and j["sec"].overlaps(i["sec"])):
                    row({i["ys"]: 1, j["yb"]: 1}, -np.inf, 1)

    # ---- solve ---------------------------------------------------------- #
    # scipy's HiGHS wrapper only exposes a RELATIVE gap.  Pin the objective's scale
    # with a fixed variable so that rel_gap × anchor ≈ the absolute tolerance we want
    # (well under one trade ticket).
    anchor = V.add(1, 1, cost=_GAP_ANCHOR - const_offset)

    def run(costs, rows, lo, hi):
        A = lil_matrix((len(rows), V.n))
        for r, coefs in enumerate(rows):
            for v, c in coefs.items():
                A[r, v] = c
        return milp(
            np.array(costs), integrality=np.array(V.integ),
            bounds=Bounds(np.array(V.lb), np.array(V.ub)),
            constraints=LinearConstraint(A.tocsr(), np.array(lo), np.array(hi)),
            options={"time_limit": p.time_limit, "mip_rel_gap": _ABS_TOL / _GAP_ANCHOR},
        )

    # Stage 1: cheapest plan that gets every class inside its band.
    res = run(V.c, rows, lo, hi)
    if res.x is None:
        raise RuntimeError(f"Optimiser found no feasible plan: {res.message}")

    # Stage 2: if we're trading anyway, size the trades toward target – but with
    # no more trades and no more realised gain than stage 1.  Within-band portfolios
    # that need no trades are left alone.
    tickets = [v for i in pairs for v in (i["yb"], i["ys"])]
    n_trades = int(round(sum(res.x[v] for v in tickets)))
    costs_used = V.c
    if p.aim_for_target and n_trades > 0:
        gain_coef = {i["s"]: W.gain * max(i["gain_ps"], 0.0) for i in pairs
                     if i["acct"].taxable and i["gain_ps"] > 0}
        stage1_gain = sum(res.x[v] * c for v, c in gain_coef.items())
        costs2 = list(V.c)
        for cv in cls_vars.values():
            for tier, w in zip(range(len(W.target_pull)), W.target_pull):
                costs2[cv["oi"][tier]] = w
                costs2[cv["ui"][tier]] = w
        rows2, lo2, hi2 = list(rows), list(lo), list(hi)
        rows2.append({v: 1 for v in tickets}); lo2.append(-np.inf); hi2.append(n_trades)
        if gain_coef:
            rows2.append(gain_coef); lo2.append(-np.inf); hi2.append(stage1_gain + 1.0)
        res2 = run(costs2, rows2, lo2, hi2)
        if res2.x is not None:
            res, costs_used = res2, costs2
        else:
            log.warning("Stage-2 (aim for target) solve failed: %s – keeping stage-1 plan", res2.message)

    # Stage 3: same plan shape, but sell taxable losers where that's possible.
    loss_pairs = [i for i in pairs if i["loss_ps"] > 0 and V.ub[i["s"]] > 0]
    if p.prefer_loss_sales and loss_pairs and n_trades > 0:
        res3 = _prefer_losses(p, W, V, pairs, cls_vars, loss_pairs, tickets, rows, lo, hi, costs_used,
                              res.x, total, run)
        if res3 is not None:
            res = res3
    if res.status != 0:
        notes.append("Optimiser hit its time limit – plan is good but may not be optimal.")
    x = res.x

    # ---- read back trades ---------------------------------------------- #
    trades: list[Trade] = []
    cash_left = {a.id: a.cash for a in p.accounts}
    after = dict(cur_by_class)

    def shift(security, amount):
        for k, w in security.exposure.items():
            if k in after:
                after[k] += amount * w

    for i in pairs:
        s, a = i["sec"], i["acct"]
        nb = math.floor(x[i["b"]] + 1e-6) if round(x[i["yb"]]) == 1 else 0
        ns = 0.0
        if round(x[i["ys"]]) == 1 and x[i["s"]] > 1e-6:
            ns = math.ceil(x[i["s"]] - 1e-6)
            if ns >= i["held"] - 1e-9 or round(x[i["z"]]) == 0:
                ns = i["held"]            # closing the position: sell everything, incl. fractions
        if ns > 1e-9:
            gain = ns * i["gain_ps"] if a.taxable else None
            trades.append(Trade(a.id, s.id, "SELL", ns, s.price_native, s.currency, ns * s.price,
                                realized_gain=gain))
            cash_left[a.id] += ns * s.price - p.trade_cost
            shift(s, -ns * s.price)
        if nb > 0:
            trades.append(Trade(a.id, s.id, "BUY", nb, s.price_native, s.currency, nb * s.price))
            cash_left[a.id] -= nb * s.price + p.trade_cost
            shift(s, nb * s.price)

    # ---- fractional final buy: put leftover cash into this account's buys -- #
    # Goes to the buy whose asset class is furthest below target, never pushing a
    # class past the top of its band.  No new tickets are created.
    if p.fractional_final:
        for a in p.accounts:
            buys = [t for t in trades if t.account_id == a.id and t.action == "BUY"]
            buys.sort(key=lambda t: sum(w * (after[k] - target_val[k])
                                        for k, w in sec[t.security_id].exposure.items() if k in after))
            for t in buys:
                s = sec[t.security_id]
                room = min([cash_left[a.id]] + [(target_val[k] + band - after[k]) / w
                                                for k, w in s.exposure.items() if k in after and w > 0])
                lim = p.holding_limits.get((a.id, s.id))
                if lim is not None:
                    room = min(room, lim.room - t.quantity * s.price)
                extra = math.floor(room / s.price * 1e4) / 1e4
                if extra <= 0:
                    continue
                t.quantity = round(t.quantity + extra, 4)
                t.amount_base = t.quantity * s.price
                t.is_final = True
                cash_left[a.id] -= extra * s.price
                shift(s, extra * s.price)
                if cash_left[a.id] < 0.01:
                    break

    # ---- FX conversions the user must do before buying ------------------- #
    # Accounts hold cash in one currency in this app; flag net foreign-currency buys.
    for a in p.accounts:
        net: dict[str, float] = {}
        for t in trades:
            if t.account_id == a.id and t.currency != a.currency:
                net[t.currency] = net.get(t.currency, 0.0) + (1 if t.action == "BUY" else -1) * t.quantity * t.price_native
        for ccy, amt in net.items():
            if amt > 1:
                notes.append(f"{a.name}: convert about {fmt_money(amt, ccy, p.base_currency)} from {a.currency} before buying "
                             "(planned at spot rate).")

    notes += _migration_notes(p, acc, sec, held, trades, switched)
    notes += _limit_notes(p, acc, sec, pairs, trades, after, target_val, band)
    notes += _hybrid_notes(p, sec, trades)
    notes += _closed_notes(p, sec, after, target_val, band)
    loss_sells = [t for t in trades if t.action == "SELL" and (t.realized_gain or 0) < -0.5]
    if loss_sells:
        what = ", ".join(sorted({f"{sec[t.security_id].ticker} in {acc[t.account_id].name}" for t in loss_sells}))
        lost = -sum(t.realized_gain for t in loss_sells)
        bought = {sec[t.security_id].sl_key for t in trades if t.action == "BUY"}
        notes.append(f"Sells at a loss in a taxable account ({what}): about "
                     f"{fmt_money(lost, None, p.base_currency, 0)} of capital losses to offset gains this year, the "
                     "previous three, or later. Don't buy these – or a fund on the same index – in any account, "
                     "yours or your spouse's, for 30 days, including through dividend reinvestment (DRIP); "
                     "a buy in an RRSP or TFSA loses the deduction for good.")
        if any(sec[t.security_id].sl_key in bought for t in loss_sells):   # pragma: no cover – blocked above
            notes.append("Warning: this plan also buys a security sold at a loss – check the superficial-loss rule.")

    drift_after = {k: (after[k] - target_val[k]) / total * 100 for k in p.targets}
    out = [k for k, d in drift_after.items() if abs(d) > p.threshold_pp + 1e-6]
    sells_tax = [t for t in trades if t.action == "SELL" and acc[t.account_id].taxable]
    trades.sort(key=lambda t: (acc[t.account_id].name, 0 if t.action == "SELL" else 1, -t.amount_base))
    return Result(
        status="optimal" if res.status == 0 else "time_limit",
        trades=trades, total_value=total,
        effective_targets=eff, redemptions=redemptions, drift_before=drift_before, drift_after=drift_after, out_of_band=out,
        realized_gain=sum(t.realized_gain or 0 for t in sells_tax),
        realized_loss=-sum(min(t.realized_gain or 0, 0) for t in sells_tax),
        taxable_sells=len(sells_tax), cash_left=cash_left, notes=_dedupe(notes),
        objective=float(res.fun) - _GAP_ANCHOR,
    )


def _limit_notes(p, acc, sec, pairs, trades, after, target_val, band) -> list[str]:
    """Plan notes for per-account maximum allocations: buys that fill a holding, buys into a
    holding spread over several broker accounts, and asset classes left short because every
    account that may hold a limited security is full."""
    if not p.holding_limits:
        return []
    notes: list[str] = []
    bought: dict[tuple[int, int], float] = {}
    for t in trades:
        if t.action == "BUY":
            key = (t.account_id, t.security_id)
            bought[key] = bought.get(key, 0.0) + t.amount_base

    def full(key):
        lim = p.holding_limits[key]
        per_acct = lim.limit / max(lim.broker_accounts, 1)
        return lim.room - bought.get(key, 0.0) < max(sec[key[1]].price, 0.005 * per_acct)

    def money(v):
        return fmt_money(v, None, p.base_currency, 0)

    filled, filled_closed, split = [], [], []
    for key, amt in sorted(bought.items()):
        lim = p.holding_limits.get(key)
        if lim is None:
            continue
        what = f"{sec[key[1]].ticker} in {acc[key[0]].name}"
        if full(key):
            (filled_closed if key[1] in p.closed_to_new else filled).append(what)
        if lim.broker_accounts > 1:
            per_acct = lim.limit / lim.broker_accounts
            split.append(f"{what} ({lim.broker_accounts} broker accounts, {money(per_acct)} limit each)")
    if filled:
        notes.append("These buys bring a holding up to its per-account limit: " + ", ".join(filled) +
                     ". Later plans won't add to them unless you open another broker account for it.")
    if filled_closed:
        notes.append("These buys bring a holding up to its per-account limit: " + ", ".join(filled_closed) +
                     ". The product takes no new positions, so later plans can't add to them.")
    if split:
        notes.append("Spread over several broker accounts: " + "; ".join(split) +
                     " – put each buy in a broker account that still has room under its limit.")

    # Classes still short where every buyable holding of a limited security is full.
    # (closed_to_new securities get their own note, see _closed_notes.)
    limited_by_class: dict[int, list] = {}
    for i in pairs:
        key = (i["acct"].id, i["sec"].id)
        if key in p.holding_limits and p.buy_levels.get(key) is not None \
                and i["acct"].id not in i["sec"].replaced_in and i["sec"].id not in p.closed_to_new:
            for k in i["sec"].exposure:
                if k in after:
                    limited_by_class.setdefault(k, []).append(key)
    for k, keys in sorted(limited_by_class.items()):
        short = target_val[k] - after[k]
        if short <= band / 2 or not all(full(key) for key in keys):
            continue
        tickers = sorted({sec[s_id].ticker for _, s_id in keys})
        where = ", ".join(sorted({acc[a_id].name for a_id, _ in keys}))
        notes.append(f"{p.class_names.get(k, k)} is still {money(short)} below target, but "
                     f"{'/'.join(tickers)} is at its per-account limit everywhere it can be bought ({where}). "
                     "To add more, open another broker account for it under one of those accounts and raise "
                     "the holding's broker-account count – or add another security to this asset class.")
    return notes


def _hybrid_notes(p, sec, trades) -> list[str]:
    """What each hybrid buy adds to its asset classes – the split isn't visible in the trade."""
    bought: dict[int, float] = {}
    for t in trades:
        if t.action == "BUY" and sec[t.security_id].mix:
            bought[t.security_id] = bought.get(t.security_id, 0.0) + t.amount_base
    return [f"{sec[s_id].ticker} covers several asset classes; buying {fmt_money(amt, None, p.base_currency, 0)} adds "
            + ", ".join(f"{fmt_money(amt * w, None, p.base_currency, 0)} to {p.class_names.get(k, k)}"
                        for k, w in sorted(sec[s_id].mix.items(), key=lambda kw: -kw[1])) + "."
            for s_id, amt in sorted(bought.items())]


def _closed_notes(p, sec, after, target_val, band) -> list[str]:
    """Asset classes left outside the band, with a security that takes no new positions:
    say what's still open and why the plan stopped there."""
    notes = []
    for k in p.targets:
        short = target_val[k] - after[k]
        closed = sorted(sec[s].ticker for s in p.closed_to_new if s in sec and k in sec[s].exposure)
        if not closed or short <= band + 1:
            continue
        open_ids = {s_id for (_, s_id) in p.buy_levels if s_id in sec and s_id not in p.closed_to_new
                    and k in sec[s_id].exposure}
        pure = sorted(sec[s].ticker for s in open_ids if not sec[s].mix)
        hybrid = sorted(sec[s].ticker for s in open_ids if sec[s].mix)
        line = (f"{p.class_names.get(k, k)} is still {fmt_money(short, None, p.base_currency, 0)} below target. "
                f"{'/'.join(closed)} {'are' if len(closed) > 1 else 'is'} closed to new positions")
        if pure:
            line += f"; {'/'.join(pure)} can still be bought where there's cash and room."
        elif hybrid:
            line += (f", and {'/'.join(hybrid)} also adds to other asset classes: buying more of it needs cash in an "
                     "account that may hold it, and stops when it would push those further off target than it helps "
                     "here. If this persists, adjust the targets of the classes it covers to match its mix.")
        else:
            line += " and nothing else in this asset class can be bought – add another security, or lower the target."
        notes.append(line)
    return notes


def _prefer_losses(p, W, V, pairs, cls_vars, loss_pairs, tickets, rows, lo, hi, costs, x, total, run):
    """Stage 3. Freeze the plan's shape – no more trades, no more realised gain, each asset
    class ending within a few dollars of where *x* put it – and reward capital losses
    realised in taxable accounts, so the plan sells a taxable loser instead of a registered
    holding when either would do. Returns the new result, or None to keep *x*.

    A loss sale the earlier stages didn't choose is never paired with a buy of another
    security in the same asset class: the two could be identical property (two funds on
    the same index), which would make the loss superficial."""
    rows3, lo3, hi3 = list(rows), list(lo), list(hi)
    n = int(round(sum(x[v] for v in tickets)))
    rows3.append({v: 1 for v in tickets}); lo3.append(-np.inf); hi3.append(n)
    gain_coef = {i["s"]: max(i["gain_ps"], 0.0) for i in pairs if i["acct"].taxable and i["gain_ps"] > 0}
    if gain_coef:
        rows3.append(gain_coef); lo3.append(-np.inf); hi3.append(sum(x[v] * c for v, c in gain_coef.items()) + 1.0)
    tol = max(5.0, total * 1e-5)
    for k in cls_vars:
        coefs = {}
        for i in pairs:
            w = i["sec"].exposure.get(k)
            if w:
                coefs[i["b"]] = i["sec"].price * w
                coefs[i["s"]] = -i["sec"].price * w
        if coefs:
            net = sum(x[v] * c for v, c in coefs.items())
            rows3.append(coefs); lo3.append(net - tol); hi3.append(net + tol)
    for i in loss_pairs:
        if x[i["s"]] > 1e-6:
            continue
        for j in pairs:
            if (j["sec"].overlaps(i["sec"]) and j["sec"].sl_key != i["sec"].sl_key
                    and V.ub[j["yb"]] > 0):
                rows3.append({i["ys"]: 1, j["yb"]: 1}); lo3.append(-np.inf); hi3.append(1)
    costs3 = list(costs)
    for i in loss_pairs:
        costs3[i["s"]] -= W.loss * i["loss_ps"]
    res3 = run(costs3, rows3, lo3, hi3)
    if res3.x is None:
        log.warning("Stage-3 (prefer losses) solve failed: %s – keeping the earlier plan", res3.message)
        return None
    realised = lambda sol: sum(sol[i["s"]] * i["loss_ps"] for i in loss_pairs)
    return res3 if realised(res3.x) > realised(x) + 1.0 else None


def _buy_candidates(p: Problem, acc, sec, held) -> set:
    """Buy candidates: anything already held in that account, plus – per account and
    asset class – the single best NEW security (lowest priority level, then the one
    most held elsewhere in the portfolio, then cheapest price for fine granularity).
    A hybrid (several asset classes) is always offered, next to each class's own pick.
    Offering every eligible ticker as a new position adds nothing but solver symmetry."""
    held_elsewhere: dict[int, float] = {}
    for (a_id, s_id), (q, _) in held.items():
        held_elsewhere[s_id] = held_elsewhere.get(s_id, 0.0) + q * sec[s_id].price
    # (account, security) pairs where that security replaces something in that account
    replacing = {(a_id, r) for s in sec.values() for a_id, r in s.replaced_in.items()}
    best: dict[tuple[int, int], tuple] = {}
    out = set()
    for (a_id, s_id), lvl in p.buy_levels.items():
        if a_id not in acc or s_id not in sec or sec[s_id].price <= 0:
            continue
        if a_id in sec[s_id].replaced_in:          # phased out here: never a buy candidate
            continue
        if s_id in p.recent_loss_sells and not sec[s_id].managed and (a_id, s_id) not in held:
            continue
        if (a_id, s_id) in held:
            out.add((a_id, s_id))
            continue
        if sec[s_id].mix:       # a hybrid isn't a like-for-like alternative to any one class's pick
            out.add((a_id, s_id))
            continue
        key = (a_id, sec[s_id].asset_class_id)
        if any(sec[o].replaced_in.get(a_id) == s_id for (oa, o) in held if oa == a_id):
            # The phased-out security is held here: its replacement for this account is THE
            # new candidate of the class, whatever its priority level.
            rank = (-1, 0, 0.0, 0.0, s_id)
        else:
            # This account's replacement beats other new candidates of its class at the same level.
            rank = (lvl, 0 if (a_id, s_id) in replacing else 1, -held_elsewhere.get(s_id, 0.0), sec[s_id].price, s_id)
        if key not in best or rank < best[key]:
            best[key] = rank
    out |= {(a_id, rank[-1]) for (a_id, _), rank in best.items()}
    return out


def loss_switch_candidates(p: Problem, min_loss_pct: float) -> list[dict]:
    """Phased-out holdings in taxable accounts worth switching now because selling them
    realises a loss of at least *min_loss_pct* % of their book value. Only where the
    replacement isn't treated as identical property (else the loss would be denied), the
    old security wasn't bought in the last 30 days, its book value is known and it isn't
    a provider-managed sleeve, and the replacement can be bought in that account."""
    acc = {a.id: a for a in p.accounts}
    sec = {s.id: s for s in p.securities}
    held: dict[tuple[int, int], list] = {}
    for pos in p.positions:
        if pos.account_id in acc and pos.security_id in sec and pos.quantity > 0:
            q, bv = held.get((pos.account_id, pos.security_id), [0.0, 0.0])
            bv = None if (bv is None or pos.book_value is None) else bv + pos.book_value
            held[(pos.account_id, pos.security_id)] = [q + pos.quantity, bv]
    out = []
    for (a_id, s_id), (q, bv) in sorted(held.items()):
        s, a = sec[s_id], acc[a_id]
        new_id = s.replaced_in.get(a_id)
        if (new_id is None or new_id not in sec or not a.taxable or bv is None or bv <= 0 or s.managed
                or not s.sellable or s.price <= 0):
            continue
        value = q * s.price
        loss = bv - value
        if loss <= 0 or loss / bv * 100 < min_loss_pct - 1e-9:
            continue
        if sec[new_id].sl_key == s.sl_key or s_id in p.recent_buys or (a_id, new_id) not in p.buy_levels:
            continue
        out.append(dict(account_id=a_id, account=a.name, security_id=s_id, ticker=s.ticker,
                        replacement_id=new_id, replacement=sec[new_id].ticker,
                        value=value, loss=loss, loss_pct=loss / bv * 100))
    return out


def _migration_notes(p: Problem, acc, sec, held, trades, switched) -> list[str]:
    """One line per phased-out security: what this plan moves and what's left, and where."""
    notes = []
    sold: dict[tuple[int, int], float] = {}
    for t in trades:
        if t.action == "SELL":
            sold[(t.account_id, t.security_id)] = sold.get((t.account_id, t.security_id), 0.0) + t.quantity
    for s in sorted(sec.values(), key=lambda s: s.ticker):
        if not s.replaced_in:
            continue
        new_t = _replacement_label(s, sec, acc, held)
        moved = sum(q for (a_id, s_id), q in sold.items() if s_id == s.id and a_id in s.replaced_in) * s.price
        left_tax = left_reg = 0.0
        for (a_id, s_id), (q, _) in held.items():
            if s_id != s.id or a_id not in s.replaced_in:
                continue
            v = max(q - sold.get((a_id, s_id), 0.0), 0.0) * s.price
            if acc[a_id].taxable:
                left_tax += v
            else:
                left_reg += v
        if not (moved or left_tax or left_reg):
            continue
        m = lambda v: fmt_money(v, None, p.base_currency, 0)
        line = f"Phasing out {s.ticker} → {new_t}: "
        line += f"this plan sells {m(moved)}; " if moved > 0.5 else "nothing sold this time; "
        left = left_tax + left_reg
        if left < 0.5:
            line += "fully switched."
        else:
            parts = []
            if left_reg >= 0.5:
                parts.append(f"{m(left_reg)} in registered accounts")
            if left_tax >= 0.5:
                parts.append(f"{m(left_tax)} in taxable accounts")
            line += f"{m(left)} left ({' and '.join(parts)})."
            line += (" It's sold only when its asset class needs trimming"
                     + (", and in taxable accounts only when that's no worse for tax" if left_tax >= 0.5 else "")
                     + ".")
        done = sorted(acc[a_id].name for (a_id, s_id) in switched if s_id == s.id)
        if done:
            line += (f" Switched now at a loss in {', '.join(done)} – the replacement is marked as not identical "
                     f"property, so buying it right away keeps the loss; just don't buy {s.ticker} back for 30 days.")
        if not s.sellable:
            line += f" {s.ticker} can't be sold on demand, so it only shrinks as you redeem it."
        notes.append(line)
    return notes


def _replacement_label(s, sec, acc, held) -> str:
    """'NEW', or with different replacements per account 'XEF (VXUS in RRSP)' – the one
    used in most accounts first, the others with the accounts holding s that use them."""
    by_new: dict[int, list[int]] = {}
    for a_id, r in s.replaced_in.items():
        by_new.setdefault(r, []).append(a_id)
    tick = lambda r: sec[r].ticker if r in sec else "its replacement"
    if len(by_new) == 1:
        return tick(next(iter(by_new)))
    main = max(by_new, key=lambda r: (len(by_new[r]), -r))
    others = []
    for r, accts in sorted(by_new.items(), key=lambda kv: tick(kv[0])):
        if r == main:
            continue
        names = [acc[a].name for a in accts if (a, s.id) in held] or [acc[a].name for a in accts]
        others.append(f"{tick(r)} in {', '.join(sorted(names))}")
    return f"{tick(main)} ({'; '.join(others)})"


def _dedupe(seq):
    seen, out = set(), []
    for s in seq:
        if s not in seen:
            seen.add(s); out.append(s)
    return out
