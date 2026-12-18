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

Asset class groups (apply_groups): several classes planned against ONE target, e.g. Bonds 11%
= Canadian bonds (5–11%) + US bonds (0–4%). apply_groups() rewrites a Problem so the group
takes its members' place: everything above (drift, band, no swaps, redemptions …) then sees a
single class, so the split between members never causes a trade. On top of that, per group:
  * each account buys from an ordered list; a later choice only once every earlier one is at
    a limit (class maximum, security cap, per-account maximum) or can't be bought there
  * maximums only steer buys. Drifting past one never causes a sale
  * a class under its minimum gets the group's new money first; it never causes a trade either
  * a class that isn't over its band isn't sold to make room for the group while the group can
    be bought with cash somewhere else
  * nothing is bought once the group is at target, or sold unless it's over its band. One
    exception, the last-resort relocation (see _relocate): when another class can't be
    brought inside its band any other way, sell in one account and rebuy in another
Without groups or caps none of this adds a variable or a row: the solve is the same as before.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field, replace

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
    # Part of `cash` that hasn't arrived yet: expected proceeds of a pending redemption. The
    # solve treats it as cash like any other; rebalancer.py marks the buys it pays for.
    awaiting: float = 0.0
    # Part of `cash` held in another currency than the account's: {currency: base $}. Buys in
    # that currency spend it before anything is converted (and charged the fee).
    foreign_cash: dict = field(default_factory=dict)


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
class ShareLimit:
    """Buys stop when these holdings together reach max_pct % of the portfolio."""
    label: str                        # "Bond-US" or "ZSDB"
    max_pct: float
    weights: dict                     # security_id -> share of its value that counts
    is_class: bool = False            # a member class's maximum (else one security's cap)


@dataclass
class GroupIn:
    """Several asset classes sharing one target. See apply_groups()."""
    id: int
    name: str
    target: float                     # % of the portfolio
    members: dict                     # asset_class_id -> (min %, max %)
    order: dict                       # account_id -> [security_id, …], first choice first
    # Spending tiers: the short-term (T2) securities of this group and their minimum in base
    # currency (years × spending): (frozenset of security ids, amount) or None. A shortfall
    # beyond the band is drift; the rest of the group (T3) may be sold to fix it.
    tier: tuple | None = None


@dataclass
class GroupRules:
    """A group inside a Problem (keyed by its stand-in class id)."""
    name: str
    order: dict                       # account_id -> [security_id, …]
    members: list                     # [(name, min %, max %, {security_id: weight})]
    tier: tuple | None = None         # (name, {security_id: 1.0}, minimum in base currency)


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
    relocate: float = 0.02               # per $ of a group sold only to make room for another class
    make_room: float = 200.0             # per account where a class that isn't over target is sold to buy a
                                         # group: buy it where there's cash instead, unless that leaves drift
    group_taxable_sell: float = 0.02     # per $ of a group sold in a taxable account, not at a loss:
                                         # registered accounts go first even when the gain is tiny
    group_rank: float = 0.0002           # per $ and place in the buying order: sell later choices first
    group_over_max: float = 0.001        # per $ sold in a member class past its maximum: sell it first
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
    # Currency conversion fee by size of the conversion: [(from amount in base, % fee), …],
    # ascending from 0. Empty = conversions are free (spot rate). See fx_fee().
    fx_tiers: list = field(default_factory=list)
    # Review-step overrides: (account_id, security_id) -> base $ to buy there whatever the
    # rules say. A limit it breaks is set aside for that security (the caller warns).
    forced_buys: dict = field(default_factory=dict)
    # Opt-in: sell a group member class past its maximum down to it, in registered accounts
    # (or at a loss), and rebuy within the group.
    trim_over_max: bool = False
    # Spending-tier withdrawals (rebalancer._withdrawal_rules): (account_id, security_id) pairs
    # that may be sold although their group isn't over target (short-term holdings raising a
    # withdrawal), pairs that may not be sold at all, and an extra per-$ cost on selling some.
    sell_anyway: set = field(default_factory=set)
    no_sell: set = field(default_factory=set)
    sell_penalty: dict = field(default_factory=dict)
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
    # Asset class groups and caps – filled in by apply_groups().
    groups: dict = field(default_factory=dict)        # stand-in class id -> GroupRules
    limits: list = field(default_factory=list)        # [ShareLimit]
    group_of: dict = field(default_factory=dict)      # member asset_class_id -> stand-in class id
    # Buying orders of classes not in a group: asset_class_id -> GroupRules (no members). Only
    # the order is enforced, as for a group; nothing else about groups applies.
    orders: dict = field(default_factory=dict)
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
    # stand-in class id -> [{name, before, after, min, max}] in % of the portfolio
    group_split: dict = field(default_factory=dict)
    # Each group buy and why: [{account_id, security_id, amount, group, reason}]
    group_buys: list = field(default_factory=list)

    @property
    def max_out_of_band(self) -> float:
        return max((abs(self.drift_after[k]) for k in self.out_of_band), default=0.0)


# --------------------------------------------------------------------------- #
# Asset class groups
# --------------------------------------------------------------------------- #
def apply_groups(p: Problem, groups: list[GroupIn], security_caps: dict | None = None) -> Problem:
    """*p* with each group standing in for its member classes, and with caps on single
    securities (security_id -> max % of the portfolio). Returns *p* itself if there are none."""
    caps = {s: c for s, c in (security_caps or {}).items() if c is not None}
    if not groups and not caps:
        return p
    original = {s.id: s.exposure for s in p.securities}
    group_of = {k: -g.id for g in groups for k in g.members}        # class ids are positive
    securities = []
    for s in p.securities:
        mix: dict[int, float] = {}
        for k, w in s.exposure.items():
            mix[group_of.get(k, k)] = mix.get(group_of.get(k, k), 0.0) + w
        if len(mix) == 1:
            securities.append(replace(s, asset_class_id=next(iter(mix)), mix=None))
        else:
            securities.append(replace(s, asset_class_id=group_of.get(s.asset_class_id, s.asset_class_id), mix=mix))
    limits, rules = [], {}
    for g in groups:
        members = []
        for k, (lo, hi) in g.members.items():
            name = p.class_names.get(k, str(k))
            weights = {s: e[k] for s, e in original.items() if k in e}
            members.append((name, lo, hi, weights))
            limits.append(ShareLimit(name, hi, weights, is_class=True))
        tier = None
        if g.tier and g.tier[1] > 0 and g.tier[0]:
            tier = ("Short-term (T2)", {s_id: 1.0 for s_id in g.tier[0]}, g.tier[1])
        rules[-g.id] = GroupRules(g.name, {a: list(o) for a, o in g.order.items()}, members, tier)
    for s in securities:
        if s.id in caps:
            limits.append(ShareLimit(s.ticker, caps[s.id], {s.id: 1.0}))
    in_group = {s.id: s.asset_class_id for s in securities if s.mix is None and s.asset_class_id in rules}
    return replace(
        p, securities=securities, groups=rules, limits=limits, group_of=group_of,
        targets={**{k: t for k, t in p.targets.items() if k not in group_of}, **{-g.id: g.target for g in groups}},
        class_names={**p.class_names, **{-g.id: g.name for g in groups}},
        no_target=p.no_target - set(group_of),
        # The order is the whole list: what isn't on it isn't bought in that account.
        buy_levels={(a, s): lvl for (a, s), lvl in p.buy_levels.items()
                    if s not in in_group or s in rules[in_group[s]].order.get(a, ())})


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


def fx_fee(amount: float, tiers) -> tuple[float, float]:
    """(fee, % rate) for converting *amount* (base currency, either direction) under *tiers*."""
    amount, pct = abs(amount), 0.0
    for lo, rate in tiers:
        if amount >= lo - 1e-9:
            pct = rate
    return amount * pct / 100, pct


def _fx_conversions(p, trades) -> dict:
    """{(account_id, currency): base $ to convert into that currency (+) or out of it (−)}.
    Cash already held in the currency is spent first. With a fee schedule, what's left of it
    stays there unless the account's own currency is short; without one, net sales are
    converted back (the old behaviour: one cash balance per account)."""
    acc = {a.id: a for a in p.accounts}
    net: dict[tuple, float] = {}
    home_net: dict[int, float] = {}
    for t in trades:
        a = acc.get(t.account_id)
        if a is None:
            continue
        sign = 1 if t.action == "BUY" else -1
        if t.currency != a.currency:
            net[(a.id, t.currency)] = net.get((a.id, t.currency), 0.0) + sign * t.amount_base
        else:
            home_net[a.id] = home_net.get(a.id, 0.0) + sign * t.amount_base
    for a in p.accounts:                  # foreign cash alone may fund home buys
        for c, v in a.foreign_cash.items():
            if c != a.currency and v > 0:
                net.setdefault((a.id, c), 0.0)
    out: dict[tuple, float] = {}
    for (a_id, ccy), n in net.items():
        a = acc[a_id]
        have = a.foreign_cash.get(ccy, 0.0)
        if n > have:
            out[(a_id, ccy)] = n - have
        elif p.fx_tiers:
            home_cash = a.cash - sum(v for c, v in a.foreign_cash.items() if c != a.currency)
            short = home_net.get(a_id, 0.0) - home_cash
            if short > 0:
                out[(a_id, ccy)] = -min(short, have - n)
        elif n < 0:
            out[(a_id, ccy)] = n
    return {k: v for k, v in out.items() if abs(v) > 1e-6}


def solve(p: Problem) -> Result:
    res = _solve(p)
    return (_relocate(p, res) or res) if p.groups else res


def _relocate(p: Problem, plan: Result) -> Result | None:
    """Last resort: some ungrouped class is still outside its band after *plan*. Try again
    with the groups' holdings allowed to be sold in one account and rebought in another.
    "Nothing simpler": every other sale stays at most what *plan* already does. Returns the
    new plan only if it brings the other classes closer to their bands; the groups
    themselves may not end up outside theirs (or further out than in *plan*)."""
    if all(k in p.groups for k in plan.out_of_band):
        return None
    sold: dict[tuple[int, int], float] = {}
    for t in plan.trades:
        if t.action == "SELL":
            sold[(t.account_id, t.security_id)] = t.quantity
    alt = _solve(p, relocate=sold)
    grouped = {s.id for s in p.securities if s.mix is None and s.asset_class_id in p.groups}
    moved = [t for t in alt.trades if t.action == "SELL" and t.security_id in grouped
             and t.quantity > sold.get((t.account_id, t.security_id), 0.0) + 1e-9]

    def outside(r, k):
        return max(0.0, abs(r.drift_after[k]) - p.threshold_pp)

    others = [k for k in p.targets if k not in p.groups]
    gain = sum(outside(plan, k) for k in others) - sum(outside(alt, k) for k in others)
    if (not moved or gain < 0.02 or max(outside(alt, k) for k in others) > max(outside(plan, k) for k in others) + 1e-6
            or any(outside(alt, k) > outside(plan, k) + 1e-6 for k in p.groups)):
        return None
    acc, sec = {a.id: a.name for a in p.accounts}, {s.id: s for s in p.securities}
    helped = sorted(p.class_names[k] for k in others if outside(plan, k) - outside(alt, k) > 0.01)
    for g in p.groups:
        sells = [t for t in moved if sec[t.security_id].asset_class_id == g]
        if not sells:
            continue
        buys = [t for t in alt.trades if t.action == "BUY" and sec[t.security_id].mix is None
                and sec[t.security_id].asset_class_id == g]
        what = lambda ts: ", ".join(f"{sec[t.security_id].ticker} in {acc[t.account_id]} "  # noqa: E731
                                    f"({fmt_money(t.amount_base, None, p.base_currency, 0)})" for t in ts)
        alt.notes.insert(0, f"{p.groups[g].name}: sells {what(sells)} only to make room for {', '.join(helped)}, which "
                            "can't be brought inside its band any other way"
                            + (f"; rebought as {what(buys)}." if buys else "."))
    return alt


def _solve(p: Problem, relocate: dict | None = None) -> Result:
    """One plan. *relocate* (see _relocate): group holdings may be sold although the group
    isn't over target; the dict caps every other sale, (account, security) -> quantity."""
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

    # ---- groups and share limits ---------------------------------------- #
    value_of: dict[int, float] = {}
    for (_, s_id), (q, _) in held.items():
        value_of[s_id] = value_of.get(s_id, 0.0) + q * sec[s_id].price
    dust = 1e-4 * total                   # less room or gap than this isn't worth a trade
    forced_secs = {s_id for (_, s_id) in p.forced_buys}
    shares = [_Share(L, total, value_of, sec, dust) for L in p.limits if not forced_secs & set(L.weights)]
    trimming = ({s_id for sh in shares if sh.over and sh.limit.is_class for s_id in sh.limit.weights}
                if p.trim_over_max else set())
    # Spending tiers: a short-term class short beyond the band is drift like any other. The
    # rest of its group may be sold (registered, or at a loss) to rebuy it.
    floor_short = _floor_short(p, value_of, total, band, dust)
    for g, name, weights, need, now in floor_short:
        notes.append(f"{p.groups[g].name} – {name} is {fmt_money(need - now, None, p.base_currency, 0)} short of its "
                     f"minimum ({fmt_money(need, None, p.base_currency, 0)}, years of spending) – topped up, from the "
                     "rest of the group if new money isn't enough.")
        trimming |= {s.id for s in p.securities if s.mix is None and s.asset_class_id == g
                     and not weights.get(s.id)}
    trim_groups = {sec[s_id].asset_class_id for s_id in trimming if s_id in sec}
    if relocate is not None:              # what's sold in one account makes room in another
        for sh in shares:
            sh.full = sh.full and not any(s_id in sh.limit.weights and sec[s_id].asset_class_id in p.groups
                                          for s_id in value_of)
    full = {s_id: sh for sh in shares if sh.full for s_id in sh.limit.weights}
    over = {g for g in p.groups if cur_by_class[g] > target_val[g] + band + 1e-6}
    reached = {g for g in p.groups if cur_by_class[g] >= target_val[g] - dust}
    switching = {sec[s_id].asset_class_id for (_, s_id) in p.loss_switch if s_id in sec}

    # ---- decision variables per (account, security) pair --------------- #
    # Trade sizes are CONTINUOUS (shares); only the yes/no decisions are integer.
    # Whole-share rounding happens afterwards (sells up, buys down → cash stays ≥ 0)
    # and the fractional final buy absorbs the remainder.  This keeps solves fast.
    V = _Vars()
    pairs = []
    const_offset = 0.0
    keys = set(held) | _buy_candidates(p, acc, sec, held) | {k for k in p.forced_buys if k[0] in acc and k[1] in sec}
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
        group = s.asset_class_id if s.mix is None and s.asset_class_id in p.groups else None
        if s_id in full:
            can_buy = False
        if group is not None and (group in over or (group in reached and relocate is None)) \
                and group not in switching and not (group in trim_groups and group not in over):
            can_buy = False
        forced = p.forced_buys.get((a_id, s_id))
        if forced is not None:
            can_buy = True
        can_sell = q_held > 0 and s.sellable and (not a.taxable or p.allow_taxable_sells
                                                   or (p.allow_loss_sells and loss_ps > 0) or loss_switch)
        if is_loss and sl_applies and s_id in p.recent_buys:
            can_sell = False   # loss would be superficial
            notes.append(f"{s.ticker} in {a.name}: sale at a loss blocked – bought within the last 30 days.")

        trim = s_id in trimming and q_held > 0 and s.sellable and (not a.taxable or loss_ps > 0)
        if group is not None and group not in over and not loss_switch and not trim \
                and (a_id, s_id) not in p.sell_anyway:
            # Not over target: only a last-resort relocation may sell it – and never a taxable
            # loss, since what's rebought could be identical property.
            can_sell = can_sell and relocate is not None and not is_loss
        if trim:
            can_sell = not (is_loss and sl_applies and s_id in p.recent_buys)
        if (a_id, s_id) in p.no_sell:
            can_sell = False
        q_sell = q_held
        if relocate is not None and group is None and not loss_switch:
            q_sell = min(q_held, relocate.get((a_id, s_id), 0.0))
            can_sell = can_sell and q_sell > 1e-9

        max_buy = max(capacity[a_id], 0.0) / s.price if can_buy else 0.0
        lim = p.holding_limits.get((a_id, s_id)) if forced is None else None
        if lim is not None:
            max_buy = min(max_buy, max(lim.room, 0.0) / s.price)
            if max_buy < 1e-6:
                max_buy = 0.0
        sell_cost = (W.idle_cash + W.turnover) * s.price + (W.gain * max(gain_ps, 0.0) if a.taxable else 0.0)
        if phasing_out:
            sell_cost -= W.migrate * s.price
        sell_cost += p.sell_penalty.get((a_id, s_id), 0.0) * s.price
        extra = 0.0                       # only while choosing the trades, not while sizing them
        if group is not None:
            order = p.groups[group].order.get(a_id, [])
            sell_cost -= W.group_rank * (order.index(s_id) if s_id in order else len(order)) * s.price
            if any(sh.over and sh.limit.is_class and s_id in sh.limit.weights for sh in shares):
                sell_cost -= W.group_over_max * s.price
            if a.taxable and loss_ps <= 0:
                sell_cost += W.group_taxable_sell * s.price
            if relocate is not None and group not in over:
                extra = W.relocate * s.price

        i = dict(acct=a, sec=s, held=q_held, gain_ps=gain_ps, loss_ps=loss_ps,
                 is_loss=is_loss, level=level or 0, group=group, extra=extra, trim=trim)
        b_lo = 0.0
        if forced is not None:            # the override: this much, whatever else the plan does
            b_lo = min(forced, capacity[a_id]) / s.price
            max_buy = b_lo
        i["b"] = V.add(b_lo, max_buy, cost=s.price * (W.priority * (level or 0) - W.idle_cash + W.turnover))
        i["s"] = V.add(0, q_sell if can_sell else 0, cost=sell_cost + extra)
        i["yb"] = V.add(1 if b_lo > 0 else 0, 1 if max_buy > 0 else 0, cost=W.ticket + p.trade_cost, integer=True)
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

    # Currency conversion fees: per account and foreign currency, the net amount converted
    # (either way) falls in exactly one tier, whose rate applies to all of it.
    # Cash in that currency (AccountIn.foreign_cash) is spent first; only what's missing is
    # converted, and sale proceeds may stay in the currency they came in.
    fx_fee_vars: dict[int, dict] = {}                 # account_id -> {segment var: rate}
    fx_legs: dict[int, set] = {}                      # account_id -> ids of the trade vars in its foreign rows
    fx_home: dict[int, dict] = {}                     # account_id -> {conversion var: ±1} for its home-cash row
    if p.fx_tiers:
        for a in p.accounts:
            fc = {c: v for c, v in a.foreign_cash.items() if c != a.currency and v > 0}
            for ccy in sorted(({i["sec"].currency for i in pairs if i["acct"].id == a.id} | set(fc)) - {a.currency}):
                legs = [i for i in pairs if i["acct"].id == a.id and i["sec"].currency == ccy]
                cap = sum((V.ub[i["b"]] + V.ub[i["s"]]) * i["sec"].price for i in legs) + fc.get(ccy, 0.0) \
                    + (max(a.cash, 0.0) if fc.get(ccy) else 0.0)
                if not math.isfinite(cap) or cap <= 0:
                    continue
                up, down = V.add(0, cap), V.add(0, cap)
                net = {up: -1, down: 1}
                for i in legs:
                    net[i["b"]] = i["sec"].price
                    net[i["s"]] = -i["sec"].price
                    fx_legs.setdefault(a.id, set()).update((i["b"], i["s"]))
                row(net, -np.inf, fc.get(ccy, 0.0))               # this currency's cash stays ≥ 0
                fx_home.setdefault(a.id, {}).update({up: 1, down: -1})
                segs, picks = {up: -1, down: -1}, {}
                for n, (lo_t, rate) in enumerate(p.fx_tiers):
                    if lo_t > cap:
                        break
                    hi_t = min(p.fx_tiers[n + 1][0], cap) if n + 1 < len(p.fx_tiers) else cap
                    z = V.add(0, 1, integer=True)
                    seg = V.add(0, hi_t, cost=rate / 100)
                    row({seg: 1, z: -hi_t}, -np.inf, 0)
                    row({seg: 1, z: -lo_t}, 0, np.inf)
                    segs[seg] = 1
                    picks[z] = 1
                    fx_fee_vars.setdefault(a.id, {})[seg] = rate / 100
                row(segs, 0, 0)                                   # the tiers add up to what's converted
                row(picks, -np.inf, 1)                            # … and only one of them is used

    for a in p.accounts:  # cash feasibility per account (its own currency, with a fee schedule)
        coefs = dict(fx_fee_vars.get(a.id, {}))
        coefs.update(fx_home.get(a.id, {}))
        foreign = fx_legs.get(a.id, set())
        for i in pairs:
            if i["acct"].id != a.id:
                continue
            pr = i["sec"].price
            if i["b"] not in foreign:
                coefs[i["b"]] = pr
                coefs[i["s"]] = -pr
            coefs[i["yb"]] = p.trade_cost
            coefs[i["ys"]] = p.trade_cost
        if coefs:
            home_cash = a.cash - (sum(v for c, v in a.foreign_cash.items() if c != a.currency)
                                  if a.id in fx_home else 0.0)
            row(coefs, -np.inf, home_cash)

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
            allowed = set()
            if i["trim"] and i["group"] is not None:     # trimming: rebuy elsewhere in the group
                allowed |= set(p.groups[i["group"]].order.get(a_id, ()))
            if (a_id, i["sec"].id) in switched:
                allowed = {i["sec"].replaced_in.get(a_id)}
                if i["group"] is not None:          # the replacement may be at a limit: next choice
                    allowed |= set(p.groups[i["group"]].order.get(a_id, ()))
                elif i["sec"].mix is None and i["sec"].asset_class_id in p.orders:
                    allowed |= set(p.orders[i["sec"].asset_class_id].order.get(a_id, ()))
            for j in group:
                if (j is not i and j["sec"].id not in allowed and V.ub[j["yb"]] > 0
                        and j["sec"].overlaps(i["sec"])):
                    row({i["ys"]: 1, j["yb"]: 1}, -np.inf, 1)

    if p.limits or p.groups or p.orders:
        _group_rows(p, V, pairs, shares, total, dust, row, floor_short)
    for g in p.groups:
        for pairs_here in by_account.values():
            buys = [j for j in pairs_here if j["group"] == g and V.ub[j["yb"]] > 0]
            sells = [i for i in pairs_here if i["group"] is None and V.ub[i["ys"]] > 0
                     and not any(cur_by_class[k] > target_val[k] + band for k in i["sec"].exposure if k in p.targets)]
            if buys and sells:
                swap = V.add(0, 1, cost=W.make_room)
                for i in sells:
                    for j in buys:
                        row({i["ys"]: 1, j["yb"]: 1, swap: -1}, -np.inf, 1)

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
        for i in pairs:
            if i["extra"]:
                costs2[i["s"]] -= i["extra"]
        for cv in cls_vars.values():
            for tier, w in zip(range(len(W.target_pull)), W.target_pull):
                costs2[cv["oi"][tier]] = w
                costs2[cv["ui"][tier]] = w
        rows2, lo2, hi2 = list(rows), list(lo), list(hi)
        rows2.append({v: 1 for v in tickets}); lo2.append(-np.inf); hi2.append(n_trades)
        if gain_coef:
            rows2.append(gain_coef); lo2.append(-np.inf); hi2.append(stage1_gain + 1.0)
        fee_coef = {v: r for fees in fx_fee_vars.values() for v, r in fees.items()}
        if fee_coef:                                     # … and no more conversion fees
            rows2.append(fee_coef); lo2.append(-np.inf)
            hi2.append(sum(res.x[v] * c for v, c in fee_coef.items()) + 1.0)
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
    if p.fx_tiers:                       # the fees come out of the account's cash too
        for (a_id, _), amt in _fx_conversions(p, trades).items():
            cash_left[a_id] -= fx_fee(amt, p.fx_tiers)[0]
    top_rate = max((r for _, r in p.fx_tiers), default=0.0) / 100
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
                for sh in shares:
                    w = sh.limit.weights.get(s.id)
                    if w:
                        room = min(room, (sh.cap - sh.after(trades)) / w)
                if s.currency != a.currency:
                    room = min(room, cash_left[a.id] / (1 + top_rate))   # leave room for the fee
                extra = math.floor(room / s.price * 1e4) / 1e4
                if extra <= 0:
                    continue
                t.quantity = round(t.quantity + extra, 4)
                t.amount_base = t.quantity * s.price
                t.is_final = True
                cash_left[a.id] -= extra * s.price * (1 + (top_rate if s.currency != a.currency else 0.0))
                shift(s, extra * s.price)
                if cash_left[a.id] < 0.01:
                    break

    # ---- FX conversions the user must do before buying ------------------- #
    # Accounts hold cash in one currency in this app; flag net foreign-currency buys (and,
    # when there's a fee schedule, net sales converted back too).
    conversions = _fx_conversions(p, trades)
    for a in p.accounts:
        rate: dict[str, float] = {}       # native per base $, from this plan's trades
        for t in trades:
            if t.account_id == a.id and t.currency != a.currency and t.amount_base > 0:
                rate[t.currency] = t.quantity * t.price_native / t.amount_base
        for (a_id, ccy), amt in sorted(conversions.items()):
            if a_id != a.id:
                continue
            fee, pct = fx_fee(amt, p.fx_tiers)
            cost = (f" Conversion fee about {fmt_money(fee, None, p.base_currency, 0)} ({pct:g}%)." if fee >= 1
                    else " No conversion fee at this size." if p.fx_tiers else "")
            held = a.foreign_cash.get(ccy, 0.0)
            native = (lambda v: fmt_money(v * rate[ccy], ccy, p.base_currency)) if ccy in rate else \
                (lambda v: fmt_money(v, None, p.base_currency))
            if amt > 1:
                notes.append(f"{a.name}: convert about {native(amt)} from {a.currency} before buying (planned at spot "
                             f"rate){f', after spending the {ccy} cash already there' if held > 1 else ''}.{cost}")
            elif amt < -1 and (p.fx_tiers or held <= 1):
                what = "the sales leave about" if held <= 1 else "convert about"
                notes.append(f"{a.name}: {what} {native(-amt)} to convert back to {a.currency}.{cost}"
                             if held <= 1 else
                             f"{a.name}: convert about {native(-amt)} of its {ccy} cash to {a.currency} for the "
                             f"{a.currency} buys.{cost}")

    group_buys: list = []
    if p.groups:
        notes += _group_notes(p, acc, sec, pairs, trades, shares, total, cash_left, after, target_val, band, dust,
                              relocate is not None, group_buys)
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
        group_split={g: _split(rules, total, value_of, trades) for g, rules in p.groups.items()},
        group_buys=group_buys,
    )


class _Share:
    """A ShareLimit against this portfolio, in base currency."""

    def __init__(self, limit, total, value_of, sec, dust):
        self.limit, self.total = limit, total
        self.now = sum(value_of.get(s, 0.0) * w for s, w in limit.weights.items())
        self.cap = limit.max_pct / 100 * total
        self.room = max(0.0, self.cap - self.now)
        prices = [sec[s].price for s in limit.weights if s in sec and sec[s].price > 0]
        self.full = self.room < max(dust, min(prices, default=0.0))
        self.over = self.now > self.cap + dust
        self.f = None                     # 0/1 variable: full once the plan is done

    def after(self, trades):
        return self.now + sum((1 if t.action == "BUY" else -1) * t.amount_base * self.limit.weights.get(t.security_id, 0)
                              for t in trades)

    def filled(self, trades, price):
        """No worthwhile room left after *trades* (whole shares leave up to one share unused)."""
        return self.full or self.cap - self.after(trades) < max(price, 1e-4 * self.total)


def _group_rows(p, V, pairs, shares, total, dust, row, floor_short=()):
    """Constraints for share limits, the buying order and class minimums (see module docs)."""
    by_key = {(i["acct"].id, i["sec"].id): i for i in pairs}

    def net(weights):
        """$ the plan adds to these holdings, and the most it could take out of them."""
        coefs, out = {}, 0.0
        for i in pairs:
            w = weights.get(i["sec"].id)
            if w:
                coefs[i["b"]] = i["sec"].price * w
                coefs[i["s"]] = -i["sec"].price * w
                out += V.ub[i["s"]] * i["sec"].price * w
        return coefs, out

    for _, _, weights, need, now in floor_short:
        # Spending tier short beyond the band: every $ still short after the plan is drift
        coefs, _ = net(weights)
        e = V.add(0, np.inf, cost=p.weights.drift_out)
        row({**coefs, e: 1}, need - now, np.inf)

    for sh in shares:
        coefs, out = net(sh.limit.weights)
        if p.trim_over_max and sh.over and sh.limit.is_class and coefs:
            # Trimming: every $ still past the maximum after the plan costs like drift outside the band
            e = V.add(0, np.inf, cost=p.weights.drift_out)
            row({**coefs, e: -1}, -np.inf, sh.cap - sh.now)
        if sh.full or not coefs:
            continue
        row(coefs, -np.inf, sh.room)
        sh.f = V.add(0, 1, integer=True)                                  # f=1 ⇒ filled to the limit
        row({**coefs, sh.f: -(max(sh.room - 1, 0) + out)}, -out, np.inf)

    used_up: dict[tuple[int, int], list] = {}

    def at_limit(i, instead):
        """0/1 variables, any of which at 1 means this holding can't take more while *instead*
        still can. A limit both count toward is no reason to switch (ZSDB → ZDB when their
        shared class is at its maximum)."""
        key = (i["acct"].id, i["sec"].id)
        if key not in used_up:
            used_up[key] = []
            if key in p.holding_limits:
                h = V.add(0, 1, integer=True)
                row({i["b"]: 1, h: -V.ub[i["b"]] if p.holding_limits[key].room / i["sec"].price <= V.ub[i["b"]] + 1e-6
                     else -p.holding_limits[key].room / i["sec"].price}, -1e-6, np.inf)
                used_up[key].append(h)
        return used_up[key] + [sh.f for sh in shares if sh.f is not None and i["sec"].id in sh.limit.weights
                               and instead["sec"].id not in sh.limit.weights]

    for g, rules in {**p.groups, **p.orders}.items():
        # Classes under their minimum, with 0/1 "reached by this plan"
        short = []
        tier = [(rules.tier[0], rules.tier[2] / total * 100, None, rules.tier[1])] if getattr(rules, "tier", None) else []
        for name, lo, _, weights in list(rules.members) + tier:
            need = lo / 100 * total - sum(i["held"] * i["sec"].price * weights.get(i["sec"].id, 0) for i in pairs)
            if need > dust:
                coefs, out = net(weights)
                m = V.add(0, 1, integer=True)
                row({**coefs, m: -(need - 1 + out)}, -out, np.inf)
                short.append((weights, need, m))
        for a_id, order in rules.order.items():
            listed = [by_key[(a_id, s)] for s in order if (a_id, s) in by_key and V.ub[by_key[(a_id, s)]["yb"]] > 0]
            for n, i in enumerate(listed):
                mine = next((c for c in short if i["sec"].id in c[0]), None)
                for earlier in listed[:n]:
                    flags = {f: 1 for f in at_limit(earlier, i)}
                    if mine and earlier["sec"].id not in mine[0]:
                        # Filling its class's minimum comes before the order – but only up to it
                        big = V.ub[i["b"]] * i["sec"].price
                        row({i["b"]: i["sec"].price * mine[0][i["sec"].id], **{f: -big for f in flags}}, -np.inf, mine[1])
                    else:
                        row({i["yb"]: 1, **{f: -1 for f in flags}}, -np.inf, 0)
                for weights, _, m in short:
                    if i["sec"].id in weights:
                        continue
                    for j in listed:                      # could have gone to the class that's short
                        if j["sec"].id in weights:
                            row({i["yb"]: 1, m: -1, **{f: -1 for f in at_limit(j, i)}}, -np.inf, 0)


def _floor_short(p, value_of, total, band, dust) -> list:
    """[(group, name, weights, minimum $, now $)] for each group's short-term (T2) tier short
    of its minimum by more than the band."""
    out = []
    for g, r in p.groups.items():
        if not r.tier:
            continue
        name, weights, need = r.tier
        now = sum(value_of.get(s, 0.0) * w for s, w in weights.items())
        if need - now > max(band, dust):
            out.append((g, name, weights, need, now))
    return out


def _split(rules, total, value_of, trades) -> list[dict]:
    out = []
    for name, lo, hi, weights in rules.members:
        now = sum(value_of.get(s, 0.0) * w for s, w in weights.items())
        new = now + sum((1 if t.action == "BUY" else -1) * t.amount_base * weights.get(t.security_id, 0) for t in trades)
        out.append(dict(name=name, before=now / total * 100, after=new / total * 100, min=lo, max=hi))
    return out


_NTH = ("first", "second", "third", "fourth", "fifth", "sixth")


def _group_notes(p, acc, sec, pairs, trades, shares, total, cash_left, after, target_val, band, dust,
                 relocating, group_buys=None) -> list[str]:
    """Why each group buy went where it did, limits already passed, and cash a group couldn't use."""
    notes = []
    by_key = {(i["acct"].id, i["sec"].id): i for i in pairs}
    money = lambda v: fmt_money(v, None, p.base_currency, 0)  # noqa: E731

    def why_not(a_id, s_id):
        """Why this choice can't take (more) money in that account, or None."""
        i = by_key.get((a_id, s_id))
        s = sec.get(s_id)
        if s is None:
            return "no price"
        for sh in shares:
            if s_id in sh.limit.weights and sh.filled(trades, s.price):
                what = s.ticker if not sh.limit.is_class else sh.limit.label
                return f"{what} is {'over' if sh.over else 'at'} its {sh.limit.max_pct:g}% maximum"
        if a_id in s.replaced_in:
            return f"{s.ticker} is being phased out"
        if (a_id, s_id) not in p.buy_levels:
            return f"{s.ticker} can't be bought there (buying order, or New money setting)"
        if s_id in p.recent_loss_sells and not s.managed:
            return f"{s.ticker} was sold at a loss in the last 30 days"
        lim = p.holding_limits.get((a_id, s_id))
        got = sum(t.amount_base for t in trades if t.action == "BUY" and (t.account_id, t.security_id) == (a_id, s_id))
        if lim is not None and lim.room - got < max(s.price, dust):
            return f"{s.ticker} is at its per-account limit"
        if i is None or (i["is_loss"] and any(t.action == "SELL" and t.security_id == s_id for t in trades)):
            return f"{s.ticker} isn't available"
        return None

    for g, rules in p.groups.items():
        short_before = {name: lo for name, lo, _, w in rules.members
                        if sum(i["held"] * i["sec"].price * w.get(i["sec"].id, 0) for i in pairs) < lo / 100 * total - dust}
        for t in trades:
            order = rules.order.get(t.account_id, [])
            if t.action == "BUY" and (t.account_id, t.security_id) in p.forced_buys \
                    and sec[t.security_id].asset_class_id == g:
                notes.append(f"{rules.name}: buys {money(t.amount_base)} of {sec[t.security_id].ticker} in "
                             f"{acc[t.account_id].name} – your override.")
                if group_buys is not None:
                    group_buys.append(dict(account_id=t.account_id, security_id=t.security_id, amount=t.amount_base,
                                           group=rules.name, group_id=-g, reason="your override"))
                continue
            if t.action != "BUY" or t.security_id not in order:
                continue
            s, n = sec[t.security_id], order.index(t.security_id)
            why = f"{_NTH[n] if n < len(_NTH) else f'no. {n + 1}'} choice there"
            own = next(((name, lo, hi, w) for name, lo, hi, w in rules.members if s.id in w), None)
            if n:
                reasons = [r for r in (why_not(t.account_id, o) for o in order[:n]) if r]
                if reasons:
                    why += " – " + ", ".join(dict.fromkeys(reasons))
                elif own and own[0] in short_before:
                    why += f" – {own[0]} is under its {own[1]:g}% minimum, so it comes first"
            if own:
                share = next(d["after"] for d in _split(rules, total, _values(pairs), trades) if d["name"] == own[0])
                why += f"; {own[0]} would be {share:.1f}% (maximum {own[2]:g}%)"
            notes.append(f"{rules.name}: buys {money(t.amount_base)} of {s.ticker} in {acc[t.account_id].name} – {why}.")
            if group_buys is not None:
                group_buys.append(dict(account_id=t.account_id, security_id=t.security_id, amount=t.amount_base,
                                       group=rules.name, group_id=-g, reason=why))
        for d in _split(rules, total, _values(pairs), []):
            if d["before"] > d["max"] + 0.01:
                notes.append(f"{d['name']} is {d['before']:.2f}% of the portfolio, over its {d['max']:g}% maximum. Nothing "
                             f"is sold for that; new {rules.name} money goes elsewhere.")
            elif d["before"] < d["min"] - 0.01:
                notes.append(f"{d['name']} is {d['before']:.2f}% of the portfolio, under its {d['min']:g}% minimum. New "
                             f"{rules.name} money goes there first.")
        short = target_val[g] - after[g]
        if short <= max(dust, 1.0):
            continue
        for a in p.accounts:
            cash = cash_left[a.id]
            if cash < max(1.0, dust / 10) and not (short > band and a.cash > dust):
                continue
            order = rules.order.get(a.id, [])
            if not order:
                why = "this account's type has no buying order (Settings, Asset class groups)"
            else:
                reasons = [why_not(a.id, s_id) for s_id in order]
                if all(reasons):
                    why = ", ".join(dict.fromkeys(reasons))
                elif cash < max(1.0, dust / 10):
                    continue
                else:
                    why = "the amount is too small to be worth another trade"
            left = f"{money(cash)} in {a.name} stays in cash" if cash >= max(1.0, dust / 10) else f"None bought in {a.name}"
            notes.append(f"{rules.name} is {money(short)} below target. {left}: {why}.")
    return notes


def _values(pairs) -> dict:
    out: dict[int, float] = {}
    for i in pairs:
        out[i["sec"].id] = out.get(i["sec"].id, 0.0) + i["held"] * i["sec"].price
    return out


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
    capped = {s_id for L in p.limits if not L.is_class for s_id in L.weights}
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
        if s_id in capped or ((sec[s_id].asset_class_id in p.groups or sec[s_id].asset_class_id in p.orders)
                              and not sec[s_id].mix):
            out.add((a_id, s_id))   # every choice on a buying order; a capped one needs a fallback next to it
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
            # With conversion fees, one in the account's own currency comes first.
            foreign = 1 if p.fx_tiers and sec[s_id].currency != acc[a_id].currency else 0
            rank = (lvl, 0 if (a_id, s_id) in replacing else 1, foreign, -held_elsewhere.get(s_id, 0.0),
                    sec[s_id].price, s_id)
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
