"""
rebalancer.py – Database adapter for the rebalancing optimiser.

The maths lives in services/optimizer.py (pure, unit-tested).  This module:
  1. snapshots a portfolio's accounts, holdings, targets and security preferences
     into an optimizer.Problem,
  2. runs the solve (twice in "Ask" mode – see below),
  3. replaces the portfolio's pending RebalanceTransactions with the new plan, and
  4. returns a JSON-serialisable summary for the Rebalance page.

Taxable-sell modes (Portfolio.taxable_sell_mode):
  never – sells only happen in registered accounts (plus, with Portfolio.allow_loss_sells,
          taxable holdings at a loss – they realise no gain)
  allow – taxable sells are allowed (still minimised via realised-gain cost)
  ask   – plan WITHOUT taxable sells; if some asset class is still outside its
          band, also solve WITH them and offer that plan (gain realised, trades,
          what it fixes) so the user can opt in from the Rebalance page.
"""
from __future__ import annotations

import logging
import math
from datetime import datetime, timedelta

from sqlalchemy import and_, or_

from extensions import db
from models import (BUY_CLOSED, BUY_EXISTING, Account, AssetClass, Holding, PendingRedemption, PlanOverride,
                    RebalanceTransaction, Security)
from services.fx import convert_to_base, get_exchange_rates
from services.money import fmt_money
from dataclasses import replace

from services.groups import (account_type_key, allowed_by_order, buying_orders, grouped_class_ids, optimizer_class_orders,
                             optimizer_groups, single_targets, total_target)
from services.optimizer import (AccountIn, HoldingLimit, PositionIn, Problem, SecurityIn, apply_groups,
                                loss_switch_candidates, solve)
from services.prices import normalize_ticker

log = logging.getLogger(__name__)

SUPERFICIAL_LOSS_DAYS = 30
TAXABLE_MODES = ("never", "ask", "allow")


# --------------------------------------------------------------------------- #
# Snapshot
# --------------------------------------------------------------------------- #
def _buy_levels(portfolio, accounts, securities) -> dict:
    """(account_id, security_id) -> priority level (always 0). Missing = may not buy.

    A class with a buying order of its own (services/groups.py) is bought only where its
    account type's list has the security; a class without one, anywhere. Grouped classes are
    narrowed to the group's order later, by apply_groups. On top of that,
    Security.buy_status: 'existing' → only accounts already holding it, 'closed' → none.
    """
    allowed = allowed_by_order(portfolio, accounts)
    levels = {}
    for sec in securities:
        if sec.buy_status == BUY_CLOSED:
            continue
        held_by = ({h.account_id for h in sec.holdings if h.quantity > 1e-9}
                   if sec.buy_status == BUY_EXISTING else None)
        only = allowed.get(sec.asset_class_id)
        for acc in accounts:
            if held_by is not None and acc.id not in held_by:
                continue
            if only is not None and (acc.id, sec.id) not in only:
                continue
            levels[(acc.id, sec.id)] = 0
    return levels


def build_problem(portfolio, exchange_rates, allow_taxable_sells: bool) -> tuple[Problem, list[str]]:
    base = portfolio.base_currency or "CAD"
    notes: list[str] = []
    accounts = Account.query.filter_by(portfolio_id=portfolio.id).all()
    targets = single_targets(portfolio)
    grouped = grouped_class_ids(portfolio)
    class_ids = {t.asset_class_id for t in targets} | grouped

    # One price per security (Security.last_price); a held copy is the fallback.
    holding_price = {}
    for acc in accounts:
        for h in acc.holdings:
            if h.price and h.price > 0:
                holding_price.setdefault(h.security_id, h.price)

    sec_in, securities = [], []
    unpriced = []
    candidates = [s for s in Security.query.filter_by(portfolio_id=portfolio.id).all()
                  if class_ids & s.class_weights.keys()]
    for sec in candidates:
        native = sec.last_price or holding_price.get(sec.id)
        if not native or native <= 0:
            unpriced.append(sec.ticker)
            continue
        securities.append(sec)
        sec_in.append(SecurityIn(
            id=sec.id, ticker=sec.ticker, asset_class_id=sec.asset_class_id,
            price=convert_to_base(native, sec.currency, base, exchange_rates),
            price_native=native, currency=sec.currency,
            sellable=not bool(getattr(sec, "is_illiquid", False)),
            managed=bool(getattr(sec, "is_managed", False)),
            mix=sec.class_weights if sec.is_hybrid else None,
        ))
    # Slices of a hybrid in a class without a target count as a 0% target: they can't be
    # ignored, since every $ put into the hybrid adds to them.
    no_target = {k for s in sec_in for k in s.exposure} - class_ids
    class_names = {t.asset_class_id: t.asset_class.name for t in targets}
    class_names.update({k: db.session.get(AssetClass, k).name for k in grouped})
    for k in sorted(no_target):
        class_names[k] = db.session.get(AssetClass, k).name
        parts = ", ".join(f"{s.exposure[k] * 100:g}% of {s.ticker}" for s in sec_in if k in s.exposure)
        notes.append(f"{class_names[k]} ({parts}) has no target, so it counts as 0% and holds back buying. Give it "
                     "a target, or count that slice under another asset class (Edit security).")
    if unpriced:
        notes.append("No price for " + ", ".join(sorted(unpriced)) +
                     " (not held and not in your price sheet) – they can't be bought this time.")
    levels = _buy_levels(portfolio, accounts, securities)
    sl_groups = _apply_migrations(portfolio, sec_in, securities, accounts, levels, notes)

    # Units with a redemption request filed are on their way out: plan as if gone. Unless
    # the money is to be withdrawn, the expected proceeds are earmarked as cash in the same
    # account, so the plan neither spends other cash on the gap they'll fill nor waits for
    # them to plan the rest; the buys they pay for are marked as waiting (_to_transactions).
    pending, awaiting = {}, {}
    for r in PendingRedemption.query.filter_by(portfolio_id=portfolio.id, status="pending").all():
        pending[(r.account_id, r.security_id)] = pending.get((r.account_id, r.security_id), 0.0) + r.quantity
        if r.reinvest is not False:
            awaiting[r.account_id] = awaiting.get(r.account_id, 0.0) + _expected_proceeds(r, base, exchange_rates)

    # Spending tiers: a withdrawal planned to fund external cash leaves the account's cash now,
    # so the plan raises it there (selling as needed) and balances what stays.
    from services.spending import planned_withdrawal
    withdrawal = planned_withdrawal(portfolio)
    taking = {}
    if withdrawal and any(a.id == withdrawal["account_id"] for a in accounts):
        taking[withdrawal["account_id"]] = withdrawal["amount"]

    acc_in = [AccountIn(
        id=a.id, name=a.name, taxable=not a.is_registered, currency=a.currency or base,
        cash=a.cash_in_base(base, exchange_rates) + awaiting.get(a.id, 0.0) - taking.get(a.id, 0.0),
        foreign_cash={a.alt_currency: convert_to_base(a.cash_alt, a.alt_currency, base, exchange_rates)}
        if (a.cash_alt or 0.0) > 0 else {},
        awaiting=awaiting.get(a.id, 0.0),
    ) for a in accounts]
    pos_in = []
    for acc in accounts:
        for h in acc.holdings:
            q = h.quantity - pending.get((acc.id, h.security_id), 0.0)
            if q <= 1e-9:
                continue
            # Book value is stored in the security's currency; the optimiser works in base.
            bv = None if h.book_value is None else convert_to_base(
                h.book_value * q / h.quantity, h.security.currency, base, exchange_rates)
            pos_in.append(PositionIn(
                account_id=acc.id, security_id=h.security_id, quantity=q, book_value=bv,
            ))
    for a in accounts:
        if a.id in taking:
            notes.append(f"Withdrawal to fund external cash: {fmt_money(taking[a.id], base, base, 0)} from {a.name} – "
                         "planned as cash leaving the account. Mark it done on the Rebalance page once withdrawn.")
    if pending:
        notes.append("Units with a pending redemption request are left out of this plan "
                     "(treated as already redeemed).")
    for a in accounts:
        if awaiting.get(a.id):
            notes.append(f"{a.name}: about {fmt_money(awaiting[a.id], base, base, 0)} of redemption proceeds is "
                         "counted as cash on its way. Buys it pays for are marked \"waiting\" and can be placed "
                         "once you mark the redemption received.")

    holding_limits = _holding_limits(accounts, securities, base, exchange_rates)

    recent_buys, recent_loss_sells = _superficial_loss_history(portfolio, notes)
    # A phased-out security and its replacements treated as identical property: a recent
    # buy or loss sale of any of them counts for all.
    for group in sl_groups:
        for seen in (recent_buys, recent_loss_sells):
            if seen & group:
                seen |= group

    problem = Problem(
        accounts=acc_in, securities=sec_in, positions=pos_in,
        targets={**{k: 0.0 for k in no_target}, **{t.asset_class_id: t.target_percentage for t in targets}},
        class_names=class_names,
        no_target=no_target,
        closed_to_new={s.id for s in securities if s.buy_status in (BUY_EXISTING, BUY_CLOSED)},
        buy_levels=levels,
        threshold_pp=portfolio.balanced_threshold if portfolio.balanced_threshold is not None else 0.5,
        trade_cost=portfolio.trade_cost or 0.0,
        fx_tiers=portfolio.fx_tiers,
        allow_taxable_sells=allow_taxable_sells,
        allow_loss_sells=portfolio.allow_loss_sells is not False,
        recent_buys=recent_buys,
        recent_loss_sells=recent_loss_sells,
        holding_limits=holding_limits,
        fractional_final=bool(portfolio.precision_rebalancing),
        base_currency=portfolio.base_currency or 'CAD',
    )
    problem.orders = optimizer_class_orders(portfolio, accounts)
    groups, caps, group_notes = optimizer_groups(portfolio, accounts)
    _apply_overrides(portfolio, problem, groups, {s.id for s in sec_in}, group_notes)
    return apply_groups(problem, groups, caps), notes + group_notes


def _apply_overrides(portfolio, problem, groups, priced, notes) -> None:
    """Review-step overrides (PlanOverride) onto the optimiser's input, in place. A security
    without an amount becomes the account's only choice for the group; one with an amount is
    bought exactly (Problem.forced_buys) and the rest of the group's money follows the order
    without it. Either may be outside the buying order: it's allowed there for this plan."""
    by_id = {g.id: g for g in groups}
    for ov in PlanOverride.query.filter_by(portfolio_id=portfolio.id).all():
        g = by_id.get(ov.group_id)
        if g is None or ov.security_id not in priced or ov.account_id not in g.order:
            continue
        problem.buy_levels[(ov.account_id, ov.security_id)] = 0
        if ov.amount is None:
            g.order[ov.account_id] = [ov.security_id]
        else:
            g.order[ov.account_id] = [s for s in g.order[ov.account_id] if s != ov.security_id]
            problem.forced_buys[(ov.account_id, ov.security_id)] = ov.amount


def _expected_proceeds(r, base, exchange_rates) -> float:
    """What a pending redemption should pay out, in base currency: its units at the
    security's current price (the holding's own price when there's no other)."""
    price = r.security.last_price
    if not price:
        h = Holding.query.filter_by(account_id=r.account_id, security_id=r.security_id).first()
        price = h.price if h else 0.0
    return convert_to_base(r.quantity * (price or 0.0), r.security.currency, base, exchange_rates)


def _holding_limits(accounts, securities, base, exchange_rates) -> dict:
    """{(account_id, security_id): HoldingLimit} for every security with a per-account
    maximum allocation (Security.account_limit), in every account. The limit is by market
    value: account_limit × the holding's broker_accounts (1 where it isn't held yet –
    the first broker account for it would have to be opened). Units with a pending
    redemption still count: they stay in the broker account until paid out."""
    out = {}
    for sec in securities:
        if not sec.account_limit or sec.account_limit <= 0:
            continue
        price = sec.last_price
        for acc in accounts:
            rows = [h for h in acc.holdings if h.security_id == sec.id]
            n = sum(h.broker_account_count for h in rows) if rows else 1
            value = sum(h.quantity * (price or h.price or 0.0) for h in rows)
            limit = sec.account_limit * n
            to_base = lambda v: convert_to_base(v, sec.currency, base, exchange_rates)  # noqa: E731
            out[(acc.id, sec.id)] = HoldingLimit(room=to_base(max(0.0, limit - value)), limit=to_base(limit),
                                                 broker_accounts=n)
    return out


def replacement_map(portfolio, security, accounts, securities, levels=None, priced_ids=None,
                    auto_only=False) -> dict:
    """Where *security* is being phased out, and into what: {account_id: (replacement, problem)}.

    Per account: its own override wins (replacement None = keep it there); otherwise the
    fixed default (replaced_by); otherwise, with phase_out_auto, the first security on the
    buying order for that account's type – the group's when the class is in one (so it may
    be another class of the group), else the class's own. A class without a buying order
    takes the security of the same class most already held in that account, then in the
    portfolio, then by ticker.
    *problem* says why an explicit choice can't be used this time (unpriced, other class,
    not on the buying order there) or that automatic found nothing; accounts not phased out
    are left out. priced_ids, if given, limits replacements to securities that can be bought
    this time. auto_only: ignore the saved choices and show what the automatic choice would pick."""
    if levels is None:
        levels = _buy_levels(portfolio, accounts, securities)
    held_in: dict[tuple[int, int], float] = {}
    held_all: dict[int, float] = {}
    for acc in accounts:
        for h in acc.holdings:
            v = h.quantity * (h.security.last_price or h.price or 0.0)
            held_in[(acc.id, h.security_id)] = held_in.get((acc.id, h.security_id), 0.0) + v
            held_all[h.security_id] = held_all.get(h.security_id, 0.0) + v
    klass = security.asset_class.name if security.asset_class else "asset class"
    group, orders = buying_orders(portfolio).get(security.asset_class_id, (None, {}))

    out = {}
    for acc in accounts:
        ov = None if auto_only else security.override_for(acc.id)
        if not auto_only and (ov is not None or security.replaced_by_id):
            new = ov.replacement if ov is not None else security.replaced_by
            if new is None:
                continue                                            # kept in this account
            problem = None
            if new.asset_class_id != security.asset_class_id:
                problem = f"{new.ticker} isn't in the same asset class"
            elif priced_ids is not None and new.id not in priced_ids:
                problem = f"{new.ticker} has no price"
            elif new.is_hybrid:
                problem = f"{new.ticker} covers several asset classes"
            elif group is not None and new not in orders.get(account_type_key(acc), []):
                problem = f"{new.ticker} isn't on {group.name}'s buying order for {account_type_key(acc)} accounts"
            elif (acc.id, new.id) not in levels:
                problem = f"{new.ticker} is closed to new positions"
            out[acc.id] = (new, problem)
        elif group is not None and (auto_only or security.phase_out_auto):
            new = next((s for s in orders.get(account_type_key(acc), [])
                        if s.id != security.id and not s.is_phasing_out and (acc.id, s.id) in levels
                        and (priced_ids is None or s.id in priced_ids)), None)
            out[acc.id] = (new, None if new else f"nothing else on {group.name}'s buying order can be bought there")
        elif auto_only or security.phase_out_auto:
            cands = [s for s in securities
                     if s.id != security.id and s.asset_class_id == security.asset_class_id
                     and not s.is_phasing_out and not s.is_hybrid and (acc.id, s.id) in levels
                     and (priced_ids is None or s.id in priced_ids)]
            if not cands:
                out[acc.id] = (None, f"no other {klass} security can be bought there")
                continue
            best = min(cands, key=lambda s: (-held_in.get((acc.id, s.id), 0.0), -held_all.get(s.id, 0.0), s.ticker))
            out[acc.id] = (best, None)
    return out


def _apply_migrations(portfolio, sec_in, securities, accounts, levels, notes) -> list[set]:
    """Mark phased-out securities on the optimiser's inputs, account by account (see
    replacement_map). An account whose replacement can't be used this time is paused:
    the old security is treated normally there and a note says why.
    Returns groups of security ids to treat as identical for the superficial-loss rule."""
    by_id = {s.id: s for s in sec_in}
    acc_name = {a.id: a.name for a in accounts}
    parent: dict[int, int] = {}

    def find(x):
        while parent.get(x, x) != x:
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    for sec in securities:
        if not sec.is_phasing_out or sec.id not in by_id:
            continue
        old = by_id[sec.id]
        paused: dict[str, list[str]] = {}          # reason → account names
        for acc_id, (new, problem) in replacement_map(portfolio, sec, accounts, securities, levels,
                                                      priced_ids=set(by_id)).items():
            if problem:
                paused.setdefault(problem, []).append(acc_name[acc_id])
                continue
            old.replaced_in[acc_id] = new.id
            if sec.migration_sl_link is not False:
                union(old.id, new.id)
        for reason, names in sorted(paused.items()):
            notes.append(f"Phasing out {sec.ticker} is paused in {', '.join(sorted(names))}: {reason}, so "
                         f"{sec.ticker} is treated as a normal holding there this time.")

    groups: dict[int, set] = {}
    for x in list(parent) + list(parent.values()):
        groups.setdefault(find(x), set()).add(x)
    for root, members in groups.items():
        for m in members:
            by_id[m].sl_group = root
    return [g for g in groups.values() if len(g) > 1]


def _managed_book_value_notes(portfolio) -> list[str]:
    """Warnings for provider-managed positions (e.g. direct indexing) in taxable accounts
    whose book value is missing, undated or old. The provider's own trades (tax-loss
    harvesting above all) lower the book value without anything being recorded here, so
    an old figure understates the gain a withdrawal would realise."""
    out = []
    for acc in Account.query.filter_by(portfolio_id=portfolio.id, is_registered=False).all():
        for h in acc.holdings:
            if not h.security.is_managed or not h.book_value_stale:
                continue
            where = f"{h.security.ticker} in {acc.name}"
            if h.book_value is None:
                out.append(f"{where}: no book value – a withdrawal is treated as 100% gain. "
                           "Enter the total book cost from your latest statement.")
            elif h.book_value_as_of is None:
                out.append(f"{where}: book value has no date, so it may be out of date. Re-enter it with "
                           "the date of the statement it came from.")
            else:
                out.append(f"{where}: book value is {h.book_value_age_days} days old "
                           f"(as of {h.book_value_as_of.isoformat()}). The provider's tax-loss harvesting "
                           "lowers it over time, so the gain on a withdrawal is probably understated – "
                           "update it from your latest statement.")
    return out


def _superficial_loss_history(portfolio, notes: list) -> tuple[set, set]:
    """Security ids (of THIS portfolio) bought, or sold at a loss, in the last 30 days.

    Optionally (Settings → superficial-loss link, off by default) also counts trades
    recorded in one other portfolio of the same login – e.g. a spouse's, who is an
    affiliated person under the rule. Portfolios have separate security lists, so the
    linked trades are matched to this portfolio's securities by ticker."""
    since = datetime.utcnow() - timedelta(days=SUPERFICIAL_LOSS_DAYS)
    T = RebalanceTransaction

    def recent(portfolio_id):
        # The window runs from the date the trade was placed (trade_date), which can be
        # earlier than when it was recorded here; older rows without one fall back.
        return T.query.filter(
            T.portfolio_id == portfolio_id,
            T.executed.is_(True),
            or_(T.trade_date >= since.date(),
                and_(T.trade_date.is_(None), T.executed_at >= since)),
        ).all()

    def split(txns, sec_id_of):
        buys, loss_sells = set(), set()
        for t in txns:
            sid = sec_id_of(t)
            if not sid:
                continue
            if t.action == "BUY":
                buys.add(sid)
            elif t.action == "SELL" and (t.realized_gain or 0) < 0:
                loss_sells.add(sid)
        return buys, loss_sells

    buys, loss_sells = split(recent(portfolio.id), lambda t: t.security_id)

    link = portfolio.sl_link_portfolio
    if link is not None and link.id != portfolio.id and link.user_id == portfolio.user_id:
        mine = {normalize_ticker(s.ticker): s.id
                for s in Security.query.filter_by(portfolio_id=portfolio.id).all()}
        b2, l2 = split(recent(link.id),
                       lambda t: t.security and mine.get(normalize_ticker(t.security.ticker)))
        if b2 or l2:
            notes.append(f'Superficial-loss check also covers recent trades recorded in "{link.name}".')
        buys |= b2
        loss_sells |= l2
    return buys, loss_sells


# --------------------------------------------------------------------------- #
# Plan generation
# --------------------------------------------------------------------------- #
def _summarise(result, problem) -> dict:
    names = problem.class_names
    return {
        "drift": [
            {"name": names[k], "before": round(result.drift_before[k], 2),
             "after": round(result.drift_after[k], 2), "target": problem.targets[k],
             "effective_target": round(result.effective_targets[k], 2),
             "out_of_band": k in result.out_of_band,
             "members": [{f: (round(v, 2) if isinstance(v, float) else v) for f, v in m.items()}
                         for m in result.group_split.get(k, [])]}
            for k in sorted(problem.targets, key=lambda k: -problem.targets[k])
        ],
        "trades": len(result.trades),
        "taxable_sells": result.taxable_sells,
        "realized_gain": round(result.realized_gain, 2),
        "realized_loss": round(getattr(result, "realized_loss", 0.0), 2),
        "notes": result.notes,
        "status": result.status,
        "max_out_of_band": round(result.max_out_of_band, 2),
    }


MIN_SPLIT_BUY = 1_000.0   # base currency: smaller "buy now" parts of a split buy aren't worth a ticket


def split_awaiting(trades, accounts, trade_cost: float = 0.0) -> list[tuple]:
    """[(trade, awaiting)]: which buys can be placed now and which wait for redemption proceeds.

    An account's `awaiting` cash (AccountIn) is in its cash for the solve but not there yet.
    What's there now – cash, plus what the plan sells in that account – pays for whole buys
    first, biggest first, so as few as possible are split. If cash is still left, the
    biggest waiting buy is split into the part it pays for (whole units, when that's at least
    MIN_SPLIT_BUY) and the part that waits. Accounts with nothing awaiting are left as they are."""
    waiting_in = {a.id: a for a in accounts if a.awaiting > 0.005}
    if not waiting_in:
        return [(t, False) for t in trades]
    now_cash = {a_id: a.cash - a.awaiting for a_id, a in waiting_in.items()}
    for t in trades:
        if t.account_id in now_cash and t.action == "SELL":
            now_cash[t.account_id] += t.amount_base - trade_cost
    out, waiting = [], []
    for t in sorted(trades, key=lambda t: -t.amount_base):
        if t.account_id not in now_cash or t.action != "BUY":
            out.append((t, False))
        elif t.amount_base + trade_cost <= now_cash[t.account_id] + 0.01:
            now_cash[t.account_id] -= t.amount_base + trade_cost
            out.append((t, False))
        else:
            waiting.append(t)
    for t in waiting:
        left = now_cash[t.account_id]
        unit = t.amount_base / t.quantity if t.quantity else 0.0
        units_now = math.floor((left - trade_cost) / unit + 1e-9) if unit > 0 and left > trade_cost else 0
        units_now = min(units_now, math.floor(t.quantity))
        if units_now > 0 and units_now * unit >= MIN_SPLIT_BUY:
            out.append((replace(t, quantity=units_now, amount_base=units_now * unit, is_final=False), False))
            rest = t.quantity - units_now
            out.append((replace(t, quantity=rest, amount_base=rest * unit), True))
            now_cash[t.account_id] = left - units_now * unit - trade_cost
        else:
            out.append((t, True))
    return out


def _to_transactions(portfolio, result, problem=None) -> list:
    acc_names = {a.id: a.name for a in Account.query.filter_by(portfolio_id=portfolio.id).all()}
    pairs = (split_awaiting(result.trades, problem.accounts, problem.trade_cost) if problem is not None
             else [(t, False) for t in result.trades])
    buy_volume = {}
    for t, _ in pairs:
        if t.action == "BUY":
            buy_volume[t.account_id] = buy_volume.get(t.account_id, 0.0) + t.amount_base
    # Accounts with the biggest buys first; within an account, sells before buys. Buys waiting
    # for redemption proceeds come after everything that can be placed now.
    ordered = sorted(pairs, key=lambda p: (
        p[1], -buy_volume.get(p[0].account_id, 0.0), acc_names.get(p[0].account_id, ""),
        0 if p[0].action == "SELL" else 1, -p[0].amount_base))
    txns = []
    for n, (t, waiting) in enumerate(ordered, 1):
        txns.append(RebalanceTransaction(
            user_id=portfolio.user_id, portfolio_id=portfolio.id,
            account_id=t.account_id, security_id=t.security_id,
            action=t.action, quantity=t.quantity, price=t.price_native,
            amount=round(t.quantity * t.price_native, 2), currency=t.currency,
            execution_order=n, is_final_trade=t.is_final,
            realized_gain=t.realized_gain, requires_user_selection=False,
            awaiting_redemption=waiting,
        ))
    return txns


def redemption_options(portfolio, result, problem, exchange_rates) -> list:
    """Turn per-class redemption amounts into concrete holdings to redeem from.
    Registered accounts first (no tax on redemption), then single-class holdings before
    hybrids (which would shrink other classes too), then the taxable lots with the smallest
    gain per dollar; within that, larger holdings first.

    result.redemptions[k] is what to redeem from holdings entirely in class k. A hybrid only
    w in k lowers k's share by less per $ – (w - t)/(1 - t) as much, t being the target –
    so more of it is needed, and not at all when w ≤ t. Units already suggested for one
    class are counted toward the next."""
    base = portfolio.base_currency or "CAD"
    pending = {}
    for r in PendingRedemption.query.filter_by(portfolio_id=portfolio.id, status="pending").all():
        pending[(r.account_id, r.security_id)] = pending.get((r.account_id, r.security_id), 0.0) + r.quantity
    def weight(sec, k):
        """Share of *sec* in class – or group – *k*."""
        return sum(w for c, w in sec.class_weights.items() if problem.group_of.get(c, c) == k)

    out = []
    taken: dict[tuple[int, int], float] = {}                    # units suggested so far
    for k, amount in result.redemptions.items():
        t = problem.targets[k] / 100

        def effect(sec):
            """How far $1 redeemed from it goes toward *amount*."""
            return 1.0 if t >= 1 else (weight(sec, k) - t) / (1 - t)

        holdings, left = [], amount
        for acc in Account.query.filter_by(portfolio_id=portfolio.id).all():
            for h in acc.holdings:
                sec = h.security
                if not weight(sec, k) or not sec.is_illiquid:
                    continue
                price = sec.last_price or h.price
                already = taken.get((acc.id, sec.id), 0.0)
                avail = h.quantity - pending.get((acc.id, sec.id), 0.0) - already
                if not price:
                    continue
                price_b = convert_to_base(price, sec.currency, base, exchange_rates)
                left -= already * price_b * effect(sec)
                if avail <= 1e-9 or effect(sec) <= 1e-6:
                    continue
                gain_frac = 0.0
                if not acc.is_registered:
                    gain_frac = 1.0 if h.book_value is None else max(0.0, 1 - h.book_value / (h.quantity * price))
                holdings.append(dict(account_id=acc.id, account=acc.name, security_id=sec.id, ticker=sec.ticker,
                                     available=round(avail, 4), price=price, currency=sec.currency,
                                     price_base=price_b, registered=bool(acc.is_registered), gain_frac=gain_frac,
                                     hybrid=sec.is_hybrid, effect=effect(sec)))
        holdings.sort(key=lambda o: (not o["registered"], o["hybrid"], o["gain_frac"],
                                     -o["available"] * o["price_base"]))
        total = 0.0
        for o in holdings:
            units = min(o["available"], left / (o["price_base"] * o["effect"])) if left > 1 else 0.0
            o["suggested_units"] = round(units, 4)
            o["suggested_value"] = round(units * o["price"], 2)
            left -= units * o["price_base"] * o["effect"]
            total += units * o["price_base"]
            key = (o["account_id"], o["security_id"])
            taken[key] = taken.get(key, 0.0) + units
        picked = [o for o in holdings if o["suggested_units"] > 0]
        if picked or left > 1:                                  # else: covered by units suggested above
            out.append({"asset_class": problem.class_names[k],
                        "amount": round(total if any(o["hybrid"] for o in picked) else amount, 2),
                        "holdings": picked})
    return out


def generate_plan(portfolio, taxable_override: str | None = None, loss_switch: bool = False,
                  trim: bool = False) -> tuple[list, dict]:
    """Solve, persist the plan, and return (transactions, summary).

    trim: the user accepted the offer to trim group member classes past their maximum
    (summary["trim_offer"]): they're sold down in registered accounts and rebought in the group.

    loss_switch: the user accepted the loss-switch offer – phased-out taxable holdings at
    a loss of at least Portfolio.loss_switch_min_pct are sold now and replaced. Without
    it, any such holdings are only offered (summary["loss_switch_offer"])."""
    mode = taxable_override or portfolio.taxable_sell_mode or "ask"
    if mode not in TAXABLE_MODES:
        mode = "ask"
    fx = get_exchange_rates(portfolio)

    problem, notes = build_problem(portfolio, fx, allow_taxable_sells=(mode == "allow"))
    if not problem.targets:
        raise ValueError("No targets defined – set asset-class targets first.")
    if problem.groups and abs(total_target(portfolio) - 100) > 0.01:
        raise ValueError(f"Targets add up to {total_target(portfolio):g}% (groups included) – they need to total 100%.")
    min_pct = portfolio.loss_switch_min_pct if portfolio.loss_switch_min_pct is not None else 20.0
    candidates = loss_switch_candidates(problem, min_pct)
    switch_set = {(c["account_id"], c["security_id"]) for c in candidates}
    if loss_switch and switch_set:
        problem = replace(problem, loss_switch=switch_set)
    if trim:
        problem = replace(problem, trim_over_max=True)
    problem, w_notes = _withdrawal_rules(portfolio, problem)
    notes += w_notes
    result = solve(problem)
    summary = _summarise(result, problem)
    summary["review"] = _review_items(portfolio, result, problem)
    summary["override_warnings"] = _override_warnings(portfolio, result, problem)
    over_max = [{"name": d["name"], "before": round(d["before"], 2), "max": d["max"]}
                for split in result.group_split.values() for d in split if d["before"] > d["max"] + 0.01]
    if trim:
        summary["trim_accepted"] = over_max or True
    elif over_max:
        summary["trim_offer"] = over_max
    summary["mode"] = mode
    summary["notes"] = notes + summary["notes"]
    items = [{k: (round(v, 2) if isinstance(v, float) else v) for k, v in c.items()
              if k in ("account", "ticker", "replacement", "value", "loss", "loss_pct")} for c in candidates]
    if loss_switch and switch_set:
        summary["loss_switch"] = items
    elif candidates:
        alt = solve(replace(problem, loss_switch=switch_set))
        summary["loss_switch_offer"] = {
            "items": items, "min_pct": min_pct,
            "loss": round(sum(c["loss"] for c in candidates), 2),
            "extra_trades": max(len(alt.trades) - len(result.trades), 0),
        }
    summary["redemptions"] = redemption_options(portfolio, result, problem, fx)

    # Ask mode: would allowing taxable sells fix what's left?
    if mode == "ask" and result.out_of_band:
        alt_problem, _ = build_problem(portfolio, fx, allow_taxable_sells=True)
        if loss_switch and switch_set:
            alt_problem = replace(alt_problem, loss_switch=switch_set)
        alt = solve(alt_problem)
        if alt.taxable_sells and (len(alt.out_of_band) < len(result.out_of_band)
                                  or alt.max_out_of_band < result.max_out_of_band - 0.05):
            summary["offer"] = {
                "fixes": [problem.class_names[k] for k in result.out_of_band if k not in alt.out_of_band],
                "still_out": [problem.class_names[k] for k in alt.out_of_band],
                "taxable_sells": alt.taxable_sells,
                "realized_gain": round(alt.realized_gain, 2),
                "trades": len(alt.trades),
            }

    # Taxable sells in play (allowed, or offered): flag managed positions whose ACB is stale.
    if mode == "allow" or "offer" in summary:
        summary["notes"] += _managed_book_value_notes(portfolio)

    txns = _to_transactions(portfolio, result, problem)
    summary["awaiting_trades"] = sum(1 for t in txns if t.awaiting_redemption)
    RebalanceTransaction.query.filter_by(portfolio_id=portfolio.id, executed=False).delete()
    for t in txns:
        db.session.add(t)
    db.session.commit()

    log.info("Rebalance plan (portfolio %s): mode=%s trades=%d taxable_sells=%d gain=%.2f out_of_band=%s status=%s",
             portfolio.id, mode, len(txns), result.taxable_sells, result.realized_gain,
             [problem.class_names[k] for k in result.out_of_band], result.status)
    return txns, summary


#: Extra cost per $ of equities sold for a withdrawal while they're below target: well above
#: taxes and tickets, so short-term (T2) holdings go first, but less than drift outside a band.
EQUITY_WITHDRAWAL_PENALTY = 0.05
#: … and per $ of broad (T3) bonds when equities can't be sold: short-term (T2) goes first.
T3_WITHDRAWAL_PENALTY = 0.01


def _withdrawal_rules(portfolio, problem):
    """Spending tiers, rule 14: where a planned withdrawal comes from inside its account.
    Equities (every class outside the short-term tier's group) at or above target: as usual.
    Below target: short-term (T2) holdings there are sold first. More than the floor
    (Portfolio.equity_floor_pct, relative to target) below: equities aren't sold for it."""
    from services.spending import planned_withdrawal, t2_group
    w = planned_withdrawal(portfolio)
    if not w:
        return problem, []
    g, tagged, _ = t2_group(portfolio)
    if g is None:
        return problem, []
    stand_in = -g.id
    equity = {k for k in problem.targets if k != stand_in}
    eq_target = sum(problem.targets[k] for k in equity)
    if eq_target <= 0:
        return problem, []
    price = {s.id: s.price for s in problem.securities}
    secs = {s.id: s for s in problem.securities}
    t2 = {s.id for s in tagged}
    total = sum(a.cash for a in problem.accounts)
    eq_value = 0.0
    for pos in problem.positions:
        v = pos.quantity * price.get(pos.security_id, 0.0)
        total += v
        sec = secs.get(pos.security_id)
        if sec is not None:
            eq_value += v * sum(wt for k, wt in sec.exposure.items() if k in equity)
    eq_pct = eq_value / total * 100 if total > 0 else 0.0
    if eq_pct >= eq_target - 1e-9:
        return problem, []
    a_id = w["account_id"]
    floor = portfolio.equity_floor_pct if portfolio.equity_floor_pct is not None else 10.0
    here = {pos.security_id for pos in problem.positions if pos.account_id == a_id and pos.quantity > 0}
    eq_here = {s_id for s_id in here if s_id not in t2 and any(k in equity for k in secs[s_id].exposure)}
    t2_here = here & t2
    name = next((a.name for a in problem.accounts if a.id == a_id), "the account")
    hard = eq_pct < eq_target * (1 - floor / 100)
    bonds_here = {s_id for s_id in here if s_id not in eq_here}          # T2 and T3 (the group's)
    if hard:
        cash = next((a.cash for a in problem.accounts if a.id == a_id), 0.0)
        room = cash + sum(pos.quantity * price.get(pos.security_id, 0.0) for pos in problem.positions
                          if pos.account_id == a_id and pos.security_id in bonds_here)
        if room < -1:                     # can't be raised without equities: say so, plan as usual
            return problem, [f"Withdrawal: equities are more than {floor:g}% below target, but {name} doesn't hold "
                             "enough cash and bonds to raise it, so equities may be sold. Pick another account, "
                             "or a smaller amount, to avoid that."]
    notes = [f"Withdrawal: equities are {eq_pct:.1f}% against a {eq_target:g}% target, so "
             + (f"more than {floor:g}% below it – no equities are sold for it" if hard
                else "short-term (T2) holdings are sold for it before equities")
             + f" ({', '.join(sorted(secs[s].ticker for s in t2_here))} in {name})."]
    if not t2_here:
        notes = [f"Withdrawal: equities are {eq_pct:.1f}% against a {eq_target:g}% target, but {name} holds no "
                 "short-term (T2) security, so the plan raises it there as usual"
                 + (f" – which may sell equities more than {floor:g}% below target. Pick an account that holds T2 "
                    "to avoid that." if hard else ".")]
        return problem, notes
    return replace(problem,
                   sell_anyway=problem.sell_anyway | {(a_id, s) for s in (bonds_here if hard else t2_here)},
                   no_sell=problem.no_sell | ({(a_id, s) for s in eq_here} if hard else set()),
                   sell_penalty={**problem.sell_penalty,
                                 **({(a_id, s): T3_WITHDRAWAL_PENALTY for s in bonds_here - t2_here} if hard
                                    else {(a_id, s): EQUITY_WITHDRAWAL_PENALTY for s in eq_here})}), notes


def _review_items(portfolio, result, problem) -> list[dict]:
    """The group buys to confirm on the Rebalance page, with the reason for each and the
    other securities the group could buy instead."""
    accounts = {a.id: a for a in Account.query.filter_by(portfolio_id=portfolio.id).all()}
    secs = {s.id: s for s in Security.query.filter_by(portfolio_id=portfolio.id).all()}
    from services.groups import groups_of
    member_secs = {}
    for g in groups_of(portfolio):
        ids = {m.asset_class_id for m in g.members}
        member_secs[g.id] = sorted(((s.id, s.ticker) for s in secs.values()
                                    if not s.is_hybrid and s.asset_class_id in ids and s.buy_status != BUY_CLOSED),
                                   key=lambda x: x[1])
    overridden = {(o.account_id, o.group_id, o.security_id)
                  for o in PlanOverride.query.filter_by(portfolio_id=portfolio.id)}
    out = []
    for b in result.group_buys:
        a, sec = accounts.get(b["account_id"]), secs.get(b["security_id"])
        if a is None or sec is None:
            continue
        reason = b["reason"]
        if (a.id, b["group_id"], sec.id) in overridden and "override" not in reason:
            reason = "your override"
        out.append(dict(account_id=a.id, account=a.name, security_id=sec.id, ticker=sec.ticker,
                        amount=round(b["amount"], 2), group=b["group"], group_id=b["group_id"], reason=reason,
                        choices=member_secs.get(b["group_id"], [])))
    return out


def _override_warnings(portfolio, result, problem) -> list[str]:
    """Limits an override breaks: a class maximum, a security maximum, a per-account limit,
    not being on the buying order – and an amount that didn't fit the account's cash."""
    overrides = PlanOverride.query.filter_by(portfolio_id=portfolio.id).all()
    if not overrides:
        return []
    from services.groups import account_type_key, buying_orders
    orders = buying_orders(portfolio)
    total = result.total_value or 1.0
    held, bought = {}, {}
    for pos in problem.positions:
        held[pos.security_id] = held.get(pos.security_id, 0.0) + pos.quantity
    price = {s.id: s.price for s in problem.securities}
    after = {s_id: q * price.get(s_id, 0.0) for s_id, q in held.items()}
    for t in result.trades:
        sign = 1 if t.action == "BUY" else -1
        after[t.security_id] = after.get(t.security_id, 0.0) + sign * t.amount_base
        if t.action == "BUY":
            bought[(t.account_id, t.security_id)] = bought.get((t.account_id, t.security_id), 0.0) + t.amount_base
    base = portfolio.base_currency or "CAD"
    out = []
    for ov in overrides:
        sec, acc = ov.security, ov.account
        if sec is None or acc is None or ov.group is None:
            continue
        what = f"Override in {acc.name} ({sec.ticker})"
        owner, order = orders.get(sec.asset_class_id, (None, {}))
        if sec not in order.get(account_type_key(acc), []):
            out.append(f"{what}: {sec.ticker} isn't on {ov.group.name}'s buying order for "
                       f"{account_type_key(acc)} accounts.")
        if sec.portfolio_cap_pct is not None and after.get(sec.id, 0.0) / total * 100 > sec.portfolio_cap_pct + 0.01:
            out.append(f"{what}: {sec.ticker} would be {after[sec.id] / total * 100:.1f}% of the portfolio, over its "
                       f"{sec.portfolio_cap_pct:g}% maximum.")
        for split in result.group_split.values():
            for d in split:
                m = next((m for m in ov.group.members if m.asset_class.name == d["name"]), None)
                if m is not None and m.asset_class_id == sec.asset_class_id and d["after"] > d["max"] + 0.01:
                    out.append(f"{what}: {d['name']} would be {d['after']:.1f}% of the portfolio, over its "
                               f"{d['max']:g}% maximum.")
        lim = problem.holding_limits.get((acc.id, sec.id))
        got = bought.get((acc.id, sec.id), 0.0)
        if lim is not None and got > lim.room + 1:
            out.append(f"{what}: {fmt_money(got, base, base, 0)} is more than the "
                       f"{fmt_money(lim.room, base, base, 0)} left under its per-account limit.")
        if ov.amount is not None and got < ov.amount - max(price.get(sec.id, 0.0), ov.amount * 0.02):
            out.append(f"{what}: only {fmt_money(got, base, base, 0)} of the {fmt_money(ov.amount, base, base, 0)} "
                       "could be bought with the cash there.")
    return out


def generate_rebalance_transactions(portfolio, taxable_override: str | None = None) -> list:
    """Backwards-compatible entry point."""
    return generate_plan(portfolio, taxable_override)[0]


def dry_run(portfolio, exchange_rates) -> dict:
    """The plan the current (possibly unsaved) settings would give, without saving anything:
    the strategy advisor's what-if. Same rules as generate_plan, minus the offers. Pass the
    exchange rates in: fetching them may commit, which must not happen inside the caller's
    savepoint. Raises ValueError like generate_plan when targets don't add up."""
    mode = portfolio.taxable_sell_mode or "ask"
    if mode not in TAXABLE_MODES:
        mode = "ask"
    problem, _ = build_problem(portfolio, exchange_rates, allow_taxable_sells=(mode == "allow"))
    if not problem.targets:
        raise ValueError("No targets defined.")
    if problem.groups and abs(total_target(portfolio) - 100) > 0.01:
        raise ValueError(f"Targets add up to {total_target(portfolio):g}% – they need to total 100%.")
    problem, _ = _withdrawal_rules(portfolio, problem)
    result = solve(problem)
    out = _summarise(result, problem)
    out["out_of_band_names"] = [problem.class_names[k] for k in result.out_of_band]
    out["mode"] = mode
    return out
