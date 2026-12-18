"""Spending tiers: what the portfolio sets aside for spending once you draw on it.

- T1, external cash: years of spending to keep outside the portfolio. The app has no view of
  that money, so it only shows the target amount; when withdrawals have started, the
  Rebalance page asks whether to withdraw from the portfolio to top it up.
- T2, short-term: securities tagged Short-term (Securities page), all in one group (e.g.
  Bonds), with a minimum of Portfolio.short_term_years of spending. Once tiers are active, a
  shortfall beyond the balanced band is fixed like any other drift outside it.
- T3, broad: the rest of that group, as before.

Spending is entered as a yearly amount as of a date and indexed from then on.
"""
from __future__ import annotations

import json
from datetime import date


def indexed_need(portfolio, on: date | None = None) -> float | None:
    """The yearly spending need on *on* (default today), indexed from its as-of date."""
    need = portfolio.spending_need
    if not need or need <= 0:
        return None
    on = on or date.today()
    start = portfolio.spending_as_of or on
    years = max((on - start).days / 365.25, 0.0)
    rate = (portfolio.spending_index_pct or 0.0) / 100
    return need * (1 + rate) ** years


def tiers_start(portfolio) -> date | None:
    """When short-term minimums in years start to apply: the retirement date less the lead
    time, or right away with no retirement date."""
    if not indexed_need(portfolio):
        return None
    r = portfolio.retirement_date
    if r is None:
        return date.min
    lead = portfolio.tiers_lead_years or 0.0
    days = int(round(lead * 365.25))
    try:
        return date.fromordinal(max(r.toordinal() - days, 1))
    except ValueError:
        return date.min


def tiers_active(portfolio, on: date | None = None) -> bool:
    start = tiers_start(portfolio)
    return start is not None and (on or date.today()) >= start


def withdrawals_started(portfolio, on: date | None = None) -> bool:
    """From the retirement date on (with no date set: whenever tiers are active)."""
    if not indexed_need(portfolio):
        return False
    r = portfolio.retirement_date
    return r is None or (on or date.today()) >= r


def external_cash_target(portfolio, on: date | None = None) -> float | None:
    need = indexed_need(portfolio, on)
    years = portfolio.external_cash_years
    return need * years if need and years else None


def short_term_securities(portfolio) -> list:
    from models import Security
    return Security.query.filter_by(portfolio_id=portfolio.id, short_term=True).order_by(Security.ticker).all()


def t2_group(portfolio):
    """(group, [tagged securities], [problems]) – the group the short-term securities are in."""
    from services.groups import groups_of
    secs = short_term_securities(portfolio)
    if not secs:
        return None, [], []
    where = {}
    for g in groups_of(portfolio):
        ids = {m.asset_class_id for m in g.members}
        for s in secs:
            if s.asset_class_id in ids and not s.is_hybrid:
                where.setdefault(g.id, (g, []))[1].append(s)
    problems = []
    outside = [s.ticker for s in secs if not any(s in v[1] for v in where.values())]
    if outside:
        problems.append(f"{', '.join(outside)} {'are' if len(outside) > 1 else 'is'} tagged short-term but not in an "
                        "asset class group, so not counted: put the class in a group (e.g. Bonds).")
    if len(where) > 1:
        problems.append("Short-term securities are in more than one group: only "
                        f"{max(where.values(), key=lambda v: len(v[1]))[0].name} is used.")
    if not where:
        return None, [], problems
    g, tagged = max(where.values(), key=lambda v: len(v[1]))
    listed = {p.security_id for p in g.preferences}
    if not listed & {s.id for s in tagged}:
        problems.append(f"No short-term security is on {g.name}'s buying order, so the plan can't buy one: add one "
                        "for at least one account type (Settings, Asset class groups).")
    return g, tagged, problems


def t2_minimum(portfolio, on: date | None = None) -> float | None:
    need = indexed_need(portfolio, on)
    years = portfolio.short_term_years
    return need * years if need and years else None


def group_tier(portfolio, group, on: date | None = None):
    """(frozenset of security ids, minimum $) for the optimizer, if this is the T2 group and
    tiers are active."""
    if not tiers_active(portfolio, on):
        return None
    amount = t2_minimum(portfolio, on)
    g, tagged, _ = t2_group(portfolio)
    if not amount or g is None or g.id != group.id:
        return None
    return frozenset(s.id for s in tagged), amount


def planned_withdrawal(portfolio) -> dict | None:
    """{"account_id": int, "amount": float (base currency)} or None."""
    try:
        w = json.loads(portfolio.planned_withdrawal) if portfolio.planned_withdrawal else None
    except (ValueError, TypeError):
        return None
    if not isinstance(w, dict) or not w.get('account_id') or not w.get('amount'):
        return None
    return {'account_id': int(w['account_id']), 'amount': float(w['amount'])}


def summary(portfolio, on: date | None = None) -> dict | None:
    """What the Settings and Rebalance pages show, or None when no spending need is set."""
    need = indexed_need(portfolio, on)
    if need is None:
        return None
    g, tagged, problems = t2_group(portfolio)
    return {
        'need': need,
        'as_of': portfolio.spending_as_of,
        'index_pct': portfolio.spending_index_pct or 0.0,
        'retirement_date': portfolio.retirement_date,
        'active': tiers_active(portfolio, on),
        'starts': tiers_start(portfolio),
        'withdrawals': withdrawals_started(portfolio, on),
        'external_years': portfolio.external_cash_years,
        'external_target': external_cash_target(portfolio, on),
        't2_years': portfolio.short_term_years,
        't2_minimum': t2_minimum(portfolio, on),
        't2_group': g.name if g else None,
        't2_tickers': [s.ticker for s in tagged],
        'problems': problems,
        'withdrawal': planned_withdrawal(portfolio),
        'default_account_id': portfolio.withdrawal_account_id,
        'equity_floor_pct': portfolio.equity_floor_pct if portfolio.equity_floor_pct is not None else 10.0,
        **_history(portfolio, on),
    }


def _history(portfolio, on=None) -> dict:
    """Withdrawals recorded so far: the last one, and whether a year has passed since."""
    from models import Withdrawal
    on = on or date.today()
    rows = Withdrawal.query.filter_by(portfolio_id=portfolio.id).order_by(Withdrawal.date.desc(), Withdrawal.id.desc()).all()
    last = rows[0] if rows else None
    year_ago = [r for r in rows if (on - r.date).days < 365]
    return {
        'last_withdrawal': {'date': last.date, 'amount': last.amount,
                            'account': last.account.name if last.account else None} if last else None,
        'withdrawn_past_year': sum(r.amount for r in year_ago),
        'withdrawal_due': last is None or (on - last.date).days >= 365,
        'history': [{'date': r.date, 'amount': r.amount, 'account': r.account.name if r.account else '—'}
                    for r in rows[:10]],
    }
