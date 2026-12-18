"""Spending tiers: what the portfolio sets aside for spending once you draw on it.

- T1, external cash: years of spending to keep outside the portfolio. The app has no view of
  that money, so it only shows the target amount; when withdrawals have started, the
  Rebalance page asks whether to withdraw from the portfolio to top it up.
- T2, short-term: an asset class in a group (e.g. Bonds) with a minimum in years of spending
  (AllocationGroupMember.min_years). Once tiers are active, a shortfall beyond the balanced
  band is fixed like any other drift outside it.
- T3, broad: the rest of the group, as before.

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


def member_floors(portfolio, group, on: date | None = None) -> dict:
    """{asset_class_id: minimum in base currency} for the group's members with a minimum in
    years, while tiers are active."""
    if not tiers_active(portfolio, on):
        return {}
    need = indexed_need(portfolio, on)
    return {m.asset_class_id: m.min_years * need for m in group.members if m.min_years}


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
    groups = []
    for g in sorted(portfolio.allocation_groups, key=lambda g: g.name):
        for m in g.members:
            if m.min_years:
                groups.append({'group': g.name, 'name': m.asset_class.name, 'years': m.min_years,
                               'amount': m.min_years * need})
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
        'floors': groups,
        'withdrawal': planned_withdrawal(portfolio),
    }
