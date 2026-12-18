"""Change log for settings (strategy advisor, Phase 0).

Every POST takes a snapshot of the active portfolio's settings before the view runs and
another after it; the differences are stored as SettingChange rows. So every settings form
is covered without touching each route, and the strategy advisor (Phase 1) will record its
applied proposals the same way, with source='advisor'.

A snapshot maps a stable key to {label, shown, raw, spec}: `shown` is what the history page
displays, `spec` says how to put the old value back (None = can't be reverted from the log,
e.g. a buying order, which is a list).
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

log = logging.getLogger(__name__)

# Portfolio columns that are settings: (field, label, kind). Plan state, notices and the
# pending withdrawal are left out on purpose.
PORTFOLIO_FIELDS = [
    ('base_currency', 'Base currency', 'text'),
    ('balanced_threshold', 'Balanced band (points)', 'num'),
    ('precision_rebalancing', 'Fractional final buy', 'bool'),
    ('trade_cost', 'Trading cost per trade', 'money'),
    ('taxable_sell_mode', 'Selling in non-registered accounts', 'text'),
    ('allow_loss_sells', 'Sell non-registered holdings at a loss without asking', 'bool'),
    ('loss_switch_min_pct', 'Loss switch threshold (%)', 'num'),
    ('manual_price_max_days', 'Check typed prices older than (days)', 'num'),
    ('fx_fee_tiers', 'Currency conversion fee', 'text'),
    ('sl_link_portfolio_id', 'Superficial-loss link', 'portfolio'),
    ('spending_need', 'Yearly spending need', 'money'),
    ('spending_as_of', 'Spending need as of', 'date'),
    ('spending_index_pct', 'Spending indexed by (%)', 'num'),
    ('retirement_date', 'Withdrawals start', 'date'),
    ('tiers_lead_years', 'Build T2 years before', 'num'),
    ('external_cash_years', 'T1 external cash (years)', 'num'),
    ('short_term_years', 'T2 short-term (years)', 'num'),
    ('withdrawal_account_id', 'Default account for withdrawals', 'account'),
    ('equity_floor_pct', 'Equity floor for withdrawals (%)', 'num'),
    ('birth_year', 'Birth year', 'num'),
    ('province', 'Province', 'text'),
    ('employment_income', 'Employment income', 'money'),
    ('pension_income', 'Workplace pension', 'money'),
    ('cpp_start_age', 'CPP start age', 'num'),
    ('cpp_income', 'CPP a year', 'money'),
    ('oas_start_age', 'OAS start age', 'num'),
    ('household_portfolio_id', "Spouse's portfolio", 'portfolio'),
]

SECURITY_FIELDS = [
    ('asset_class_id', 'asset class', 'class'),
    ('buy_status', 'buying', 'text'),
    ('account_limit', 'maximum per account', 'money'),
    ('portfolio_cap_pct', 'maximum share of portfolio (%)', 'num'),
    ('short_term', 'short-term (T2)', 'bool'),
    ('is_illiquid', 'illiquid', 'bool'),
    ('is_managed', 'provider-managed', 'bool'),
    ('replaced_by_id', 'replaced by', 'security'),
    ('phase_out_auto', 'replacement by account preferences', 'bool'),
    ('migration_sl_link', 'treat as identical (superficial loss)', 'bool'),
]

TAX_YEAR_FIELDS = [
    ('other_income', 'income apart from capital gains', 'money'),
    ('outside_gains', 'gains realised outside the app', 'money'),
    ('loss_carryforward', 'net capital losses carried forward', 'money'),
    ('rrsp_room', 'RRSP room', 'money'),
    ('tfsa_room', 'TFSA room', 'money'),
]

# Models a logged change may be reverted on, and how to find the portfolio that owns a row.
REVERTIBLE = {'Portfolio', 'Target', 'AllocationGroup', 'AllocationGroupMember', 'Security', 'TaxYear'}


def _shown(value, kind, names) -> str:
    if value is None or value == '':
        return '—'
    if kind == 'bool':
        return 'on' if value else 'off'
    if kind == 'money':
        return f'${value:,.0f}' if abs(value) >= 100 else f'${value:,.2f}'
    if kind == 'num':
        return f'{value:g}'
    if kind == 'date':
        return value.isoformat()
    if kind in ('portfolio', 'account', 'class', 'security'):
        return names.get((kind, value), f'#{value}')
    return str(value)


def _raw(value):
    if hasattr(value, 'isoformat'):
        return {'date': value.isoformat()}
    return value


def _names(P) -> dict:
    from models import Portfolio
    n = {('portfolio', p.id): p.name for p in Portfolio.query.filter_by(user_id=P.user_id)}
    n.update({('account', a.id): a.name for a in P.accounts})
    n.update({('class', c.id): c.name for c in P.asset_classes})
    n.update({('security', s.id): s.ticker for s in P.securities})
    return n


def snapshot(P) -> dict:
    """The portfolio's settings as {key: {label, shown, raw, spec}}."""
    names = _names(P)
    out = {}

    def put(key, label, value, kind, model=None, row_id=None, field=None):
        spec = dict(model=model, id=row_id, field=field) if model else None
        out[key] = dict(label=label, shown=_shown(value, kind, names), raw=_raw(value), spec=spec)

    for f, label, kind in PORTFOLIO_FIELDS:
        put(f'p.{f}', label, getattr(P, f, None), kind, 'Portfolio', P.id, f)
    for t in P.targets:
        put(f't.{t.asset_class_id}', f'Target · {names.get(("class", t.asset_class_id), "?")} (%)',
            t.target_percentage, 'num', 'Target', t.id, 'target_percentage')
    for g in P.allocation_groups:
        put(f'g.{g.id}.target', f'Group {g.name} · target (%)', g.target_percentage, 'num',
            'AllocationGroup', g.id, 'target_percentage')
        for m in g.members:
            cname = names.get(('class', m.asset_class_id), '?')
            put(f'g.{g.id}.m.{m.asset_class_id}.min', f'Group {g.name} · {cname} minimum (%)',
                m.min_percentage, 'num', 'AllocationGroupMember', m.id, 'min_percentage')
            put(f'g.{g.id}.m.{m.asset_class_id}.max', f'Group {g.name} · {cname} maximum (%)',
                m.max_percentage, 'num', 'AllocationGroupMember', m.id, 'max_percentage')
        orders = {}
        for pref in g.preferences:
            orders.setdefault(pref.account_type, []).append((pref.rank, names.get(('security', pref.security_id), '?')))
        for typ, rows in orders.items():
            put(f'g.{g.id}.order.{typ}', f'Group {g.name} · buying order · {typ}',
                ', '.join(t for _, t in sorted(rows)), 'text')
    for c in P.asset_classes:
        orders = {}
        for pref in c.buying_order:
            orders.setdefault(pref.account_type, []).append((pref.rank, names.get(('security', pref.security_id), '?')))
        for typ, rows in orders.items():
            put(f'c.{c.id}.order.{typ}', f'Buying order · {c.name} · {typ}',
                ', '.join(t for _, t in sorted(rows)), 'text')
    for s in P.securities:
        for f, label, kind in SECURITY_FIELDS:
            put(f's.{s.id}.{f}', f'{s.ticker} · {label}', getattr(s, f, None), kind, 'Security', s.id, f)
    for ty in getattr(P, 'tax_years', []) or []:
        for f, label, kind in TAX_YEAR_FIELDS:
            put(f'y.{ty.year}.{f}', f'Tax {ty.year} · {label}', getattr(ty, f, None), kind, 'TaxYear', ty.id, f)
    return out


def diff(before: dict, after: dict) -> list[dict]:
    """Changed settings, in a stable order. A setting that appears or disappears (a new
    security, a deleted group) is listed with '—' on the missing side, only when it has a
    value; it can't be reverted from the log."""
    rows = []
    for key in sorted(set(before) | set(after)):
        b, a = before.get(key), after.get(key)
        old = b['shown'] if b else '—'
        new = a['shown'] if a else '—'
        if old == new:
            continue
        spec = None
        if b and a and b['spec']:
            spec = dict(b['spec'], value=b['raw'])
        rows.append(dict(setting=(a or b)['label'], old=old, new=new, revert=spec))
    return rows


def record(P, before: dict, after: dict, source: str = 'form', note: str | None = None) -> int:
    """Store the differences as SettingChange rows (no commit). Returns how many."""
    from extensions import db
    from models import SettingChange
    rows = diff(before, after)
    now = datetime.utcnow()
    for r in rows:
        db.session.add(SettingChange(portfolio_id=P.id, changed_at=now, setting=r['setting'][:200],
                                     old_value=r['old'], new_value=r['new'], source=source, note=note,
                                     revert=json.dumps(r['revert']) if r['revert'] else None))
    return len(rows)


def _owner_id(obj) -> int | None:
    name = type(obj).__name__
    if name == 'Portfolio':
        return obj.id
    if name == 'AllocationGroupMember':
        return obj.group.portfolio_id if obj.group else None
    return getattr(obj, 'portfolio_id', None)


def revert(P, change) -> str | None:
    """Put a logged change's old value back. Returns an error message, or None when done
    (the caller commits; the revert itself is logged by the POST snapshot, as source 'revert')."""
    import models
    from extensions import db
    if change.portfolio_id != P.id or not change.revert:
        return "That change can't be reverted."
    if change.reverted_at is not None:
        return 'That change was already reverted.'
    spec = json.loads(change.revert)
    if spec.get('model') not in REVERTIBLE:
        return "That change can't be reverted."
    obj = db.session.get(getattr(models, spec['model']), spec['id'])
    if obj is None or _owner_id(obj) != P.id:
        return 'What that change applied to no longer exists.'
    value = spec.get('value')
    if isinstance(value, dict) and 'date' in value:
        value = datetime.strptime(value['date'], '%Y-%m-%d').date()
    if spec['field'] in ('target_percentage', 'min_percentage', 'max_percentage') and value is None:
        return "That change can't be reverted."
    setattr(obj, spec['field'], value)
    change.reverted_at = datetime.utcnow()
    return None
