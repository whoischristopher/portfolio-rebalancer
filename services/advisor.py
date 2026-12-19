"""Strategy advisor, Phase 1: review by export and import.

1. snapshot()   – the household's portfolios as JSON, identity stripped, amounts rounded.
2. prompt()     – instructions + allowed changes + answer format + snapshot, to paste into a
                  Claude chat (the default flow runs under the user's own Claude plan).
3. parse()      – pull the JSON block out of Claude's answer.
4. check()      – validate each proposal strictly; a bad one is kept and shown as invalid.
5. apply()      – put proposals into the ORM objects (no commit), for a what-if inside a
                  savepoint or for real when the user applies them.

Proposals change settings only. Trades still come from the optimiser.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import date

from services import profile as tax_profile
from services.fx import convert_to_base
from services.groups import account_type_key, groups_of, grouped_class_ids, planning_rows, total_target
from services.portfolio import calculate_portfolio_allocation

MAX_TARGET_STEP = 5.0          # points a class or group target may move in one review
CONFIDENCE = ('low', 'medium', 'high')
TAXABLE_MODES = ('ask', 'never', 'allow')

# The settings a proposal may change, and what its fields mean.
SETTINGS = {
    'class_target': 'Target of an asset class that is not in a group. Fields: "class", "value" (% of portfolio).',
    'group_target': 'Target of an asset class group. Fields: "group", "value" (% of portfolio).',
    'group_range': 'Range a class may move in inside its group. Fields: "group", "class", '
                   '"value": {"min": %, "max": %}.',
    'buying_order': 'Ordered list of tickers to buy for a class or group in one account type. Fields: '
                    '"of" (class or group name), "account_type", "value": ["TICKER", ...]. Tickers must be '
                    'securities of that class or group already in the portfolio.',
    'loss_switch_min_pct': 'Loss (% of book value) at which a phased-out taxable holding is offered for a '
                           'loss switch. Fields: "value" (1-100).',
    'taxable_sell_mode': 'Selling in non-registered accounts. Fields: "value": "ask", "never" or "allow".',
    'short_term_years': 'Years of spending kept in short-term (T2) securities. Fields: "value" (0-50).',
}


def round_amount(v):
    """Rounded for export: nearest $1,000, or nearest $100 below $10,000."""
    if v is None:
        return None
    step = 1_000 if abs(v) >= 10_000 else 100
    return int(round(v / step) * step)


def household(P) -> list:
    """The active portfolio, then its linked spouse's portfolio if there is one."""
    from extensions import db
    from models import Portfolio
    out = [P]
    if P.household_portfolio_id:
        other = db.session.get(Portfolio, P.household_portfolio_id)
        if other is not None and other.user_id == P.user_id and other.id != P.id:
            out.append(other)
    return out


def _portfolio_snapshot(P, fx, app_gains) -> dict:
    base = P.base_currency or 'CAD'
    allocation, pct, total = calculate_portfolio_allocation(P, fx)
    labels, count = {}, {}
    for a in sorted(P.accounts, key=lambda a: a.id):
        typ = account_type_key(a)
        count[typ] = count.get(typ, 0) + 1
        labels[a.id] = f'{typ} {count[typ]}'
    accounts, holdings, by_type = [], [], {}
    for a in sorted(P.accounts, key=lambda a: a.id):
        cash = a.cash_in_base(base, fx)
        value = cash
        for h in a.holdings:
            s = h.security
            if s is None:
                continue
            mv = h.market_value_in_base_currency(fx)
            value += mv
            row = dict(account=labels[a.id], ticker=s.ticker, asset_class=s.asset_class_label,
                       value=round_amount(mv))
            if not a.is_registered:
                if h.book_value is not None:
                    bv = convert_to_base(h.book_value, s.currency or base, base, fx)
                    row['unrealised_gain'] = round_amount(mv - bv)
                    row['gain_pct'] = round((mv - bv) / bv * 100, 1) if bv else None
                else:
                    row['unrealised_gain'] = 'unknown (no book value)'
            holdings.append(row)
        accounts.append(dict(label=labels[a.id], type=account_type_key(a), registered=bool(a.is_registered),
                             value=round_amount(value), cash=round_amount(cash)))
        by_type[account_type_key(a)] = by_type.get(account_type_key(a), 0) + value
    rows = planning_rows(P, allocation, pct)
    targets = [dict(name=r['name'], kind='group' if r['group_id'] else 'class', target=r['target'],
                    current=round(r['current'], 1),
                    members=[dict(asset_class=m['name'], min=m['min'], max=m['max'], current=round(m['current'], 1))
                             for m in r['members']]) for r in rows]
    orders = {}
    for g in groups_of(P):
        for pref in g.preferences:
            orders.setdefault(g.name, {}).setdefault(pref.account_type, []).append(pref.security.ticker)
    grouped = grouped_class_ids(P)
    for c in P.asset_classes:
        if c.id in grouped:
            continue
        for pref in c.buying_order:
            orders.setdefault(c.name, {}).setdefault(pref.account_type, []).append(pref.security.ticker)
    securities = [dict(ticker=s.ticker, name=s.name, asset_class=s.asset_class_label,
                       currency=s.currency, buying=s.buy_status or 'open', illiquid=bool(s.is_illiquid),
                       managed=bool(s.is_managed), short_term=bool(s.short_term),
                       replaced_by=s.replaced_by.ticker if getattr(s, 'replaced_by', None) else None)
                  for s in sorted(P.securities, key=lambda s: s.ticker)]
    t = tax_profile.summary(P, app_gains) or {}
    person = dict(age=t.get('age'), province=P.province or 'ON',
                  employment_income=round_amount(P.employment_income),
                  workplace_pension=round_amount(P.pension_income), cpp_start_age=P.cpp_start_age,
                  cpp_a_year=round_amount(P.cpp_income), oas_start_age=P.oas_start_age,
                  withdrawals_start=P.retirement_date.isoformat() if P.retirement_date else None)
    tax = None
    if t:
        tax = dict(year=t['year'], marginal_rate_pct=round(t['marginal'] * 100, 1) if t.get('marginal') is not None else None,
                   marginal_on_capital_gains_pct=round(t['marginal_on_gains'] * 100, 1)
                   if t.get('marginal_on_gains') is not None else None,
                   income_apart_from_gains=round_amount(t.get('other_income')),
                   income_is_estimate=t.get('income_estimated'),
                   capital_gains_realised=round_amount(t.get('net_gains')),
                   tax_on_those_gains=round_amount(t.get('gains_tax')),
                   loss_carryforward_left=round_amount(t.get('losses_left')),
                   oas_clawback_headroom=round_amount(t.get('oas_headroom')),
                   rrsp_room=round_amount(t.get('rrsp_room')), tfsa_room=round_amount(t.get('tfsa_room')),
                   rrif_by_end_of=t.get('rrif_by'))
    from services.spending import indexed_need
    need = indexed_need(P)
    spending = dict(yearly_need_today=round_amount(need), indexed_pct=P.spending_index_pct,
                    t1_external_cash_years=P.external_cash_years, t2_short_term_years=P.short_term_years,
                    equity_floor_pct=P.equity_floor_pct) if need else None
    return dict(
        portfolio=P.name, base_currency=base, total_value=round_amount(total),
        value_by_account_type={k: round_amount(v) for k, v in by_type.items()},
        person=person, tax_this_year=tax, spending=spending,
        settings=dict(balanced_band_points=P.balanced_threshold, taxable_sell_mode=P.taxable_sell_mode or 'ask',
                      sell_taxable_at_loss_without_asking=P.allow_loss_sells is not False,
                      loss_switch_min_pct=P.loss_switch_min_pct),
        targets=targets, buying_orders=orders, accounts=accounts, holdings=holdings, securities=securities,
    )


def snapshot(P, fx_for, gains_for) -> dict:
    """fx_for(portfolio) -> exchange rates; gains_for(portfolio) -> gains realised this year."""
    portfolios = [_portfolio_snapshot(p, fx_for(p), gains_for(p)) for p in household(P)]
    body = dict(as_of=date.today().isoformat(), amounts='rounded to $1,000 ($100 below $10,000), base currency',
                household=portfolios)
    sid = hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()[:12]
    return dict(snapshot_id=sid, **body)


INSTRUCTIONS = """You are reviewing the investment strategy of a Canadian household for its own homework. \
The household's portfolio app (a rebalancer) will check every proposal you make, show the trades and tax it \
would cause, and let the owner accept or reject each one. It never trades on its own.

What to do:
- Read the snapshot below. Look for settings worth changing: targets, the ranges inside groups, buying orders \
(which ETF each account type buys, i.e. asset location and fund choice), the loss-switch threshold, how \
non-registered sales are handled, and years of spending kept short-term.
- Tie every proposal to numbers in the snapshot (years of spending covered, income, tax figures, gains, ages). \
Age alone is not a reason.
- Move any class or group target by at most {step:g} percentage points. Targets of each portfolio must still \
total 100%, so pair a change with an opposite one.
- Prefer few, well-argued proposals. No proposal is a fine answer.
- Fund choice: propose only tickers already in the snapshot. If a better fund exists elsewhere, say so in the \
memo instead, with what to check. Switching a taxable holding with a gain brings tax forward: the app phases \
funds out through rebalancing, so a buying-order change is the way to switch.
- Use the tax figures given; don't recompute tax. Say in the memo what you'd ask a tax specialist.

Answer with:
1. A short memo (plain text, under 300 words): what you looked at, what you propose and why, what you'd leave alone.
2. One ```json block, exactly in this form (no other JSON in the answer):
{{"snapshot_id": "{sid}", "proposals": [{{"portfolio": "<portfolio name>", "setting": "<one of the settings below>", \
"class": "...", "group": "...", "of": "...", "account_type": "...", "value": ..., "reason": "<one or two sentences>", \
"relies_on": ["<snapshot figure>", ...], "confidence": "low|medium|high"}}]}}
Leave out fields a setting doesn't use.

Settings you may change:
{settings}

Snapshot:
"""


def prompt(snap: dict) -> str:
    settings = '\n'.join(f'- {k}: {v}' for k, v in SETTINGS.items())
    head = INSTRUCTIONS.format(step=MAX_TARGET_STEP, sid=snap['snapshot_id'], settings=settings)
    return head + json.dumps(snap, indent=1, default=str)


_JSON_BLOCK = re.compile(r'```(?:json)?\s*(\{.*?\})\s*```', re.S)


def parse(answer: str) -> tuple[dict | None, str, str | None]:
    """(data, memo, error). The memo is the answer without its JSON block."""
    text = (answer or '').strip()
    if not text:
        return None, '', 'Paste Claude\'s whole answer.'
    blocks = _JSON_BLOCK.findall(text)
    raw = blocks[-1] if blocks else None
    if raw is None:                                   # a bare JSON object
        start, end = text.find('{'), text.rfind('}')
        raw = text[start:end + 1] if 0 <= start < end else None
    if raw is None:
        return None, text, 'No JSON block found in the answer.'
    try:
        data = json.loads(raw)
    except ValueError as exc:
        return None, text, f'The JSON block could not be read: {exc}.'
    if not isinstance(data, dict) or not isinstance(data.get('proposals'), list):
        return None, text, 'The JSON block has no "proposals" list.'
    memo = _JSON_BLOCK.sub('', text).strip() if blocks else ''
    return data, memo, None


def _num(v, lo, hi, label):
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ValueError(f'{label} must be a number.')
    if not lo <= v <= hi:
        raise ValueError(f'{label} must be between {lo:g} and {hi:g}.')
    return float(v)


def _find(items, name, what):
    for i in items:
        if (i.name or '').strip().lower() == str(name or '').strip().lower():
            return i
    raise ValueError(f'No {what} named "{name}".')


def check(item: dict, portfolios: list) -> dict:
    """Validate one proposal against the portfolios it may touch. Returns
    {portfolio_id, setting, label, current, proposed, value} or raises ValueError."""
    if not isinstance(item, dict):
        raise ValueError('A proposal must be an object.')
    setting = item.get('setting')
    if setting not in SETTINGS:
        raise ValueError(f'Unknown setting "{setting}".')
    P = _find(portfolios, item.get('portfolio') or portfolios[0].name, 'portfolio')
    v = item.get('value')
    grouped = grouped_class_ids(P)
    out = dict(portfolio_id=P.id, setting=setting)
    if setting == 'class_target':
        ac = _find(P.asset_classes, item.get('class'), 'asset class')
        if ac.id in grouped:
            raise ValueError(f'{ac.name} is in a group: change the group target or range instead.')
        t = next((t for t in P.targets if t.asset_class_id == ac.id), None)
        if t is None:
            raise ValueError(f'{ac.name} has no target to change.')
        new = _num(v, 0, 100, 'The target')
        if abs(new - t.target_percentage) > MAX_TARGET_STEP + 1e-9:
            raise ValueError(f'Moves {ac.name} by more than {MAX_TARGET_STEP:g} points.')
        out.update(label=f'Target · {ac.name}', current=f'{t.target_percentage:g}%', proposed=f'{new:g}%',
                   value=dict(class_id=ac.id, value=new))
    elif setting == 'group_target':
        g = _find(groups_of(P), item.get('group'), 'group')
        new = _num(v, 0, 100, 'The target')
        if abs(new - g.target_percentage) > MAX_TARGET_STEP + 1e-9:
            raise ValueError(f'Moves {g.name} by more than {MAX_TARGET_STEP:g} points.')
        out.update(label=f'Group {g.name} · target', current=f'{g.target_percentage:g}%', proposed=f'{new:g}%',
                   value=dict(group_id=g.id, value=new))
    elif setting == 'group_range':
        g = _find(groups_of(P), item.get('group'), 'group')
        ac = _find([m.asset_class for m in g.members], item.get('class'), f'class in {g.name}')
        m = next(m for m in g.members if m.asset_class_id == ac.id)
        if not isinstance(v, dict):
            raise ValueError('The range must be {"min": ..., "max": ...}.')
        lo, hi = _num(v.get('min'), 0, 100, 'The minimum'), _num(v.get('max'), 0, 100, 'The maximum')
        if lo > hi:
            raise ValueError('The minimum is above the maximum.')
        out.update(label=f'Group {g.name} · {ac.name} range', current=f'{m.min_percentage:g}–{m.max_percentage:g}%',
                   proposed=f'{lo:g}–{hi:g}%', value=dict(member_id=m.id, min=lo, max=hi))
    elif setting == 'buying_order':
        name, typ = item.get('of'), str(item.get('account_type') or '').strip()
        types = {account_type_key(a) for a in P.accounts}
        if typ not in types:
            raise ValueError(f'No account of type "{typ}" in {P.name}.')
        try:
            owner, kind = _find(groups_of(P), name, 'group'), 'group'
            ids = {m.asset_class_id for m in owner.members}
            current = [p.security.ticker for p in owner.preferences if p.account_type == typ]
        except ValueError:
            owner, kind = _find(P.asset_classes, name, 'class or group'), 'class'
            if owner.id in grouped:
                raise ValueError(f'{owner.name} is in a group: change the group\'s buying order.')
            ids = {owner.id}
            current = [p.security.ticker for p in owner.buying_order if p.account_type == typ]
        if not isinstance(v, list) or not v or not all(isinstance(x, str) for x in v):
            raise ValueError('The buying order must be a non-empty list of tickers.')
        secs = []
        for tk in v:
            s = next((s for s in P.securities if s.ticker.upper() == tk.strip().upper()), None)
            if s is None:
                raise ValueError(f'{tk} is not a security in {P.name}.')
            if not s.class_weights or not set(s.class_weights) <= ids:
                raise ValueError(f'{s.ticker} is not in {owner.name}.')
            if s in secs:
                raise ValueError(f'{s.ticker} is listed twice.')
            secs.append(s)
        out.update(label=f'Buying order · {owner.name} · {typ}', current=', '.join(current) or 'none',
                   proposed=', '.join(s.ticker for s in secs),
                   value=dict(kind=kind, owner_id=owner.id, account_type=typ, security_ids=[s.id for s in secs]))
    elif setting == 'loss_switch_min_pct':
        new = _num(v, 1, 100, 'The threshold')
        cur = P.loss_switch_min_pct if P.loss_switch_min_pct is not None else 20
        out.update(label='Loss switch threshold', current=f'{cur:g}%', proposed=f'{new:g}%', value=dict(value=new))
    elif setting == 'taxable_sell_mode':
        if v not in TAXABLE_MODES:
            raise ValueError('Must be "ask", "never" or "allow".')
        out.update(label='Selling in non-registered accounts', current=P.taxable_sell_mode or 'ask', proposed=v,
                   value=dict(value=v))
    elif setting == 'short_term_years':
        new = _num(v, 0, 50, 'Years')
        out.update(label='T2 short-term (years of spending)', current=f'{P.short_term_years or 0:g}',
                   proposed=f'{new:g}', value=dict(value=new))
    if out['current'] == out['proposed']:
        raise ValueError('Proposes the current value.')
    return out


def apply(P, setting: str, value: dict) -> None:
    """Put one checked proposal into the ORM objects of portfolio P (no commit)."""
    from extensions import db
    from models import (AllocationGroup, AllocationGroupMember, AssetClass, ClassAccountPreference,
                        GroupAccountPreference, Target)
    if setting == 'class_target':
        t = Target.query.filter_by(portfolio_id=P.id, asset_class_id=value['class_id']).first()
        if t is None:
            raise ValueError('That target no longer exists.')
        t.target_percentage = value['value']
    elif setting == 'group_target':
        g = db.session.get(AllocationGroup, value['group_id'])
        if g is None or g.portfolio_id != P.id:
            raise ValueError('That group no longer exists.')
        g.target_percentage = value['value']
    elif setting == 'group_range':
        m = db.session.get(AllocationGroupMember, value['member_id'])
        if m is None or m.group.portfolio_id != P.id:
            raise ValueError('That group class no longer exists.')
        m.min_percentage, m.max_percentage = value['min'], value['max']
    elif setting == 'buying_order':
        typ = value['account_type']
        if value['kind'] == 'group':
            g = db.session.get(AllocationGroup, value['owner_id'])
            if g is None or g.portfolio_id != P.id:
                raise ValueError('That group no longer exists.')
            GroupAccountPreference.query.filter_by(group_id=g.id, account_type=typ).delete()
            db.session.flush()
            for rank, sid in enumerate(value['security_ids'], start=1):
                db.session.add(GroupAccountPreference(group_id=g.id, account_type=typ, rank=rank, security_id=sid))
            db.session.expire(g, ['preferences'])
        else:
            ac = db.session.get(AssetClass, value['owner_id'])
            if ac is None or ac.portfolio_id != P.id:
                raise ValueError('That asset class no longer exists.')
            ClassAccountPreference.query.filter_by(asset_class_id=ac.id, account_type=typ).delete()
            db.session.flush()
            for rank, sid in enumerate(value['security_ids'], start=1):
                db.session.add(ClassAccountPreference(asset_class_id=ac.id, account_type=typ, rank=rank, security_id=sid))
            db.session.expire(ac, ['buying_order'])
    elif setting == 'loss_switch_min_pct':
        P.loss_switch_min_pct = value['value']
    elif setting == 'taxable_sell_mode':
        P.taxable_sell_mode = value['value']
    elif setting == 'short_term_years':
        P.short_term_years = value['value'] or None
    db.session.flush()


def targets_ok(P) -> str | None:
    total = total_target(P)
    if abs(total - 100) > 0.01:
        return f'{P.name}: targets would add up to {total:g}%, not 100%.'
    return None


# --------------------------------------------------------------------------- #
# Reviews (models.AdvisorReview / AdvisorProposal)
# --------------------------------------------------------------------------- #
def load_answer(review, answer: str, portfolios: list) -> str | None:
    """Read Claude's answer into the review: memo plus one AdvisorProposal per item, each
    checked (a failed check is kept, as invalid, with the reason). Returns an error, or None."""
    from datetime import datetime
    from models import AdvisorProposal
    data, memo, error = parse(answer)
    if error:
        return error
    sid = str(data.get('snapshot_id') or '').strip()
    if sid and sid != review.snapshot_id:
        return (f'This answer is for snapshot {sid}, but this review exported {review.snapshot_id}. '
                'Paste the answer to this review\'s prompt.')
    review.proposals.clear()
    review.answer, review.memo, review.imported_at = answer, memo, datetime.utcnow()
    for i, item in enumerate(data['proposals'][:50]):
        row = AdvisorProposal(position=i, raw=json.dumps(item, default=str)[:20_000])
        if isinstance(item, dict):
            row.reason = str(item.get('reason') or '')[:2_000]
            rel = item.get('relies_on')
            row.relies_on = json.dumps([str(x)[:300] for x in rel][:20]) if isinstance(rel, list) else None
            conf = str(item.get('confidence') or '').lower()
            row.confidence = conf if conf in CONFIDENCE else None
        _set_checked(row, item, portfolios)
        review.proposals.append(row)
    return None


def _set_checked(row, item, portfolios) -> bool:
    try:
        c = check(item, portfolios)
    except ValueError as exc:
        row.status, row.error = 'invalid', str(exc)
        if isinstance(item, dict):
            row.setting = str(item.get('setting') or '')[:40] or None
            what = item.get('class') or item.get('group') or item.get('of')
            row.label = row.label or ' · '.join(str(x) for x in (row.setting, what, item.get('account_type')) if x)
            if row.proposed is None and 'value' in item:
                row.proposed = json.dumps(item['value'], default=str)[:400]
        return False
    row.portfolio_id, row.setting, row.label = c['portfolio_id'], c['setting'], c['label']
    row.current, row.proposed, row.value = c['current'], c['proposed'], json.dumps(c['value'])
    if row.status == 'invalid':
        row.status = 'pending'
    row.error = None
    return True


def recheck(review, portfolios: list) -> None:
    """Check every open proposal again against today's settings (they may have changed since
    the import). One that no longer passes becomes invalid."""
    for row in review.proposals:
        if row.status in ('pending', 'accepted', 'invalid'):
            try:
                item = json.loads(row.raw or 'null')
            except ValueError:
                item = None
            _set_checked(row, item, portfolios)


def conflicts(rows) -> str | None:
    seen = {}
    for r in rows:
        key = (r.portfolio_id, r.setting, r.label)
        if key in seen:
            return f'Two accepted proposals change the same setting ({r.label}): keep one.'
        seen[key] = r
    return None


def apply_rows(rows, portfolios: list) -> dict:
    """Apply the accepted proposals to the ORM (no commit). Returns {portfolio_id: Portfolio}
    of the portfolios changed. Raises ValueError (targets not totalling 100%, a clash)."""
    err = conflicts(rows)
    if err:
        raise ValueError(err)
    by_id = {p.id: p for p in portfolios}
    touched = {}
    for r in rows:
        P = by_id.get(r.portfolio_id)
        if P is None:
            raise ValueError(f'{r.label}: that portfolio is no longer in the household.')
        apply(P, r.setting, json.loads(r.value))
        touched[P.id] = P
    for P in touched.values():
        err = targets_ok(P)
        if err:
            raise ValueError(err)
    return touched


def what_if(review, portfolios: list, fx_for) -> dict:
    """The plan each affected portfolio would get now and with the accepted proposals, without
    saving anything: {'error': str|None, 'portfolios': [{name, now, after}]}. Rolls the whole
    session back, so call it only when nothing else is pending (a GET), with fx_for(P)
    already able to answer without committing (fetch the rates first)."""
    from extensions import db
    from rebalancer import dry_run
    rows = [r for r in review.proposals if r.status == 'accepted']
    if not rows:
        return dict(error=None, portfolios=[])
    ids = sorted({r.portfolio_id for r in rows})
    by_id = {p.id: p for p in portfolios}
    rates = {pid: fx_for(by_id[pid]) for pid in ids if pid in by_id}
    out = []
    for pid in ids:
        P = by_id.get(pid)
        if P is None:
            continue
        try:
            out.append(dict(name=P.name, now=dry_run(P, rates[pid]), after=None))
        except ValueError as exc:
            out.append(dict(name=P.name, now=dict(error=str(exc)), after=None))
    error = None
    try:
        apply_rows(rows, portfolios)
        for row in out:
            P = next(p for p in portfolios if p.name == row['name'])
            try:
                row['after'] = dry_run(P, rates[P.id])
            except ValueError as exc:
                row['after'] = dict(error=str(exc))
    except ValueError as exc:
        error = str(exc)
    finally:
        db.session.rollback()
    for row in out:
        row['classes'] = _side_by_side(row['now'], row['after'])
    return dict(error=error, portfolios=out)


def _side_by_side(now, after) -> list:
    """One row per class or group: target, drift today and drift after the plan (percentage
    points off target), each under today's settings and with the proposals."""
    def r1(v):
        return None if v is None else round(v, 1) + 0.0          # no "-0.0"
    a = {d['name']: d for d in (after or {}).get('drift', [])}
    n = {d['name']: d for d in (now or {}).get('drift', [])}
    out = []
    for name in list(n) + [k for k in a if k not in n]:
        x, y = n.get(name, {}), a.get(name, {})
        out.append(dict(name=name, today_now=r1(x.get('before')), today_after=r1(y.get('before')),
                        target_now=x.get('target'), target_after=y.get('target'),
                        plan_now=r1(x.get('after')), plan_after=r1(y.get('after')),
                        out_now=x.get('out_of_band'), out_after=y.get('out_of_band')))
    return out
