"""
services/price_review.py – Prices and values that only change when someone types them.

Private funds, direct-indexing accounts and the like have no public quote, so nothing tells
the app when they move; a plan made on an old figure sizes every trade wrongly. Before a
plan is generated, anything held whose figure is older than Portfolio.manual_price_max_days
is listed for the user to update or confirm (or skip, knowingly).

What is asked depends on how the security is recorded:
  price – one price for the security, whatever the account (a fund with a NAV per unit)
  value – held at $1 a unit, so each position's value IS its quantity: asked per account,
          exactly as the provider shows it. Book value isn't touched – growth isn't a cost.
Securities priced from the sheet normally never show up; they do when the sheet has given
them no price for that long (no row, #N/A, expired sign-in).
"""
from datetime import datetime

from models import MANUAL_PRICE_MAX_DAYS, Account, Holding
from services.entry import EntryError, parse_amount
from services.prices import set_security_price


def max_age_days(portfolio) -> int:
    n = portfolio.manual_price_max_days
    return MANUAL_PRICE_MAX_DAYS if n is None else n


def _age_days(stamp, now):
    return None if stamp is None else max(0, (now - stamp).days)


def due_items(portfolio, now=None) -> list[dict]:
    """Everything to check before planning, oldest first (unknown age before that).
    'current' is the figure in use: a price, or a position's value."""
    limit = max_age_days(portfolio)
    if limit <= 0:
        return []
    now = now or datetime.utcnow()
    has_sheet = bool(portfolio.user.price_sheet_id)
    by_sec: dict[int, list] = {}
    for h in Holding.query.join(Account).filter(Account.portfolio_id == portfolio.id, Holding.quantity > 0).all():
        by_sec.setdefault(h.security_id, []).append(h)

    def old(stamp):
        return stamp is None or (now - stamp).total_seconds() > limit * 86400

    items = []
    for holdings in by_sec.values():
        sec = holdings[0].security
        common = dict(ticker=sec.ticker, name=sec.name or '', currency=sec.currency, security_id=sec.id)
        if sec.is_unit_priced:
            items += [dict(common, kind='value', id=h.id, accounts=h.account.name, current=h.market_value,
                           days=_age_days(h.valued_at, now), from_sheet=False)
                      for h in holdings if old(h.valued_at)]
            continue
        price = sec.last_price or max((h.price or 0 for h in holdings), default=0) or None
        from_sheet = bool(sec.auto_update_price) and has_sheet
        if from_sheet and (sec.price_updated_at is None or not price):
            continue        # not read since upgrading, or never priced: the sheet banner covers it
        if old(sec.price_updated_at) or not price:
            items.append(dict(common, kind='price', id=sec.id, current=price,
                              accounts=', '.join(sorted({h.account.name for h in holdings})),
                              days=_age_days(sec.price_updated_at, now), from_sheet=from_sheet))
    items.sort(key=lambda i: (i['days'] is not None, -(i['days'] or 0), i['ticker'], i['accounts']))
    return items


def describe(items) -> str:
    """'PE in TFSA (12 days), FUND (never checked)' – for plan notes."""
    return ', '.join(i['ticker'] + (f" in {i['accounts']}" if i['kind'] == 'value' else '')
                     + (f" ({i['days']} days)" if i['days'] is not None else ' (never checked)') for i in items)


def apply_review(portfolio, form) -> list[str]:
    """Save the figures posted from the review form (value_<holding id>, price_<security id>)
    and mark them as checked today. A figure left as shown is a confirmation and keeps its
    full precision. Everything is validated before anything is written (EntryError).
    Returns a description of each figure that changed."""
    items = {f"{i['kind']}_{i['id']}": i for i in due_items(portfolio)}
    parsed = []
    for field, item in items.items():
        if field not in form:
            continue
        label = item['ticker'] + (f" in {item['accounts']}" if item['kind'] == 'value' else '')
        num = parse_amount(form.get(field), f"{label}: {item['kind']}", allow_blank=False)
        if not 0 < num < float('inf'):
            raise EntryError(f"{label}: {item['kind']} must be more than 0."
                             + (' If the position is gone, delete it on the Holdings page.'
                                if item['kind'] == 'value' else ''))
        parsed.append((item, label, num))

    now, changed = datetime.utcnow(), []
    for item, label, num in parsed:
        shown = round(item['current'] or 0, 2 if item['kind'] == 'value' else 4)
        same = abs(num - shown) < 1e-9
        if item['kind'] == 'value':
            h = Holding.query.filter_by(id=item['id']).one()
            if not same:
                h.quantity = num / h.security.last_price
                h.price = h.security.last_price
            h.valued_at = now
        else:
            sec = next(s for s in portfolio.securities if s.id == item['id'])
            set_security_price(sec, item['current'] if same else num)
        if not same:
            change = f" ({(num / item['current'] - 1) * 100:+.1f}%)" if item['current'] else ''
            changed.append(f"{label} {shown:,.2f} → {num:,.2f}{change}" if item['kind'] == 'value'
                           else f"{label} {shown:,.4g} → {num:,.4g}{change}")
    return changed
