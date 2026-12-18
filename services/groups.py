"""
services/groups.py – Asset class groups (one target for several classes) and buying orders.

A buying order says what accounts of a type buy for a group, or for a class that isn't in
one: an ordered list of securities, the next used only when the ones before it are at a
limit or can't be bought. What isn't on an account type's list isn't bought there. A class
with no buying order at all may buy any of its securities anywhere.

A class is planned either on its own (a Target row) or as a member of one AllocationGroup,
never both. Anything that shows or adds up targets should go through planning_rows() /
total_target() rather than reading Target directly, so groups are counted everywhere.
The planning rules themselves are in services/optimizer.py (apply_groups).
"""
from extensions import db
from services.spending import member_floors
from models import (Account, AllocationGroup, AllocationGroupMember, AssetClass, ClassAccountPreference,
                    GroupAccountPreference, Security, Target)
from services.entry import ACCOUNT_TYPES, EntryError, parse_amount


def groups_of(portfolio):
    return AllocationGroup.query.filter_by(portfolio_id=portfolio.id).order_by(AllocationGroup.name).all()


def grouped_class_ids(portfolio) -> set:
    return {m.asset_class_id for g in groups_of(portfolio) for m in g.members}


def account_type_key(account) -> str:
    """The account type a buying order is looked up by. Accounts without a type count as Other."""
    return (account.account_type or '').strip() or 'Other'


def single_targets(portfolio) -> list:
    """Target rows of classes that aren't in a group."""
    grouped = grouped_class_ids(portfolio)
    return [t for t in Target.query.filter_by(portfolio_id=portfolio.id).all() if t.asset_class_id not in grouped]


def planning_rows(portfolio, allocation=None, allocation_pct=None) -> list[dict]:
    """One row per thing with a target: {name, target, current (%), value, members}.
    members is empty for a class on its own, else [{name, current, value, min, max}]."""
    allocation, pct = allocation or {}, allocation_pct or {}
    rows = [{'name': t.asset_class.name, 'target': t.target_percentage, 'members': [], 'group_id': None,
             'current': pct.get(t.asset_class_id, 0.0), 'value': allocation.get(t.asset_class_id, 0.0)}
            for t in single_targets(portfolio)]
    for g in groups_of(portfolio):
        members = [{'name': m.asset_class.name, 'min': m.min_percentage, 'max': m.max_percentage,
                    'current': pct.get(m.asset_class_id, 0.0), 'value': allocation.get(m.asset_class_id, 0.0)}
                   for m in g.members]
        rows.append({'name': g.name, 'target': g.target_percentage, 'members': members, 'group_id': g.id,
                     'current': sum(m['current'] for m in members), 'value': sum(m['value'] for m in members)})
    return rows


def total_target(portfolio) -> float:
    return sum(r['target'] for r in planning_rows(portfolio))


# --------------------------------------------------------------------------- #
# For the rebalancer
# --------------------------------------------------------------------------- #
def class_orders(portfolio) -> dict:
    """{asset_class_id: (AssetClass, {account type: [Security, …]})} for every class that has a
    buying order of its own and isn't in a group."""
    grouped, out = grouped_class_ids(portfolio), {}
    for ac in AssetClass.query.filter_by(portfolio_id=portfolio.id).all():
        if ac.id in grouped or not ac.buying_order:
            continue
        order = {}
        for pref in ac.buying_order:                                 # sorted by rank
            if pref.security.asset_class_id == ac.id:
                order.setdefault(pref.account_type, []).append(pref.security)
        out[ac.id] = (ac, order)
    return out


def buying_orders(portfolio) -> dict:
    """{asset_class_id: (owner, {account type: [Security, …]})} for every class with a buying
    order: its group's when it's in one (owner = AllocationGroup), else its own (owner =
    AssetClass). Classes without one are left out."""
    out = class_orders(portfolio)
    for g in groups_of(portfolio):
        ids = {m.asset_class_id for m in g.members}
        order = {}
        for pref in g.preferences:                                   # sorted by rank
            if pref.security.class_weights and set(pref.security.class_weights) <= ids:
                order.setdefault(pref.account_type, []).append(pref.security)
        out.update({k: (g, order) for k in ids})
    return out


def optimizer_groups(portfolio, accounts) -> tuple[list, dict, list[str]]:
    """(GroupIn list, {security_id: cap %}, plan notes)."""
    from services.optimizer import GroupIn
    orders, notes, out = buying_orders(portfolio), [], []
    for g in groups_of(portfolio):
        if not g.members:
            continue
        order = orders[g.members[0].asset_class_id][1]
        usable = {s.id for secs in order.values() for s in secs}
        moved = sorted({p.security.ticker for p in g.preferences if p.security_id not in usable})
        if moved:
            notes.append(f'{", ".join(moved)} {"are" if len(moved) > 1 else "is"} on the buying order of {g.name} but no '
                         'longer in its asset classes, so skipped (Settings, Asset class groups).')
        out.append(GroupIn(id=g.id, name=g.name, target=g.target_percentage,
                           members={m.asset_class_id: (m.min_percentage, m.max_percentage) for m in g.members},
                           order={a.id: [s.id for s in order.get(account_type_key(a), [])] for a in accounts},
                           floors=member_floors(portfolio, g)))
    caps = {s.id: s.portfolio_cap_pct for s in Security.query.filter_by(portfolio_id=portfolio.id).all()
            if s.portfolio_cap_pct is not None}
    return out, caps, notes


def optimizer_class_orders(portfolio, accounts) -> dict:
    """{asset_class_id: GroupRules} for classes with a buying order of their own. Only
    single-class securities are ranked; a hybrid on the list is simply allowed there."""
    from services.optimizer import GroupRules
    out = {}
    for k, (ac, order) in class_orders(portfolio).items():
        out[k] = GroupRules(ac.name, {a.id: [s.id for s in order.get(account_type_key(a), []) if not s.is_hybrid]
                                      for a in accounts}, [])
    return out


def allowed_by_order(portfolio, accounts) -> dict:
    """{asset_class_id: {(account_id, security_id), …}} for every class with a buying order of
    its own: what may be bought where. Securities of other classes aren't affected."""
    return {k: {(a.id, s.id) for a in accounts for s in order.get(account_type_key(a), [])}
            for k, (ac, order) in class_orders(portfolio).items()}


# --------------------------------------------------------------------------- #
# Editing (Settings)
# --------------------------------------------------------------------------- #
def _pct(raw, field):
    v = parse_amount((raw or '').replace('%', ''), field, minimum=0)
    if v is not None and not v <= 100:                               # also refuses nan
        raise EntryError(f'{field} must be between 0 and 100.')
    return v


def types_to_show(portfolio, group=None) -> list[str]:
    """Account types this portfolio uses, plus any the group already has an order for."""
    used = {account_type_key(a) for a in Account.query.filter_by(portfolio_id=portfolio.id).all()}
    if group is not None:
        used |= {p.account_type for p in group.preferences}
    return sorted(used, key=lambda t: (ACCOUNT_TYPES.index(t) if t in ACCOUNT_TYPES else 99, t))


def save_group(portfolio, form, group=None) -> tuple[AllocationGroup, list[str]]:
    """Create or update a group from the edit form. Raises EntryError with nothing changed
    (the caller rolls back). Returns (group, names of classes left without a target)."""
    name = (form.get('name') or '').strip()
    if not name:
        raise EntryError('Give the group a name.')
    if any(g.name.lower() == name.lower() and g is not group for g in groups_of(portfolio)):
        raise EntryError(f'There is already a group called {name}.')
    target = _pct(form.get('target'), 'Group target')
    if target is None:
        raise EntryError('Group target is required.')

    elsewhere = {m.asset_class_id: g.name for g in groups_of(portfolio) if g is not group for m in g.members}
    members = {}
    for ac in AssetClass.query.filter_by(portfolio_id=portfolio.id).all():
        if form.get(f'member_{ac.id}') != 'on':
            continue
        if ac.id in elsewhere:
            raise EntryError(f'{ac.name} is already in the group {elsewhere[ac.id]}. A class can be in one group only.')
        lo = _pct(form.get(f'min_{ac.id}'), f'Minimum for {ac.name}')
        hi = _pct(form.get(f'max_{ac.id}'), f'Maximum for {ac.name}')
        lo, hi = 0.0 if lo is None else lo, target if hi is None else hi
        if lo > hi:
            raise EntryError(f'{ac.name}: the minimum ({lo:g}%) is more than the maximum ({hi:g}%).')
        raw = (form.get(f'years_{ac.id}') or '').strip()
        years = parse_amount(raw, f'Years of spending for {ac.name}', minimum=0) if raw else None
        if years is not None and years > 50:
            raise EntryError(f'Years of spending for {ac.name} must be 50 or less.')
        members[ac.id] = (lo, hi, years or None)
    if len(members) < 2:
        raise EntryError('Choose at least two asset classes for the group.')
    lows, highs = sum(m[0] for m in members.values()), sum(m[1] for m in members.values())
    if not lows - 1e-9 <= target <= highs + 1e-9:
        raise EntryError(f'The {target:g}% target can\'t be reached: the minimums add up to {lows:g}% and the maximums '
                         f'to {highs:g}%. The target has to be between the two.')

    securities = {s.id: s for s in Security.query.filter_by(portfolio_id=portfolio.id).all()}
    orders = {}
    for t in types_to_show(portfolio, group):
        chosen = []
        for raw in form.getlist(f'order_{t}'):
            if not raw:
                continue
            sec = securities.get(int(raw)) if raw.isdigit() else None
            if sec is None or not set(sec.class_weights) <= set(members):
                raise EntryError(f'{sec.ticker if sec else "That security"} isn\'t in one of the group\'s asset classes '
                                 f'(buying order for {t}).')
            if sec in chosen:
                raise EntryError(f'{sec.ticker} is listed twice in the buying order for {t}.')
            chosen.append(sec)
        orders[t] = chosen
    caps = {s: _pct(form.get(f'cap_{s.id}'), f'Maximum for {s.ticker}') for s in securities.values()
            if f'cap_{s.id}' in form and set(s.class_weights) <= set(members)}

    before = {m.asset_class_id for m in group.members} if group is not None else set()
    if group is None:
        group = AllocationGroup(portfolio_id=portfolio.id)
        db.session.add(group)
    group.name, group.target_percentage = name, target
    have = {m.asset_class_id: m for m in group.members}
    for k, m in have.items():
        if k not in members:
            group.members.remove(m)
    for k, (lo, hi, years) in members.items():
        if k in have:
            have[k].min_percentage, have[k].max_percentage, have[k].min_years = lo, hi, years
        else:
            group.members.append(AllocationGroupMember(asset_class_id=k, min_percentage=lo, max_percentage=hi,
                                                       min_years=years))
    group.preferences.clear()
    db.session.flush()                                                # free the unique ranks before re-adding
    for t, secs in orders.items():
        for n, sec in enumerate(secs, 1):
            group.preferences.append(GroupAccountPreference(account_type=t, rank=n, security_id=sec.id))
    for sec, cap in caps.items():
        sec.portfolio_cap_pct = cap
    # The group's target replaces its members' own.
    Target.query.filter(Target.portfolio_id == portfolio.id, Target.asset_class_id.in_(members)).delete()
    db.session.flush()
    left = [db.session.get(AssetClass, k).name for k in before - set(members)]
    return group, sorted(left)


def group_warnings(portfolio, group) -> list[str]:
    """Things that are allowed but probably not intended."""
    from rebalancer import _buy_levels
    out = []
    accounts = Account.query.filter_by(portfolio_id=portfolio.id).all()
    order = {}
    for p in group.preferences:
        order.setdefault(p.account_type, []).append(p.security)
    missing = sorted({account_type_key(a) for a in accounts} - set(order))
    if missing:
        out.append(f'No {group.name} will be bought in {", ".join(missing)} accounts: they have no buying order.')
    levels = _buy_levels(portfolio, accounts, list({s.id: s for secs in order.values() for s in secs}.values()))
    for a in accounts:
        no = [s.ticker for s in order.get(account_type_key(a), []) if (a.id, s.id) not in levels]
        if no:
            out.append(f'{", ".join(no)} can\'t be bought in {a.name} (New money setting on the security), '
                       'so it will be skipped there.')
    total = total_target(portfolio)
    if abs(total - 100) > 0.01:
        out.append(f'Your targets now add up to {total:g}%. They need to total 100% before you can generate a plan.')
    return out


# --------------------------------------------------------------------------- #
# Buying order of a class on its own (Settings → Buying order)
# --------------------------------------------------------------------------- #
def class_types_to_show(portfolio, ac) -> list[str]:
    """Account types this portfolio uses, plus any the class already has an order for."""
    used = {account_type_key(a) for a in Account.query.filter_by(portfolio_id=portfolio.id).all()}
    used |= {p.account_type for p in ac.buying_order}
    return sorted(used, key=lambda t: (ACCOUNT_TYPES.index(t) if t in ACCOUNT_TYPES else 99, t))


def save_class_order(portfolio, ac, form) -> None:
    """Replace a class's buying order from the edit form (order_<type> lists of security ids).
    With form['clear'] = '1' the order is removed: any of its securities, anywhere.
    Raises EntryError with nothing changed (the caller rolls back)."""
    securities = {s.id: s for s in Security.query.filter_by(portfolio_id=portfolio.id).all()}
    orders = {}
    if form.get('clear') != '1':
        for t in class_types_to_show(portfolio, ac):
            chosen = []
            for raw in form.getlist(f'order_{t}'):
                if not raw:
                    continue
                sec = securities.get(int(raw)) if raw.isdigit() else None
                if sec is None or sec.asset_class_id != ac.id:
                    raise EntryError(f'{sec.ticker if sec else "That security"} isn\'t in {ac.name} '
                                     f'(buying order for {t}).')
                if sec in chosen:
                    raise EntryError(f'{sec.ticker} is listed twice in the buying order for {t}.')
                chosen.append(sec)
            orders[t] = chosen
    ClassAccountPreference.query.filter_by(asset_class_id=ac.id).delete()
    db.session.flush()
    for t, secs in orders.items():
        for n, sec in enumerate(secs, 1):
            db.session.add(ClassAccountPreference(asset_class_id=ac.id, account_type=t, rank=n, security_id=sec.id))
    db.session.flush()
    db.session.expire(ac, ['buying_order'])


def class_order_warnings(portfolio, ac) -> list[str]:
    """Things that are allowed but probably not intended."""
    if not ac.buying_order:
        return []
    accounts = Account.query.filter_by(portfolio_id=portfolio.id).all()
    have = {p.account_type for p in ac.buying_order}
    missing = sorted({account_type_key(a) for a in accounts} - have)
    out = []
    if missing:
        out.append(f'No {ac.name} will be bought in {", ".join(missing)} accounts: they have no buying order.')
    unlisted = sorted({s.ticker for s in ac.securities if s.buy_status != 'closed' and not s.is_phasing_out}
                      - {p.security.ticker for p in ac.buying_order})
    if unlisted:
        out.append(f'{", ".join(unlisted)} {"are" if len(unlisted) > 1 else "is"} on no list, so '
                   f'{"they" if len(unlisted) > 1 else "it"} won\'t be bought anywhere.')
    return out
