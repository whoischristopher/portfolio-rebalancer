"""
migrations.py – In-place schema/data upgrades run at startup (no Alembic).

db.create_all() creates missing tables but never alters existing ones, so anything
added to an existing table is handled here. Every step is idempotent: it inspects the
database and only does what is still missing, so it is safe on every start.

Multiple portfolios (introduced together with the Portfolio model):
  1. add portfolio_id to every per-portfolio table
  2. give every user a default portfolio ("My Portfolio") carrying the rebalancing
     settings that used to live on the User row, and assign their rows to it
  3. securities / asset classes used to be global (no owner at all): hand them to the
     oldest portfolio, then clone them into any other portfolio that references them,
     so no portfolio ever points at another portfolio's rows
  4. replace the global UNIQUE(ticker) / UNIQUE(name) constraints with
     UNIQUE(portfolio_id, ticker) / UNIQUE(portfolio_id, name). SQLite can't drop a
     constraint, so those two tables are rebuilt (the documented SQLite procedure:
     create new → copy → drop old → rename).
"""
import logging

from sqlalchemy import inspect, text

from extensions import db

log = logging.getLogger(__name__)

# Columns added after the initial schema (table, column, DDL).
ADDED_COLUMNS = [
    ('holdings', 'book_value', 'FLOAT'),
    ('rebalance_transactions', 'realized_gain', 'FLOAT'),
    ('securities', 'last_price', 'FLOAT'),
    ('securities', 'is_illiquid', 'BOOLEAN DEFAULT FALSE'),
    ('securities', 'is_managed', 'BOOLEAN DEFAULT FALSE'),
    # Gradual migration from one security to another
    ('securities', 'replaced_by_id', 'INTEGER'),
    ('securities', 'migration_sl_link', 'BOOLEAN DEFAULT TRUE'),
    ('securities', 'phase_out_auto', 'BOOLEAN DEFAULT FALSE'),
    ('portfolios', 'allow_loss_sells', 'BOOLEAN DEFAULT TRUE'),
    ('portfolios', 'loss_switch_min_pct', 'FLOAT DEFAULT 20'),
    ('holdings', 'book_value_as_of', 'DATE'),
    ('users', 'prices_updated_at', 'DATETIME'),
    ('users', 'price_refresh_minutes', 'INTEGER DEFAULT 15'),
    ('users', 'price_sheet_snapshot', 'TEXT'),
    ('users', 'advisor_enabled', 'BOOLEAN DEFAULT FALSE'),
    # Actual fills recorded when a trade is executed
    ('rebalance_transactions', 'planned_quantity', 'FLOAT'),
    ('rebalance_transactions', 'planned_price', 'FLOAT'),
    ('rebalance_transactions', 'commission', 'FLOAT'),
    ('rebalance_transactions', 'trade_date', 'DATE'),
    ('rebalance_transactions', 'fx_rate', 'FLOAT'),
    ('rebalance_transactions', 'fx_rate_source', 'VARCHAR(20)'),
    # Per-account maximum allocation (managed products such as private equity / credit)
    ('securities', 'account_limit', 'FLOAT'),
    ('holdings', 'broker_accounts', 'INTEGER DEFAULT 1'),
    # Products closed to new positions; age of typed prices (left NULL = unknown, so typed
    # ones are asked about before the first plan after upgrading)
    ('securities', 'buy_status', "VARCHAR(10) DEFAULT 'open'"),
    ('securities', 'price_updated_at', 'DATETIME'),
    ('holdings', 'valued_at', 'DATETIME'),
    ('portfolios', 'manual_price_max_days', 'INTEGER DEFAULT 3'),
    ('securities', 'portfolio_cap_pct', 'FLOAT'),
    ('portfolios', 'buying_order_notice', 'TEXT'),
    ('portfolios', 'fx_fee_tiers', 'TEXT'),
    ('portfolios', 'spending_need', 'FLOAT'),
    ('portfolios', 'spending_as_of', 'DATE'),
    ('portfolios', 'spending_index_pct', 'FLOAT DEFAULT 2.0'),
    ('portfolios', 'retirement_date', 'DATE'),
    ('portfolios', 'tiers_lead_years', 'FLOAT DEFAULT 0.0'),
    ('portfolios', 'external_cash_years', 'FLOAT'),
    ('portfolios', 'planned_withdrawal', 'TEXT'),
    ('allocation_group_members', 'min_years', 'FLOAT'),
    ('portfolios', 'short_term_years', 'FLOAT'),
    ('securities', 'short_term', 'BOOLEAN DEFAULT FALSE'),
    ('accounts', 'cash_alt', 'FLOAT DEFAULT 0'),
    ('portfolios', 'withdrawal_account_id', 'INTEGER'),
    ('portfolios', 'equity_floor_pct', 'FLOAT DEFAULT 10'),
    # Earmarked redemption proceeds
    ('pending_redemptions', 'reinvest', 'BOOLEAN DEFAULT TRUE'),
    ('rebalance_transactions', 'awaiting_redemption', 'BOOLEAN DEFAULT FALSE'),
    # Person and tax profile (strategy advisor, Phase 0)
    ('portfolios', 'birth_year', 'INTEGER'),
    ('portfolios', 'province', "VARCHAR(2) DEFAULT 'ON'"),
    ('portfolios', 'employment_income', 'FLOAT'),
    ('portfolios', 'pension_income', 'FLOAT'),
    ('portfolios', 'cpp_start_age', 'INTEGER'),
    ('portfolios', 'cpp_income', 'FLOAT'),
    ('portfolios', 'oas_start_age', 'INTEGER'),
    ('portfolios', 'household_portfolio_id', 'INTEGER'),
]

# Tables scoped to a portfolio. Those with a user_id column are backfilled from it.
PORTFOLIO_TABLES = ['accounts', 'targets', 'security_preferences', 'rebalance_transactions',
                    'pending_redemptions', 'securities', 'asset_classes']
for _t in PORTFOLIO_TABLES:
    ADDED_COLUMNS.append((_t, 'portfolio_id', 'INTEGER'))

# Old single-column unique constraints → their per-portfolio replacement.
UNIQUE_REPLACEMENTS = {
    'securities': (['ticker'], 'uq_securities_portfolio_ticker', ['portfolio_id', 'ticker']),
    'asset_classes': (['name'], 'uq_asset_classes_portfolio_name', ['portfolio_id', 'name']),
}

DEFAULT_PORTFOLIO_NAME = 'My Portfolio'

# Columns nothing reads any more (table, column). Dropped at the end of run_all, after
# the steps that still need them (the users.* settings seed each user's first portfolio).
DROPPED_COLUMNS = [
    ('users', 'base_currency'), ('users', 'balanced_threshold'), ('users', 'precision_rebalancing'),
    ('users', 'trade_cost'), ('users', 'taxable_sell_mode'), ('users', 'last_plan_summary'),
    ('users', 'trading_costs_enabled'),
    ('accounts', 'priority'), ('accounts', 'notes'),       # never set or read
    ('securities', 'is_public'),                            # had no effect on anything
    ('securities', 'migrate_registered_now'),               # phase-outs no longer force switches
]
_LEGACY_USER_SETTINGS = ('base_currency', 'balanced_threshold', 'precision_rebalancing', 'trade_cost',
                         'taxable_sell_mode', 'last_plan_summary')


def run_all():
    add_missing_columns()
    create_default_portfolios()
    backfill_portfolio_ids()
    replace_global_uniques()          # before the repair: it may clone tickers/names
    repair_cross_portfolio_refs()
    add_portfolio_indexes()
    clear_registered_book_values()
    backfill_trade_dates()
    convert_security_preferences()    # after the portfolio steps: it works per portfolio
    convert_member_years()
    drop_dead_columns()               # last: earlier steps may still read these


def convert_member_years():
    """Spending tiers v1 set a minimum in years on a group class; v2 tags short-term securities
    and keeps the years on the portfolio. The class's securities get the tag."""
    from models import AllocationGroupMember, Portfolio, Security
    rows = AllocationGroupMember.query.filter(AllocationGroupMember.min_years.isnot(None)).all()
    for m in rows:
        P = db.session.get(Portfolio, m.group.portfolio_id)
        if P is not None and not P.short_term_years:
            P.short_term_years = m.min_years
        for s in Security.query.filter_by(portfolio_id=m.group.portfolio_id, asset_class_id=m.asset_class_id):
            s.short_term = True
        m.min_years = None
    if rows:
        db.session.commit()
        log.info('Migrated: %d minimum(s) in years of spending to short-term tags', len(rows))


# --------------------------------------------------------------------------- #
def add_missing_columns():
    insp = inspect(db.engine)
    tables = set(insp.get_table_names())
    with db.engine.begin() as conn:
        for table, column, ddl in ADDED_COLUMNS:
            if table not in tables:
                continue
            if column not in {c['name'] for c in insp.get_columns(table)}:
                conn.execute(text(f'ALTER TABLE {table} ADD COLUMN {column} {ddl}'))
                log.info('Migrated: added %s.%s', table, column)


def _legacy_user_settings(user_id):
    """Rebalancing settings from the pre-portfolio users table, if those columns still exist."""
    have = {c['name'] for c in inspect(db.engine).get_columns('users')}
    cols = [c for c in _LEGACY_USER_SETTINGS if c in have]
    if not cols:
        return {}
    row = db.session.execute(text(f"SELECT {', '.join(cols)} FROM users WHERE id = :id"),
                             {'id': user_id}).mappings().first()
    return dict(row) if row else {}


def new_default_portfolio(user, name=DEFAULT_PORTFOLIO_NAME):
    """A user's first portfolio – carrying their old per-user settings when upgrading."""
    from models import Portfolio
    old = _legacy_user_settings(user.id)
    return Portfolio(
        user_id=user.id, name=name,
        base_currency=old.get('base_currency') or 'CAD',
        balanced_threshold=old['balanced_threshold'] if old.get('balanced_threshold') is not None else 0.5,
        precision_rebalancing=True if old.get('precision_rebalancing') is None else bool(old['precision_rebalancing']),
        trade_cost=old.get('trade_cost') or 0.0,
        taxable_sell_mode=old.get('taxable_sell_mode') or 'ask',
        last_plan_summary=old.get('last_plan_summary'),
    )


def create_default_portfolios():
    from models import Portfolio, User
    have = {pid for (pid,) in db.session.query(Portfolio.user_id).distinct()}
    created = 0
    for user in User.query.order_by(User.id).all():
        if user.id not in have:
            db.session.add(new_default_portfolio(user))
            created += 1
    if created:
        db.session.commit()
        log.info('Migrated: created a default portfolio for %d user(s)', created)


def backfill_portfolio_ids():
    """Rows still without a portfolio go to their user's first portfolio; ownerless
    (formerly global) securities and asset classes go to the oldest portfolio."""
    insp = inspect(db.engine)
    with db.engine.begin() as conn:
        first = conn.execute(text('SELECT MIN(id) FROM portfolios')).scalar()
        if first is None:
            return                                   # empty database – nothing to assign
        for table in PORTFOLIO_TABLES:
            cols = {c['name'] for c in insp.get_columns(table)}
            if 'user_id' in cols:
                res = conn.execute(text(
                    f'UPDATE {table} SET portfolio_id = (SELECT MIN(p.id) FROM portfolios p '
                    f'WHERE p.user_id = {table}.user_id) WHERE portfolio_id IS NULL'))
            else:
                res = conn.execute(text(f'UPDATE {table} SET portfolio_id = :p WHERE portfolio_id IS NULL'),
                                   {'p': first})
            if res.rowcount:
                log.info('Migrated: assigned %d %s row(s) to a portfolio', res.rowcount, table)


def repair_cross_portfolio_refs():
    """Make every reference stay inside its portfolio, cloning securities / asset classes
    where needed. Only does anything for databases that had several users while
    securities were global; a no-op otherwise."""
    from models import (Account, AssetClass, Holding, PendingRedemption, RebalanceTransaction,
                        Security, SecurityPreference, Target)
    ac_cache, sec_cache = {}, {}

    def ac_in(pid, ac):
        if ac is None or ac.portfolio_id == pid:
            return ac
        key = (pid, ac.name)
        if key not in ac_cache:
            ac_cache[key] = (AssetClass.query.filter_by(portfolio_id=pid, name=ac.name).first()
                             or AssetClass(portfolio_id=pid, name=ac.name))
            db.session.add(ac_cache[key]); db.session.flush()
        return ac_cache[key]

    def sec_in(pid, sec):
        if sec is None or sec.portfolio_id == pid:
            return sec
        key = (pid, sec.ticker)
        if key not in sec_cache:
            clone = Security.query.filter_by(portfolio_id=pid, ticker=sec.ticker).first()
            if clone is None:
                clone = Security(portfolio_id=pid, ticker=sec.ticker, name=sec.name,
                                 asset_class=ac_in(pid, sec.asset_class), currency=sec.currency,
                                 auto_update_price=sec.auto_update_price,
                                 is_illiquid=sec.is_illiquid, is_managed=sec.is_managed,
                                 last_price=sec.last_price)
                db.session.add(clone); db.session.flush()
            sec_cache[key] = clone
        return sec_cache[key]

    n = 0
    for h in Holding.query.join(Account).all():
        s = sec_in(h.account.portfolio_id, h.security)
        if s is not h.security:
            h.security = s; n += 1
    for model in (SecurityPreference, RebalanceTransaction, PendingRedemption):
        for row in model.query.all():
            if row.security is not None:
                s = sec_in(row.portfolio_id, row.security)
                if s is not row.security:
                    row.security = s; n += 1
    for t in Target.query.all():
        a = ac_in(t.portfolio_id, t.asset_class)
        if a is not t.asset_class:
            t.asset_class = a; n += 1
    for s in Security.query.all():
        a = ac_in(s.portfolio_id, s.asset_class)
        if a is not s.asset_class:
            s.asset_class = a; n += 1
    if n:
        db.session.commit()
        log.info('Migrated: re-pointed %d cross-portfolio reference(s)', n)
    else:
        db.session.rollback()


def replace_global_uniques():
    from models import AssetClass, Security
    models = {'securities': Security, 'asset_classes': AssetClass}
    insp = inspect(db.engine)
    for table, (old_cols, new_name, new_cols) in UNIQUE_REPLACEMENTS.items():
        uniques = insp.get_unique_constraints(table)
        old = [u for u in uniques if u['column_names'] == old_cols]
        if not old:
            continue
        if db.engine.dialect.name == 'sqlite':
            _sqlite_rebuild(models[table].__table__)
        else:
            with db.engine.begin() as conn:
                for u in old:
                    conn.execute(text(f'ALTER TABLE {table} DROP CONSTRAINT {u["name"]}'))
                if not any(u['column_names'] == new_cols for u in uniques):
                    conn.execute(text(f'ALTER TABLE {table} ADD CONSTRAINT {new_name} '
                                      f'UNIQUE ({", ".join(new_cols)})'))
        log.info('Migrated: %s unique(%s) → unique(%s)', table, ', '.join(old_cols), ', '.join(new_cols))


def _sqlite_rebuild(table):
    """Recreate *table* from the current model definition, keeping its rows and ids."""
    import re
    from sqlalchemy.schema import CreateTable
    name, tmp = table.name, f'_{table.name}_new'
    old_cols = {c['name'] for c in inspect(db.engine).get_columns(name)}
    cols = ', '.join(c.name for c in table.columns if c.name in old_cols)
    ddl = str(CreateTable(table).compile(dialect=db.engine.dialect))
    ddl, n = re.subn(rf'^(\s*CREATE TABLE ){re.escape(name)}\b', rf'\g<1>{tmp}', ddl, count=1)
    if n != 1:
        raise RuntimeError(f'Unexpected DDL for {name}: {ddl[:80]}')
    with db.engine.begin() as conn:
        fk_on = conn.execute(text('PRAGMA foreign_keys')).scalar()
        if fk_on:
            raise RuntimeError('SQLite foreign_keys is ON; cannot rebuild tables safely')
        conn.execute(text(ddl))
        conn.execute(text(f'INSERT INTO {tmp} ({cols}) SELECT {cols} FROM {name}'))
        conn.execute(text(f'DROP TABLE {name}'))
        conn.execute(text(f'ALTER TABLE {tmp} RENAME TO {name}'))
        for ix in table.indexes:
            ix.create(conn, checkfirst=True)


def add_portfolio_indexes():
    insp = inspect(db.engine)
    with db.engine.begin() as conn:
        for table in PORTFOLIO_TABLES:
            if {'portfolio_id'} <= {c['name'] for c in insp.get_columns(table)}:
                conn.execute(text(f'CREATE INDEX IF NOT EXISTS ix_{table}_portfolio_id '
                                  f'ON {table} (portfolio_id)'))


def clear_registered_book_values():
    """Book value (ACB) has no tax meaning in a registered account and isn't tracked
    there any more; clear old values so a stale number can't resurface if the account
    is later reclassified as taxable. Idempotent."""
    from models import Account, Holding
    ids = [a for (a,) in db.session.query(Account.id).filter(Account.is_registered.is_(True))]
    if not ids:
        return
    n = (Holding.query.filter(Holding.account_id.in_(ids), Holding.book_value.isnot(None))
         .update({'book_value': None}, synchronize_session=False))
    if n:
        db.session.commit()
        log.info('Migrated: cleared book value on %d holding(s) in registered accounts', n)


def backfill_trade_dates():
    """Trades recorded before trade_date existed: use the day they were recorded. The
    superficial-loss window counts from trade_date. Idempotent."""
    from models import RebalanceTransaction as T
    rows = T.query.filter(T.executed.is_(True), T.trade_date.is_(None), T.executed_at.isnot(None)).all()
    for t in rows:
        t.trade_date = t.executed_at.date()
    if rows:
        db.session.commit()
        log.info('Migrated: set trade date on %d previously executed trade(s)', len(rows))


def convert_security_preferences():
    """Turn the old Securities-page settings (SecurityPreference) into buying orders, then
    delete them. Per portfolio, with a note of what was done (Portfolio.buying_order_notice):

    * Restricted (only these accounts), in a class on its own: the class gets a buying order
      for every account type it has. Each type lists the class's securities allowed in at
      least one account of that type, most held in that type first (then in the portfolio,
      then by ticker) – close to what topping up chose before. A security allowed in only
      some accounts of a type is now allowed in all of them (noted).
    * Restricted, in a class that's in a group: taken off the group's order for account
      types where no account allowed it.
    * Prioritized: dropped (noted). Unrestricted: nothing to convert.
    A class that already has a buying order of its own is left as it is."""
    import json
    from models import (Account, AllocationGroupMember, ClassAccountPreference, GroupAccountPreference, Portfolio,
                        Security, SecurityPreference)
    if 'security_preferences' not in inspect(db.engine).get_table_names():
        return
    rows = SecurityPreference.query.all()
    if not rows:
        return
    by_portfolio: dict[int, list] = {}
    for r in rows:
        by_portfolio.setdefault(r.portfolio_id, []).append(r)
    for pid, prefs in by_portfolio.items():
        portfolio = db.session.get(Portfolio, pid) if pid is not None else None
        if portfolio is None:
            continue
        accounts = Account.query.filter_by(portfolio_id=pid).all()
        type_of = {a.id: (a.account_type or '').strip() or 'Other' for a in accounts}
        types = sorted(set(type_of.values()))
        accounts_of = {t: [a for a in accounts if type_of[a.id] == t] for t in types}
        value = {}
        for a in accounts:
            for h in a.holdings:
                v = h.quantity * (h.security.last_price or h.price or 0.0)
                value[(type_of[a.id], h.security_id)] = value.get((type_of[a.id], h.security_id), 0.0) + v
                value[(None, h.security_id)] = value.get((None, h.security_id), 0.0) + v
        restricted = {r.security_id: {i for i in ((r.account_config or {}).get('allowed') or []) if i in type_of}
                      for r in prefs if r.restriction_type == 'restricted_to_accounts' and r.security is not None}
        prioritized = sorted(r.security.ticker for r in prefs
                             if r.restriction_type == 'prioritized_accounts' and r.security is not None)
        group_of = {m.asset_class_id: m.group for m in AllocationGroupMember.query.all()
                    if m.group is not None and m.group.portfolio_id == pid}
        notes = []

        def partly(sec, allowed, t):
            names = [a.name for a in accounts_of[t] if a.id in allowed]
            if names and len(names) < len(accounts_of[t]):
                notes.append(f'{sec.ticker} was allowed in only some {t} accounts ({", ".join(names)}); a buying order '
                             f'is per account type, so it can now be bought in every {t} account.')

        classes = {}
        for sec_id in restricted:
            sec = db.session.get(Security, sec_id)
            if sec is not None and sec.asset_class_id is not None:
                classes.setdefault(sec.asset_class_id, []).append(sec)
        for k, secs in sorted(classes.items()):
            group = group_of.get(k)
            if group is not None:
                for sec in secs:
                    allowed = restricted[sec.id]
                    for t in types:
                        if not any(a.id in allowed for a in accounts_of[t]):
                            gone = GroupAccountPreference.query.filter_by(group_id=group.id, account_type=t,
                                                                          security_id=sec.id).all()
                            for g in gone:
                                db.session.delete(g)
                                notes.append(f'{sec.ticker} was restricted to other accounts, so it was taken off '
                                             f'{group.name}\'s buying order for {t} accounts.')
                        else:
                            partly(sec, allowed, t)
                db.session.flush()
                for t in types:                                     # close the gaps in the ranks
                    left = GroupAccountPreference.query.filter_by(group_id=group.id, account_type=t) \
                                                       .order_by(GroupAccountPreference.rank).all()
                    for n, g in enumerate(left, 1):
                        g.rank = -n
                    db.session.flush()
                    for g in left:
                        g.rank = -g.rank
                continue
            ac = secs[0].asset_class
            if ac.buying_order:
                continue
            members = [s for s in Security.query.filter_by(portfolio_id=pid, asset_class_id=k).all()
                       if s.buy_status != 'closed']
            lines = []
            for t in types:
                ok = [s for s in members if s.id not in restricted
                      or any(a.id in restricted[s.id] for a in accounts_of[t])]
                ok.sort(key=lambda s: (-value.get((t, s.id), 0.0), -value.get((None, s.id), 0.0), s.ticker))
                for n, s in enumerate(ok, 1):
                    db.session.add(ClassAccountPreference(asset_class_id=k, account_type=t, rank=n, security_id=s.id))
                lines.append(f'{t}: ' + (', then '.join(s.ticker for s in ok) if ok else 'nothing'))
                for s in secs:
                    partly(s, restricted[s.id], t)
            notes.insert(0, f'{ac.name} (from the restriction on {", ".join(sorted(s.ticker for s in secs))}): '
                            + '; '.join(lines) + '.')
        if prioritized:
            notes.append(f'The Prioritized setting on {", ".join(prioritized)} no longer exists and was dropped.')
        for r in prefs:
            db.session.delete(r)
        if notes:
            old = json.loads(portfolio.buying_order_notice) if portfolio.buying_order_notice else []
            portfolio.buying_order_notice = json.dumps(old + notes)
        log.info('Migrated: converted %d security preference(s) of portfolio %s into buying orders', len(prefs), pid)
    db.session.commit()


def drop_dead_columns():
    """Remove columns the app no longer uses (see DROPPED_COLUMNS). Uses ALTER TABLE …
    DROP COLUMN (SQLite 3.35+, PostgreSQL). If the database can't, the column is simply
    left in place – harmless, since nothing reads it."""
    # Earlier steps may have left the ORM session in an open read transaction; on SQLite
    # that lock blocks ALTER TABLE ("database is locked"). Close it first.
    db.session.commit()
    db.session.remove()
    insp = inspect(db.engine)
    tables = set(insp.get_table_names())
    for table, column in DROPPED_COLUMNS:
        if table not in tables or column not in {c['name'] for c in insp.get_columns(table)}:
            continue
        try:
            with db.engine.begin() as conn:
                conn.execute(text(f'ALTER TABLE {table} DROP COLUMN {column}'))
            log.info('Migrated: dropped unused column %s.%s', table, column)
        except Exception as exc:                       # pragma: no cover – old SQLite
            log.warning('Could not drop unused column %s.%s (%s); leaving it in place', table, column, exc)
