import os
import sys
import json
import logging
from urllib.parse import urlparse
from flask import Flask, render_template, redirect, url_for, request, jsonify, flash, session, g, abort
from flask_login import LoginManager, login_required, current_user
from extensions import db
from datetime import date, datetime
from collections import defaultdict
from sqlalchemy import inspect

log = logging.getLogger(__name__)

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
_secret = os.getenv('SECRET_KEY')
if not _secret:
    raise RuntimeError("SECRET_KEY environment variable must be set before starting.")

app.config['SECRET_KEY'] = _secret
app.config['SQLALCHEMY_DATABASE_URI'] = os.getenv('DATABASE_URL', 'sqlite:///data/portfolio.db')
app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
app.config['SESSION_COOKIE_SECURE'] = os.getenv('FLASK_ENV') == 'production'
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'

db.init_app(app)

from models import User, Portfolio, Account, Holding, Security, BOOK_VALUE_STALE_DAYS
from models import (BUY_OPEN, BUY_STATUSES, AllocationGroup, AllocationGroupMember, ClassAccountPreference,
                    GroupAccountPreference, PlanOverride, Withdrawal)
from models import SecurityAllocation
from models import Target, AssetClass, ExchangeRate, RebalanceTransaction, PendingRedemption, TaxYear, SettingChange
from models import AdvisorReview, AdvisorProposal
import migrations
from auth import auth_bp, init_oauth
from services.fx import get_exchange_rates
from services.portfolio import calculate_portfolio_allocation
from services.prices import (
    PriceSheetError, fetch_prices_from_user_sheet, match_prices_across_portfolios, set_security_price,
    sheet_coverage, sheet_name_for, sheet_rows_for,
    reuse_price_elsewhere,
)
from rebalancer import generate_plan
from services.spending import summary as spending_summary
from services import profile as tax_profile
from services import tax as tax_rules
from services import changelog
from services import advisor
from services.db_guard import check_database_present
from services.money import fmt_money
from services.entry import (
    ACCOUNT_TYPES, CURRENCIES, NON_REGISTERED_ACCOUNT_TYPES, REGISTERED_ACCOUNT_TYPES, EntryError, lookup_elsewhere, parse_amount,
    parse_holding_rows, registered_flag, resolve_security, save_holding_rows, find_security, suggest_currency,
    upsert_holding,
)
from services.groups import (account_type_key, class_order_warnings, class_types_to_show, group_warnings,
                             grouped_class_ids, groups_of, planning_rows, save_class_order, save_group, single_targets,
                             total_target, types_to_show)
from services.price_review import apply_review, describe, due_items, max_age_days
from services.fx import BocRateError, boc_rate, convert_to_base

for handler in logging.root.handlers[:]:
    logging.root.removeHandler(handler)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
)

# ---------------------------------------------------------------------------
# Flask-Login
# ---------------------------------------------------------------------------
login_manager = LoginManager()
login_manager.init_app(app)
login_manager.login_view = 'auth.login'
login_manager.login_message = 'Please log in to access this page.'
login_manager.login_message_category = 'info'

@login_manager.user_loader
def load_user(user_id):
    return db.session.get(User, int(user_id))

init_oauth(app)
app.register_blueprint(auth_bp, url_prefix='/auth')

# ---------------------------------------------------------------------------
# Active portfolio
# ---------------------------------------------------------------------------
# One login can manage several fully separate portfolios (e.g. yours and your
# spouse's). Every page works on the "active" one, kept in the session. All data
# access goes through current_portfolio(), and anything addressed by id is checked
# against it with _require(), so one portfolio's rows can never leak into another.
def current_portfolio():
    if 'portfolio' in g:
        return g.portfolio
    p = None
    pid = session.get('portfolio_id')
    if pid:
        p = Portfolio.query.filter_by(id=pid, user_id=current_user.id).first()
    if p is None:
        p = Portfolio.query.filter_by(user_id=current_user.id).order_by(Portfolio.id).first()
    if p is None:                                   # brand-new login
        p = migrations.new_default_portfolio(current_user)
        db.session.add(p)
        db.session.commit()
    session['portfolio_id'] = p.id
    g.portfolio = p
    return p


@app.before_request
def _changelog_before():
    """Snapshot the active portfolio's settings before any POST (see services/changelog.py)."""
    if request.method != 'POST' or not current_user.is_authenticated:
        return
    try:
        P = current_portfolio()
        g.changelog = (P.id, changelog.snapshot(P))
    except Exception:                       # never let the log get in the way of a request
        log.exception('change log: snapshot before failed')
        db.session.rollback()


@app.after_request
def _changelog_after(response):
    """…and log what the POST changed, once it has committed."""
    before = g.pop('changelog', None)
    if before is None or response.status_code >= 400:
        return response
    try:
        pid, snap = before
        db.session.rollback()               # drop anything the view left uncommitted
        db.session.expire_all()
        P = db.session.get(Portfolio, pid)
        if P is not None and changelog.record(P, snap, changelog.snapshot(P), source=g.get('changelog_source', 'form')):
            db.session.commit()
    except Exception:
        log.exception('change log: recording failed')
        db.session.rollback()
    return response


def _require(obj):
    """404 unless *obj* exists and belongs to the active portfolio."""
    if obj is None:
        abort(404)
    pid = obj.account.portfolio_id if isinstance(obj, Holding) else obj.portfolio_id
    if pid != current_portfolio().id:
        abort(404)
    return obj


def _get(model, obj_id):
    try:
        obj = db.session.get(model, int(obj_id))
    except (TypeError, ValueError):
        obj = None
    return _require(obj)


def _p_accounts():
    return Account.query.filter_by(portfolio_id=current_portfolio().id).order_by(Account.name).all()


def _p_asset_classes():
    return AssetClass.query.filter_by(portfolio_id=current_portfolio().id).order_by(AssetClass.name.asc()).all()


def _p_securities():
    return Security.query.filter_by(portfolio_id=current_portfolio().id).order_by(Security.ticker.asc()).all()


@app.template_filter('money')
def _money_filter(value, ccy=None, decimals=2):
    """{{ x|money }} – base currency;  {{ x|money('USD') }};  {{ x|money(none, 0) }} – no cents."""
    base = current_portfolio().base_currency if current_user.is_authenticated else 'CAD'
    return fmt_money(value, ccy, base, decimals)


@app.context_processor
def _inject_portfolios():
    if not current_user.is_authenticated:
        return {}
    return {'active_portfolio': current_portfolio(),
            'all_portfolios': Portfolio.query.filter_by(user_id=current_user.id).order_by(Portfolio.id).all(),
            'account_types': ACCOUNT_TYPES,
            'registered_account_types': REGISTERED_ACCOUNT_TYPES,
            'non_registered_account_types': NON_REGISTERED_ACCOUNT_TYPES,
            'currencies': CURRENCIES,
            'nav_setup': setup_status(current_portfolio()),
            'price_status': {
                'as_of': current_user.prices_updated_at.isoformat() + 'Z' if current_user.prices_updated_at else None,
                'has_sheet': bool(current_user.price_sheet_id),
                'stale': prices_stale(current_user),
                'minutes': current_user.price_refresh_minutes if current_user.price_refresh_minutes is not None else 15,
                'gaps': price_sheet_gaps(current_user) if request.endpoint in _SHEET_GAP_PAGES else None,
                # Typed prices/values to check; the Rebalance page has the form itself.
                'review_due': len(due_items(current_portfolio())) if request.endpoint in ('dashboard', 'holdings') else 0,
            }}


# Pages that show the "missing from your price sheet" banner (_sheet_gaps.html).
_SHEET_GAP_PAGES = {'dashboard', 'holdings', 'rebalance', 'securities', 'settings'}


def price_sheet_gaps(user):
    """What the price sheet is missing, from the tickers seen at its last read (no sheet
    call). None when there's no sheet, it hasn't been read yet, or nothing is missing."""
    if not user.price_sheet_id or not user.price_sheet_snapshot:
        return None
    try:
        snap = json.loads(user.price_sheet_snapshot)
    except ValueError:
        return None
    securities = (Security.query.join(Portfolio, Security.portfolio_id == Portfolio.id)
                  .filter(Portfolio.user_id == user.id, Security.auto_update_price.is_(True)).all())
    cov = sheet_coverage(snap.get('tickers', []), snap.get('priced', []), securities)
    if not (cov['missing'] or cov['no_price'] or cov['orphans']):
        return None
    return {'missing': [s.ticker for s in cov['missing']],
            'rows': sheet_rows_for(cov['missing']),
            'no_price': [{'ticker': s.ticker, 'row': row} for s, row in cov['no_price']],
            'orphans': cov['orphans']}


def setup_status(P):
    """What's still missing before a plan can be generated – drives the dashboard
    checklist and the quick-start wizard."""
    accounts = Account.query.filter_by(portfolio_id=P.id).all()
    holdings = [h for a in accounts for h in a.holdings]
    total = total_target(P)
    unpriced = sorted({h.security.ticker for h in holdings if not (h.security and h.security.last_price)})
    steps = [
        {'key': 'accounts', 'label': 'Add your accounts', 'done': bool(accounts),
         'detail': f'{len(accounts)} account{"s" if len(accounts) != 1 else ""}'},
        {'key': 'holdings', 'label': 'Enter holdings and cash', 'done': bool(holdings) or
         any((a.cash_balance or 0) > 0 or (a.cash_alt or 0) > 0 for a in accounts),
         'detail': f'{len(holdings)} holding{"s" if len(holdings) != 1 else ""}'},
        {'key': 'prices', 'label': 'Price every security', 'done': bool(holdings) and not unpriced,
         'detail': ('Missing: ' + ', '.join(unpriced[:6])) if unpriced else 'All priced'},
        {'key': 'targets', 'label': 'Set target allocation', 'done': abs(total - 100) < 0.01,
         'detail': f'Targets add up to {total:g}%'},
    ]
    return {'steps': steps, 'complete': all(s['done'] for s in steps),
            'done_count': sum(s['done'] for s in steps)}


# ---------------------------------------------------------------------------
# Routes – General
# ---------------------------------------------------------------------------
@app.route('/')
def index():
    if current_user.is_authenticated:
        return redirect(url_for('dashboard'))
    return render_template('index.html')


@app.route('/dashboard')
@login_required
def dashboard():
    P = current_portfolio()
    accounts = _p_accounts()
    exchange_rates = get_exchange_rates(P)
    allocation, allocation_pct, total_value = calculate_portfolio_allocation(P, exchange_rates)
    return render_template(
        'dashboard.html',
        user=current_user,
        accounts=accounts,
        total_value=total_value,
        allocation=allocation,
        allocation_pct=allocation_pct,
        exchange_rates=exchange_rates,
        base_currency=P.base_currency,
        status=setup_status(P),
        allocation_rows=sorted(planning_rows(P, allocation, allocation_pct), key=lambda r: -r['target']),
        band=P.balanced_threshold if P.balanced_threshold is not None else 0.5,
        plan=_plan_summary(),
        spending=_spending_with_holdings(P, exchange_rates),
        tax=tax_profile.summary(P, app_gains_in(P, date.today().year)),
    )


def app_gains_in(P, year):
    """Net capital gains realised in `year` by trades and redemptions recorded in this app
    (taxable accounts only; base currency)."""
    total = 0.0
    for t in RebalanceTransaction.query.filter(RebalanceTransaction.portfolio_id == P.id,
                                               RebalanceTransaction.executed.is_(True),
                                               RebalanceTransaction.realized_gain.isnot(None)):
        day = t.trade_date or (t.executed_at.date() if t.executed_at else None)
        if day is not None and day.year == year:
            total += t.realized_gain
    return total


def _spending_with_holdings(P, fx):
    """The spending-tier summary plus what's held in T2 (tagged) and T3 (rest of the group)."""
    out = spending_summary(P)
    if out is None:
        return None
    from services.spending import t2_group
    g, tagged, _ = t2_group(P)
    out['t2_held'] = out['t3_held'] = None
    if g is not None:
        base = P.base_currency or 'CAD'
        ids, t2 = {m.asset_class_id for m in g.members}, {s.id for s in tagged}
        out['t2_held'] = out['t3_held'] = 0.0
        for a in P.accounts:
            for h in a.holdings:
                s = h.security
                if s is None or s.is_hybrid or s.asset_class_id not in ids or not s.last_price:
                    continue
                v = convert_to_base(h.quantity * s.last_price, s.currency or base, base, fx)
                out['t2_held' if s.id in t2 else 't3_held'] += v
    return out


# ---------------------------------------------------------------------------
# Routes – Accounts
# ---------------------------------------------------------------------------
@app.route('/accounts')
@login_required
def accounts():
    return render_template('accounts.html', accounts=_p_accounts(),
                           exchange_rates=get_exchange_rates(current_portfolio()))


@app.route('/accounts/add', methods=['POST'])
@login_required
def add_account():
    name = request.form.get('name', '').strip()
    if not name:
        flash('Account name is required', 'error')
        return redirect(url_for('accounts'))
    account = Account(
        user_id=current_user.id,
        portfolio_id=current_portfolio().id,
        name=name,
        account_type=request.form.get('account_type') or None,
        currency=request.form.get('currency', 'CAD'),
        is_registered=registered_flag(request.form.get('account_type'), request.form.get('is_registered')),
    )
    db.session.add(account)
    db.session.commit()
    flash(f'Account "{name}" added.', 'success')
    return redirect(url_for('accounts'))


@app.route('/accounts/<int:account_id>/edit', methods=['POST'])
@login_required
def edit_account(account_id):
    account = _get(Account, account_id)
    name = request.form.get('name', '').strip()
    if not name:
        flash('Account name is required', 'error')
        return redirect(url_for('accounts'))
    was_registered = bool(account.is_registered)
    account.name = name
    account.account_type = request.form.get('account_type') or None
    account.currency = request.form.get('currency', account.currency or 'CAD')
    account.is_registered = registered_flag(account.account_type, request.form.get('is_registered'))
    cleared = 0
    if account.is_registered and not was_registered:
        for h in account.holdings:          # ACB has no meaning once sheltered
            if h.book_value is not None:
                h.book_value, cleared = None, cleared + 1
    db.session.commit()
    flash(f'Account "{name}" saved.' + (f' Cleared book value on {cleared} holding(s) – not tracked in '
                                         'registered accounts.' if cleared else ''), 'success')
    if was_registered and not account.is_registered and account.holdings:
        flash(f'{name} is now taxable: enter the book value (ACB) of its {len(account.holdings)} holding(s) on the '
              'Holdings page, or the rebalancer will treat any sale there as all gain.', 'warning')
    return redirect(url_for('accounts'))


@app.route('/accounts/<int:account_id>/delete', methods=['POST'])
@login_required
def delete_account(account_id):
    account = _get(Account, account_id)
    # No FK cascade from transactions to accounts – remove them explicitly.
    RebalanceTransaction.query.filter_by(account_id=account.id).delete()
    PendingRedemption.query.filter_by(account_id=account.id).delete()
    from models import SecurityReplacement
    SecurityReplacement.query.filter_by(account_id=account.id).delete()
    PlanOverride.query.filter_by(account_id=account.id).delete()
    Withdrawal.query.filter_by(account_id=account.id).update({'account_id': None})
    P = account.portfolio
    if P is not None and P.withdrawal_account_id == account.id:
        P.withdrawal_account_id = None
    db.session.delete(account)
    db.session.commit()
    flash(f'Account "{account.name}" deleted successfully', 'success')
    return redirect(url_for('accounts'))


@app.route('/accounts/<int:account_id>/cash', methods=['POST'])
@login_required
def update_cash_balance(account_id):
    account = _get(Account, account_id)
    try:
        cash = parse_amount(request.form.get('cash_balance'), 'Cash balance')
        alt = parse_amount(request.form.get('cash_alt'), f'{account.alt_currency} cash') \
            if 'cash_alt' in request.form else None
    except EntryError as exc:
        flash(str(exc), 'error')
        return redirect(url_for('holdings'))
    if cash is not None or alt is not None:
        if cash is not None:
            account.cash_balance = cash
        if alt is not None:
            account.cash_alt = alt
        db.session.commit()
        flash(f'Updated cash balance for {account.name}', 'success')
    return redirect(url_for('holdings'))


# ---------------------------------------------------------------------------
# Routes – Holdings
# ---------------------------------------------------------------------------
@app.route('/holdings')
@login_required
def holdings():
    P = current_portfolio()
    exchange_rates = get_exchange_rates(P)
    all_holdings = (
        db.session.query(Holding)
        .join(Account)
        .outerjoin(Security)
        .filter(Account.portfolio_id == P.id)
        .order_by(Account.name.asc(), Security.ticker.asc())
        .all()
    )
    return render_template(
        'holdings.html',
        holdings=all_holdings,
        accounts=_p_accounts(),
        exchange_rates=exchange_rates,
        **_entry_context(),
    )


@app.route('/holdings/add', methods=['POST'])
@login_required
def add_holding():
    """Add holdings to one account. Rows are entered by ticker; a ticker that isn't a
    security yet is created on the spot (with its asset class if that's new too).
    The older single-holding form (security_id + quantity) is still accepted."""
    P = current_portfolio()
    account_id = request.form.get('account_id')
    if not account_id:
        flash('Choose an account first.', 'error')
        return redirect(url_for('holdings'))
    account = _get(Account, account_id)
    if 'h_ticker[]' in request.form:
        rows = parse_holding_rows(request.form, 'h')
    else:
        security_id = request.form.get('security_id')
        if not (security_id and request.form.get('quantity')):
            flash('Account, security, and quantity are required', 'error')
            return redirect(url_for('holdings'))
        sec = _get(Security, security_id)
        rows = [{'row': 1, 'ticker': sec.ticker, 'quantity': request.form.get('quantity', ''),
                 'book_value': request.form.get('book_value', ''), 'price': request.form.get('price', ''),
                 'name': '', 'asset_class': '', 'currency': ''}]
    if not rows:
        flash('Enter at least one holding.', 'error')
        return redirect(url_for('holdings'))
    try:
        summary = save_holding_rows(P, account, rows)
        db.session.commit()
    except EntryError as exc:
        db.session.rollback()
        flash(str(exc), 'error')
        return redirect(url_for('holdings'))
    _flash_holding_summary(account, summary)
    return redirect(url_for('holdings') + f'#account-{account.id}')


def _flash_holding_summary(account, summary):
    parts = []
    if summary['added']:
        parts.append(f"added {summary['added']} holding{'s' if summary['added'] != 1 else ''}")
    if summary['merged']:
        parts.append(f"topped up {summary['merged']} existing")
    msg = f'{account.name}: ' + ' and '.join(parts) + '.'
    if summary['new_securities']:
        msg += ' New securities: ' + ', '.join(summary['new_securities']) + '.'
    flash(msg, 'success')
    if summary['unpriced']:
        flash('No price yet for ' + ', '.join(sorted(set(summary['unpriced']))) +
              ' – run "Update prices" or type a price on the security.', 'warning')


@app.route('/holdings/<int:holding_id>/edit', methods=['GET', 'POST'])
@login_required
def edit_holding(holding_id):
    holding = _get(Holding, holding_id)
    if request.method == 'POST':
        holding.account_id = _get(Account, request.form.get('account_id')).id
        quantity = float(request.form.get('quantity', 0))
        if quantity != holding.quantity:
            holding.valued_at = datetime.utcnow()
        holding.quantity = quantity
        sec = _get(Security, request.form.get('security_id'))
        holding.security_id = sec.id
        new_price = float(request.form.get('price') or 0)
        if new_price > 0 and new_price != sec.last_price:
            set_security_price(sec, new_price)           # one price per security
        holding.price = sec.last_price or new_price
        holding.notes = request.form.get('notes')
        try:
            holding.broker_accounts = max(1, int(request.form.get('broker_accounts') or 1))
        except ValueError:
            holding.broker_accounts = 1
        book_value = request.form.get('book_value', '').strip()
        target = db.session.get(Account, holding.account_id)
        new_bv = float(book_value) if (book_value and not target.is_registered) else None
        as_of_raw = request.form.get('book_value_as_of', '').strip()
        try:
            as_of = date.fromisoformat(as_of_raw) if as_of_raw else None
        except ValueError:
            as_of = None
        if as_of and as_of > date.today():
            flash('The book value date can\'t be in the future.', 'error')
            return redirect(url_for('edit_holding', holding_id=holding.id))
        if new_bv is None:
            holding.book_value_as_of = None
        elif as_of:
            holding.book_value_as_of = as_of
        elif new_bv != holding.book_value or holding.book_value_as_of is None:
            holding.book_value_as_of = date.today()      # newly typed value, no date given → today
        holding.book_value = new_bv
        db.session.commit()
        flash('Holding updated successfully.', 'success')
        return redirect(url_for('holdings'))
    return render_template(
        'edit_holding.html',
        holding=holding,
        today=date.today().isoformat(),
        stale_days=BOOK_VALUE_STALE_DAYS,
        accounts=_p_accounts(),
        securities=_p_securities(),
        asset_classes=_p_asset_classes(),
    )


@app.route('/holdings/<int:holding_id>/delete', methods=['POST'])
@login_required
def delete_holding(holding_id):
    holding = _get(Holding, holding_id)
    ticker = holding.security.ticker
    db.session.delete(holding)
    db.session.commit()
    flash(f'Holding {ticker} deleted successfully', 'success')
    return redirect(url_for('holdings'))


def refresh_prices(user):
    """Read the user's price sheet once and apply it to every portfolio of theirs.
    Securities with auto-update off (private funds, typed prices) are left alone.
    Raises PriceSheetError. Returns a summary dict."""
    prices = fetch_prices_from_user_sheet(user)
    tickers = getattr(prices, 'tickers', None) or list(prices)
    candidates = (Security.query.join(Portfolio, Security.portfolio_id == Portfolio.id)
                  .filter(Portfolio.user_id == user.id, Security.auto_update_price.is_(True)).all())
    matched, unmatched = match_prices_across_portfolios(prices, candidates)
    by_id = {s.id: s for s in candidates}
    for sec_id, price in matched.items():
        set_security_price(by_id[sec_id], price, propagate=False)
    # Names from the sheet's optional column C fill in only names nobody has typed.
    names = getattr(prices, 'names', None) or {}
    named = set()
    if names:
        name_matches, _ = match_prices_across_portfolios(names, candidates)
        for sec_id, name in name_matches.items():
            if not (by_id[sec_id].name or '').strip():
                by_id[sec_id].name = name
                named.add(by_id[sec_id].ticker)
    user.prices_updated_at = datetime.utcnow()
    user.price_sheet_snapshot = json.dumps({'tickers': tickers, 'priced': list(prices), 'names': names})
    db.session.commit()
    return {'updated': len({by_id[i].ticker for i in matched}),
            'named': sorted(named),
            'portfolios': len({s.portfolio_id for s in candidates}),
            'missing': sorted({s.ticker for s in candidates if s.id not in matched}),
            'unmatched': sorted(unmatched)}


def prices_stale(user):
    """True when auto-refresh is on, a sheet is configured and the last read is older
    than the user's refresh interval."""
    minutes = user.price_refresh_minutes if user.price_refresh_minutes is not None else 15
    if minutes <= 0 or not user.price_sheet_id:
        return False
    last = user.prices_updated_at
    return last is None or (datetime.utcnow() - last).total_seconds() > minutes * 60


def _back(default='holdings'):
    """Redirect target: the page the request came from, if it's one of ours."""
    path = urlparse(request.referrer or '').path
    return path if path in _SWITCH_SAFE_PATHS else url_for(default)


@app.route('/update_prices', methods=['POST'])
@login_required
def update_prices():
    try:
        r = refresh_prices(current_user)
    except PriceSheetError as exc:
        flash(f'Price update failed: {exc}', 'error')
        return redirect(_back())
    flash(f"Updated prices for {r['updated']} securities"
          + (f" across {r['portfolios']} portfolios." if r['portfolios'] > 1 else '.')
          + (f" Filled in the name of {', '.join(r['named'])} from the sheet." if r.get('named') else ''), 'success')
    # Anything the sheet is missing is shown by _sheet_gaps.html on the page we return to.
    return redirect(_back())


@app.route('/api/prices/refresh-if-stale', methods=['POST'])
@login_required
def api_refresh_prices_if_stale():
    """Called in the background by the Dashboard and Rebalance pages."""
    if not prices_stale(current_user):
        return jsonify({'refreshed': False})
    try:
        r = refresh_prices(current_user)
    except PriceSheetError as exc:
        db.session.rollback()
        return jsonify({'refreshed': False, 'error': str(exc)})
    return jsonify({'refreshed': True, 'updated': r['updated'],
                    'as_of': current_user.prices_updated_at.isoformat() + 'Z'})


# ---------------------------------------------------------------------------
# Routes – Quick start wizard
# ---------------------------------------------------------------------------
# Accounts → holdings & cash (one account at a time, securities created inline)
# → targets → done. Every step saves as it goes, so leaving half-way loses nothing,
# and the wizard can be re-run any time to add more.
def _entry_context():
    P = current_portfolio()
    secs = _p_securities()
    return {
        'securities': secs,
        'asset_classes': _p_asset_classes(),
        'known_securities': {s.ticker.upper(): {'ticker': s.ticker, 'name': s.name or '', 'currency': s.currency,
                                                'asset_class': s.asset_class.name if s.asset_class else '',
                                                'price': s.last_price} for s in secs},
        'base_currency': P.base_currency or 'CAD',
    }


@app.route('/setup')
@login_required
def setup():
    status = setup_status(current_portfolio())
    first_open = next((st['key'] for st in status['steps'] if not st['done']), None)
    if first_open == 'accounts':
        return redirect(url_for('setup_accounts'))
    if first_open in ('holdings', 'prices'):
        return redirect(url_for('setup_holdings'))
    if first_open == 'targets':
        return redirect(url_for('setup_targets'))
    return redirect(url_for('setup_done'))


@app.route('/setup/accounts', methods=['GET', 'POST'])
@login_required
def setup_accounts():
    P = current_portfolio()
    if request.method == 'POST':
        names = request.form.getlist('a_name[]')
        types = request.form.getlist('a_type[]')
        ccys = request.form.getlist('a_currency[]')
        regs = request.form.getlist('a_registered[]')
        created = []
        for i, name in enumerate(names):
            name = name.strip()
            if not name:
                continue
            atype = (types[i] if i < len(types) else '') or None
            ccy = ccys[i] if i < len(ccys) and ccys[i] in CURRENCIES else (P.base_currency or 'CAD')
            acc = Account(user_id=current_user.id, portfolio_id=P.id, name=name, account_type=atype, currency=ccy,
                          is_registered=registered_flag(atype, regs[i] if i < len(regs) else ''))
            db.session.add(acc)
            created.append(acc)
        db.session.commit()
        if created:
            flash(f'Added {len(created)} account{"s" if len(created) != 1 else ""}: '
                  + ', '.join(a.name for a in created) + '.', 'success')
        if not _p_accounts():
            flash('Add at least one account to continue.', 'error')
            return redirect(url_for('setup_accounts'))
        if request.form.get('next') == 'stay':
            return redirect(url_for('setup_accounts'))
        return redirect(url_for('setup_holdings'))   # first account that's still empty
    return render_template('setup_accounts.html', step='accounts', accounts=_p_accounts(),
                           status=setup_status(P))


@app.route('/setup/holdings', methods=['GET'])
@app.route('/setup/holdings/<int:account_id>', methods=['GET', 'POST'])
@login_required
def setup_holdings(account_id=None):
    P = current_portfolio()
    account = _get(Account, account_id) if account_id is not None else None
    accounts = _p_accounts()
    if not accounts:
        return redirect(url_for('setup_accounts'))
    if account is None:
        empty = next((a for a in accounts if not a.holdings), accounts[0])
        return redirect(url_for('setup_holdings', account_id=empty.id))
    # Next: the following account in the list, else any earlier one that's still empty.
    idx = [a.id for a in accounts].index(account.id)
    nxt = accounts[idx + 1] if idx + 1 < len(accounts) else next(
        (a for a in accounts[:idx] if not a.holdings and not a.cash_balance), None)
    if request.method == 'POST':
        try:
            cash = parse_amount(request.form.get('cash_balance'), 'Cash balance')
            rows = parse_holding_rows(request.form, 'h')
            summary = save_holding_rows(P, account, rows) if rows else None
            if cash is not None:
                account.cash_balance = cash
            db.session.commit()
        except EntryError as exc:
            db.session.rollback()
            flash(str(exc), 'error')
            return render_template('setup_holdings.html', step='holdings', account=account, accounts=accounts,
                                   next_account=nxt, status=setup_status(P), posted=request.form,
                                   unheld=_unheld_securities(), **_entry_context())
        if summary:
            _flash_holding_summary(account, summary)
        if request.form.get('next') == 'stay':
            return redirect(url_for('setup_holdings', account_id=account.id))
        if nxt:
            return redirect(url_for('setup_holdings', account_id=nxt.id))
        return redirect(url_for('setup_targets'))
    return render_template('setup_holdings.html', step='holdings', account=account, accounts=accounts,
                           next_account=nxt, status=setup_status(P), posted=None, unheld=_unheld_securities(),
                           **_entry_context())


def _unheld_securities():
    """Securities in this portfolio that no account holds yet – things to buy."""
    return [s for s in _p_securities() if not s.holdings]


@app.route('/setup/holdings/<int:account_id>/security', methods=['POST'])
@login_required
def setup_add_security(account_id):
    """Quick start, step 2: add a security you don't hold yet (e.g. the fund for a new
    asset class), so the rebalancer has something to buy. No holding is created."""
    P = current_portfolio()
    account = _get(Account, account_id)
    back = redirect(url_for('setup_holdings', account_id=account.id) + '#to-buy')
    ticker = (request.form.get('ticker') or '').strip()
    existing = find_security(P, ticker) if ticker else None
    if existing:
        flash(f'{existing.ticker} is already one of your securities.', 'info')
        return back
    # Blank fields fall back to the same ticker in another of your portfolios, then the sheet.
    other = lookup_elsewhere(current_user.id, ticker) if ticker else None
    name = ((request.form.get('name') or '').strip() or (other.name if other else None)
            or _sheet_name(current_user, ticker))
    ac_name = ((request.form.get('asset_class_name') or '').strip()
               or (other.asset_class.name if other and other.asset_class else ''))
    try:
        price = parse_amount(request.form.get('price'), 'Price', minimum=0)
        sec, _ = resolve_security(P, ticker, name=name, asset_class_name=ac_name,
                                  currency=request.form.get('currency'), price=price,
                                  default_currency=account.currency or P.base_currency or 'CAD')
        db.session.commit()
    except EntryError as exc:
        db.session.rollback()
        flash(str(exc), 'error')
        return back
    ac = sec.asset_class.name if sec.asset_class else ''
    flash(f'Added {sec.ticker} ({ac}). It has no holdings yet; the rebalancer can buy it.', 'success')
    if not sec.last_price:
        flash(f'No price yet for {sec.ticker} – add it to your price sheet or type a price.', 'warning')
    return back


@app.route('/setup/targets', methods=['GET', 'POST'])
@login_required
def setup_targets():
    P = current_portfolio()
    if request.method == 'POST':
        existing = {t.asset_class_id: t for t in Target.query.filter_by(portfolio_id=P.id).all()}
        grouped = grouped_class_ids(P)            # their target is the group's (Settings)
        try:
            for ac in _p_asset_classes():
                raw = request.form.get(f't_{ac.id}')
                if raw is None or ac.id in grouped:
                    continue
                pct = parse_amount(raw, f'Target for {ac.name}', minimum=0)
                t = existing.get(ac.id)
                if pct is None:
                    if t:
                        db.session.delete(t)
                elif t:
                    t.target_percentage = pct
                else:
                    db.session.add(Target(user_id=current_user.id, portfolio_id=P.id, asset_class_id=ac.id,
                                          target_percentage=pct))
            for name, raw in zip(request.form.getlist('new_ac_name[]'), request.form.getlist('new_ac_pct[]')):
                if not name.strip():
                    continue
                from services.entry import find_or_create_asset_class
                ac = find_or_create_asset_class(P, name)
                if ac.id in grouped:
                    raise EntryError(f'{ac.name} is part of a group, which has the target. Change it in Settings.')
                pct = parse_amount(raw, f'Target for {ac.name}', minimum=0) or 0.0
                t = Target.query.filter_by(portfolio_id=P.id, asset_class_id=ac.id).first()
                if t:
                    t.target_percentage = pct
                else:
                    db.session.add(Target(user_id=current_user.id, portfolio_id=P.id, asset_class_id=ac.id,
                                          target_percentage=pct))
            db.session.commit()
        except EntryError as exc:
            db.session.rollback()
            flash(str(exc), 'error')
            return redirect(url_for('setup_targets'))
        total = total_target(P)
        if abs(total - 100) > 0.01:
            flash(f'Targets saved, but they add up to {total:g}% – they need to total 100% before you rebalance.',
                  'warning')
            return redirect(url_for('setup_targets'))
        flash('Targets saved.', 'success')
        return redirect(url_for('setup_done'))
    fx = get_exchange_rates(P)
    _, alloc_pct, total_value = calculate_portfolio_allocation(P, fx)
    targets = {t.asset_class_id: t.target_percentage for t in Target.query.filter_by(portfolio_id=P.id).all()}
    rows = [{'ac': ac, 'current': alloc_pct.get(ac.id, 0.0), 'target': targets.get(ac.id),
             'n_securities': len({s.id for s in ac.securities if not s.is_hybrid}
                                 | {a.security_id for a in ac.allocations})}
            for ac in _p_asset_classes() if ac.id not in grouped_class_ids(P)]
    rows.sort(key=lambda r: -r['current'])
    return render_template('setup_targets.html', step='targets', rows=rows,
                           groups=[r for r in planning_rows(P, None, alloc_pct) if r['group_id']], total_value=total_value,
                           base_currency=P.base_currency, status=setup_status(P))


@app.route('/setup/done')
@login_required
def setup_done():
    P = current_portfolio()
    return render_template('setup_done.html', step='done', status=setup_status(P), accounts=_p_accounts())


@app.route('/api/securities/lookup')
@login_required
def api_security_lookup():
    """Is this ticker already a security here? If not, what do your other portfolios
    know about it? Used to pre-fill the new-security fields while entering holdings."""
    P = current_portfolio()
    ticker = (request.args.get('ticker') or '').strip()
    if not ticker:
        return jsonify({'found': None})
    sec = find_security(P, ticker)
    where = 'here'
    if sec is None:
        sec = lookup_elsewhere(current_user.id, ticker)
        where = 'elsewhere'
    if sec is None:
        out = {'found': None, 'currency': suggest_currency(ticker, request.args.get('currency') or
                                                           P.base_currency or 'CAD')}
        name = _sheet_name(current_user, ticker)     # already in the price sheet → its name
        if name:
            out['name'] = name
        return jsonify(out)
    return jsonify({'found': where, 'ticker': sec.ticker, 'name': sec.name or '', 'currency': sec.currency,
                    'asset_class': sec.asset_class.name if sec.asset_class else '', 'price': sec.last_price})


def _sheet_name(user, ticker):
    """The name column C of the price sheet gave this ticker at the last read (no sheet call)."""
    try:
        names = json.loads(user.price_sheet_snapshot or '{}').get('names') or {}
    except ValueError:
        return None
    return sheet_name_for(ticker, names)


# ---------------------------------------------------------------------------
# Routes – Targets
# ---------------------------------------------------------------------------
@app.route('/targets')
@login_required
def targets():
    P = current_portfolio()
    grouped = grouped_class_ids(P)
    return render_template(
        'targets.html',
        targets=single_targets(P),
        groups=[r for r in planning_rows(P) if r['group_id']],
        total=total_target(P),
        accounts=_p_accounts(),
        asset_classes=[ac for ac in _p_asset_classes() if ac.id not in grouped],
    )


def _grouped_class_refused():
    db.session.rollback()
    flash('That asset class is part of a group, which has the target. Change it in Settings, Asset class groups.', 'error')
    return redirect(url_for('targets'))


@app.route('/targets/update', methods=['POST'])
@login_required
def update_targets():
    P = current_portfolio()
    action = request.form.get('action')
    if action == 'add':
        asset_class_id = request.form.get('asset_class_id')
        if asset_class_id == 'new':
            name = request.form.get('new_asset_class_name', '').strip()
            if not name:
                flash('Asset class name is required', 'danger')
                return redirect(url_for('targets'))
            ac = AssetClass.query.filter_by(portfolio_id=P.id, name=name).first()
            if ac is None:
                ac = AssetClass(portfolio_id=P.id, name=name)
                db.session.add(ac)
                db.session.flush()
            asset_class_id = ac.id
        else:
            asset_class_id = _get(AssetClass, asset_class_id).id
        if asset_class_id in grouped_class_ids(P):
            return _grouped_class_refused()
        db.session.add(Target(
            user_id=current_user.id,
            portfolio_id=P.id,
            asset_class_id=asset_class_id,
            target_percentage=float(request.form.get('percentage', 0)),
        ))
        db.session.commit()
        flash('Target added successfully!', 'success')
    elif action == 'update':
        target = _get(Target, request.form.get('target_id'))
        ac_id = _get(AssetClass, request.form.get('asset_class_id')).id
        if ac_id in grouped_class_ids(P):
            return _grouped_class_refused()
        target.asset_class_id = ac_id
        target.target_percentage = float(request.form.get('percentage', 0))
        db.session.commit()
        flash('Target updated successfully!', 'success')
    elif action == 'delete':
        target = _get(Target, request.form.get('target_id'))
        db.session.delete(target)
        db.session.commit()
        flash('Target deleted successfully!', 'success')
    return redirect(url_for('targets'))


# ---------------------------------------------------------------------------
# Routes – Securities
# ---------------------------------------------------------------------------
@app.route('/securities')
@login_required
def securities():
    P = current_portfolio()
    all_securities = (
        db.session.query(Security)
        .outerjoin(AssetClass)
        .filter(Security.portfolio_id == P.id)
        .order_by(AssetClass.name.asc(), Security.ticker.asc())
        .all()
    )
    # Phase-outs: which securities each one is moving into, across accounts.
    phase_targets = {}
    phasing = [s for s in all_securities if s.is_phasing_out]
    if phasing:
        from rebalancer import _buy_levels, replacement_map
        accounts = _p_accounts()
        levels = _buy_levels(P, accounts, all_securities)
        for s in phasing:
            m = replacement_map(P, s, accounts, all_securities, levels)
            phase_targets[s.id] = sorted({new.ticker for new, problem in m.values() if new and not problem})
    return render_template(
        'securities.html',
        securities=all_securities,
        phase_targets=phase_targets,
        buy_where=_buy_where(P),
        asset_classes=_p_asset_classes(),
    )


@app.route('/securities/add', methods=['GET', 'POST'])
@login_required
def add_security():
    P = current_portfolio()
    if request.method == 'POST':
        ticker = request.form.get('ticker', '').strip()
        mix, problem = _mix_from_form()
        asset_class_id = max(mix, key=mix.get) if mix else _asset_class_from_form()
        if problem:
            db.session.rollback()          # the lookups may have created a class
            flash(problem, 'error')
        elif not ticker:
            flash('Ticker is required', 'error')
        elif not asset_class_id:
            flash('Choose an asset class, or enter a split across several.', 'error')
        elif _ticker_taken(P.id, ticker):
            flash(f'{ticker} is already in this portfolio.', 'error')
        else:
            sec = Security(
                portfolio_id=P.id,
                ticker=ticker,
                name=request.form.get('name'),
                asset_class_id=asset_class_id,
                currency=request.form.get('currency', 'CAD'),
                auto_update_price=request.form.get('auto_update_price') == 'on',
                is_illiquid=request.form.get('is_illiquid') == 'on',
                is_managed=request.form.get('is_managed') == 'on',
                account_limit=_account_limit_from_form(),
                portfolio_cap_pct=_cap_from_form(),
                short_term=request.form.get('short_term') == 'on',
                buy_status=_buy_status_from_form(BUY_OPEN),
            )
            db.session.add(sec)
            db.session.flush()
            _apply_mix(sec, mix)
            if request.form.get('price'):
                set_security_price(sec, float(request.form['price']))
            else:   # same listing already priced in another of your portfolios → reuse it
                reuse_price_elsewhere(sec)
            db.session.commit()
            flash(f'Security {ticker} added.', 'success')
            for w in _mix_warnings(sec):
                flash(w, 'warning')
            return redirect(url_for('securities'))
    return render_template('add_security.html', asset_classes=_p_asset_classes())


def _account_limit_from_form():
    """Per-account maximum allocation from the security form: a positive amount, or None
    (blank / zero / not a number = no limit)."""
    try:
        v = float((request.form.get('account_limit') or '').replace(',', '').strip())
    except ValueError:
        return None
    return v if v > 0 else None


def _cap_from_form():
    """Maximum share of the portfolio from the security form: 0–100 %, or None for no cap."""
    try:
        v = float((request.form.get('portfolio_cap_pct') or '').replace('%', '').strip())
    except ValueError:
        return None
    return v if 0 <= v <= 100 else None


def _buy_status_from_form(current):
    v = request.form.get('buy_status')
    return v if v in BUY_STATUSES else (current or BUY_OPEN)


def _mix_from_form():
    """Hybrid split from the security form (mix_class[] / mix_pct[]).
    Returns ({asset_class_id: percentage}, error or None). An empty dict means a plain
    security; None means the form had no such fields (leave the split alone)."""
    if 'mix_class[]' not in request.form:
        return None, None
    from services.entry import find_or_create_asset_class
    mix = {}
    try:
        for name, raw in zip(request.form.getlist('mix_class[]'), request.form.getlist('mix_pct[]')):
            name = name.strip()
            pct = parse_amount((raw or '').replace('%', ''), f'Share of {name or "asset class"}', minimum=0)
            if not name and not pct:
                continue
            if not name:
                raise EntryError(f'Choose an asset class for the {pct:g}% share.')
            if not pct:
                raise EntryError(f'Enter the share of {name}, or clear the row.')
            ac = find_or_create_asset_class(current_portfolio(), name)
            mix[ac.id] = mix.get(ac.id, 0.0) + pct
    except EntryError as exc:
        return None, str(exc)
    if mix and not abs(sum(mix.values()) - 100) <= 0.01:
        return None, f'The shares add up to {sum(mix.values()):g}% – they need to total 100%.'
    return mix, None


def _apply_mix(security, mix):
    """Store the split. One class at 100% is just a plain security in that class."""
    if mix is None:
        return
    if mix:
        security.asset_class_id = max(mix, key=mix.get)
    wanted = mix if len(mix) > 1 else {}
    existing = {a.asset_class_id: a for a in security.allocations}
    for ac_id, row in existing.items():
        if ac_id not in wanted:
            security.allocations.remove(row)
    for ac_id, pct in wanted.items():
        if ac_id in existing:
            existing[ac_id].percentage = pct
        else:
            security.allocations.append(SecurityAllocation(asset_class_id=ac_id, percentage=pct))
    db.session.flush()


def _mix_warnings(security):
    """A slice without a target counts as a 0% target, which holds back buying – say so now."""
    if not security.is_hybrid:
        return []
    targeted = ({t.asset_class_id for t in Target.query.filter_by(portfolio_id=security.portfolio_id).all()}
                | grouped_class_ids(security.portfolio))
    missing = [a.asset_class.name for a in security.allocations if a.asset_class_id not in targeted]
    if not missing:
        return []
    return [f'{" and ".join(missing)} {"have" if len(missing) > 1 else "has"} no target, so the rebalancer treats '
            f'that part of {security.ticker} as unwanted. Set a target for it on the Targets page, or count that '
            'share under another asset class.']


def _asset_class_from_form():
    """Asset class id from a form that offers both a list (asset_class_id) and a
    free-text name (asset_class_name, creates the class if it's new)."""
    name = (request.form.get('asset_class_name') or '').strip()
    if name:
        from services.entry import find_or_create_asset_class
        return find_or_create_asset_class(current_portfolio(), name).id
    ac_id = request.form.get('asset_class_id')
    return _get(AssetClass, ac_id).id if ac_id else None


def _ticker_taken(portfolio_id, ticker, exclude_id=None):
    q = Security.query.filter(Security.portfolio_id == portfolio_id,
                              db.func.upper(Security.ticker) == ticker.strip().upper())
    if exclude_id:
        q = q.filter(Security.id != exclude_id)
    return db.session.query(q.exists()).scalar()


@app.route('/securities/<int:security_id>/edit', methods=['GET', 'POST'])
@login_required
def edit_security(security_id):
    security = _get(Security, security_id)
    if request.method == 'POST':
        ticker = (request.form.get('ticker') or '').strip()
        if not ticker or _ticker_taken(security.portfolio_id, ticker, exclude_id=security.id):
            flash(f'{ticker or "Ticker"} is missing or already in this portfolio.', 'error')
            return redirect(url_for('edit_security', security_id=security.id))
        mix, problem = _mix_from_form()
        new_class = max(mix, key=mix.get) if mix else (_asset_class_from_form() or security.asset_class_id)
        plan = None
        if not problem:
            plan, problem = _migration_from_form(security, new_class)
        hybrid = len(mix) > 1 if mix is not None else security.is_hybrid
        if not problem and hybrid and (plan['default'] or plan['auto'] or _predecessors(security)
                                       or any(v != 'keep' for v in plan['accounts'].values())):
            problem = (f'{security.ticker} can\'t be part of a phase-out while it covers several asset classes: '
                       'a phase-out swaps like for like. To stop buying a security, use "New money" instead.')
        if problem:
            db.session.rollback()          # the asset-class lookup may have created a class
            flash(problem, 'error')
            return redirect(url_for('edit_security', security_id=security.id))
        security.ticker = ticker
        security.name = request.form.get('name')
        security.asset_class_id = new_class
        _apply_mix(security, mix)
        _apply_migration_plan(security, plan)
        security.currency = request.form.get('currency', 'CAD')
        security.auto_update_price = request.form.get('auto_update_price') == 'on'
        security.is_illiquid = request.form.get('is_illiquid') == 'on'
        security.is_managed = request.form.get('is_managed') == 'on'
        security.account_limit = _account_limit_from_form()
        if 'portfolio_cap_pct' in request.form:
            security.portfolio_cap_pct = _cap_from_form()
        security.short_term = request.form.get('short_term') == 'on'
        security.buy_status = _buy_status_from_form(security.buy_status)
        price = float(request.form.get('price') or 0)
        # The form always posts the price it showed (4 decimals): only a different one is a
        # new price – saving some other field doesn't mean the price was checked today.
        if price > 0 and (not security.last_price or price != round(security.last_price, 4)):
            set_security_price(security, price)
        db.session.commit()
        flash(f'Security {security.ticker} updated successfully.', 'success')
        for w in _mix_warnings(security):
            flash(w, 'warning')
        for w in _migration_warnings(security):
            flash(w, 'warning')
        return redirect(url_for('securities'))
    overrides = {r.account_id: ('keep' if r.replacement_id is None else r.replacement_id)
                 for r in security.account_replacements}
    accounts = _p_accounts()
    return render_template(
        'edit_security.html',
        security=security,
        asset_classes=_p_asset_classes(),
        accounts=accounts,
        overrides=overrides,
        resolved=_replacement_preview(security, accounts) if security.is_phasing_out else {},
        auto_preview=_auto_preview(security, accounts),
        replacement_options=[s for s in _p_securities()
                             if s.id != security.id and s.asset_class_id == security.asset_class_id
                             and not s.is_phasing_out and not s.is_hybrid],
    )


def _predecessors(security):
    """Securities that this one replaces – by default or in some account."""
    from models import SecurityReplacement
    via_override = [r.security for r in SecurityReplacement.query.filter_by(replacement_id=security.id).all()]
    out = {s.id: s for s in list(security.replacing) + via_override if s.id != security.id}
    return sorted(out.values(), key=lambda s: s.ticker)


def _migration_from_form(security, asset_class_id):
    """Read the phase-out fields: a default replacement (replaced_by_id) and per-account
    choices (acct_repl_<account id>: '' = use the default, 'keep' = keep it in that account,
    or a security id). Returns ({'default': Security|None, 'accounts': {account_id: Security|'keep'}},
    error message or None). Every replacement must be another security of the same portfolio
    and asset class that isn't itself being phased out (no chains)."""
    predecessors = _predecessors(security)
    if any(s.asset_class_id != asset_class_id for s in predecessors):
        return None, (f'{security.ticker} is the replacement for ' + ', '.join(s.ticker for s in predecessors)
                      + ' – a replacement has to stay in the same asset class.')
    cache = {}

    def pick(raw):
        if raw in cache:
            return cache[raw]
        new = _get(Security, raw)
        if new.id == security.id:
            raise EntryError("A security can't replace itself.")
        if new.asset_class_id != asset_class_id:
            raise EntryError(f'{new.ticker} is in {new.asset_class.name if new.asset_class else "another asset class"}. '
                             'Phase out into a security of the same asset class – to move money between asset '
                             'classes, change the targets instead.')
        if new.is_hybrid:
            raise EntryError(f'{new.ticker} covers several asset classes, so it isn\'t a like-for-like replacement.')
        if new.is_phasing_out:
            raise EntryError(f'{new.ticker} is itself being phased out – pick the security it is moving to.')
        cache[raw] = new
        return new

    plan = {'default': None, 'auto': False, 'accounts': {}}
    try:
        raw = (request.form.get('replaced_by_id') or '').strip()
        plan['auto'] = raw == 'auto'
        plan['default'] = pick(raw) if raw and raw != 'auto' else None
        for acc in _p_accounts():
            raw = (request.form.get(f'acct_repl_{acc.id}') or '').strip()
            if raw == 'keep':
                plan['accounts'][acc.id] = 'keep'
            elif raw:
                plan['accounts'][acc.id] = pick(raw)
    except EntryError as exc:
        return None, str(exc)
    if any(v != 'keep' for v in plan['accounts'].values()) or plan['default'] or plan['auto']:
        if predecessors:
            return None, (f'{security.ticker} is the replacement for ' + ', '.join(s.ticker for s in predecessors)
                          + '. Point those at the new security first.')
    return plan, None


def _apply_migration_plan(security, plan):
    from models import SecurityReplacement
    default = plan['default']
    security.replaced_by_id = default.id if default else None
    security.phase_out_auto = plan['auto']
    wanted = {}
    for acc_id, choice in plan['accounts'].items():
        rid = None if choice == 'keep' else choice.id
        if default and rid == default.id:
            continue                      # same as the fixed default: no override needed
        if choice == 'keep' and not (default or plan['auto']):
            continue                      # nothing to keep it from
        wanted[acc_id] = rid
    existing = {r.account_id: r for r in security.account_replacements}
    for acc_id, r in existing.items():
        if acc_id not in wanted:
            security.account_replacements.remove(r)
    for acc_id, rid in wanted.items():
        if acc_id in existing:
            existing[acc_id].replacement_id = rid
        else:
            security.account_replacements.append(SecurityReplacement(account_id=acc_id, replacement_id=rid))
    db.session.flush()
    db.session.expire(security, ['account_replacements', 'replaced_by'])
    active = security.is_phasing_out
    security.migration_sl_link = request.form.get('migration_sl_link') == 'on' if active else True


def _migration_warnings(security):
    """Accounts where the chosen replacement can't be bought (account restrictions) – the
    phase-out pauses there, so say so now rather than only in the next plan."""
    if not security.is_phasing_out:
        return []
    accounts = _p_accounts()
    out = []
    preview = _replacement_preview(security, accounts)
    for acc in accounts:
        new, problem = preview.get(acc.id, (None, None))
        if problem:
            out.append(f'{security.ticker} won\'t be phased out in {acc.name}: {problem}. '
                       + ('Set up a preference for that account on the Securities page, or pick a replacement '
                          'for it.' if new is None else f'Pick another replacement for {acc.name} or change '
                          f'{new.ticker}\'s restrictions.'))
    return out


def _replacement_preview(security, accounts):
    """{account_id: (replacement, problem)} for display – prices aren't checked here."""
    from rebalancer import replacement_map
    return replacement_map(current_portfolio(), security, accounts, _p_securities())


def _auto_preview(security, accounts):
    """What the automatic choice would pick per account: {account_id: ticker or None}."""
    from rebalancer import replacement_map
    m = replacement_map(current_portfolio(), security, accounts, _p_securities(), auto_only=True)
    return {a.id: (m[a.id][0].ticker if a.id in m and m[a.id][0] else None) for a in accounts}


@app.route('/securities/<int:security_id>/delete', methods=['POST'])
@login_required
def delete_security(security_id):
    s = _get(Security, security_id)
    from models import SecurityReplacement
    Security.query.filter_by(replaced_by_id=s.id).update({'replaced_by_id': None})   # ends those migrations
    # An account that was to move into it keeps the old security there instead – never
    # silently switched to some other replacement.
    SecurityReplacement.query.filter_by(replacement_id=s.id).update({'replacement_id': None})
    RebalanceTransaction.query.filter_by(security_id=s.id, executed=False).delete()
    PendingRedemption.query.filter_by(security_id=s.id).delete()
    PlanOverride.query.filter_by(security_id=s.id).delete()
    db.session.delete(s)
    db.session.commit()
    flash(f'Deleted {s.ticker}.', 'success')
    return redirect(url_for('securities'))


def _buy_where(P) -> dict:
    """{security_id: (text, owner)} for the Securities page: where each security can be bought
    under its buying order – owner is the group or class whose order applies, or None."""
    from services.groups import buying_orders
    orders, out = buying_orders(P), {}
    for s in _p_securities():
        owner, order = orders.get(s.asset_class_id, (None, None))
        if owner is None:
            out[s.id] = ('Any account', None)
            continue
        types = [t for t, secs in order.items() if s in secs]
        ranks = [f'{t} ({secs.index(s) + 1}.)' for t, secs in order.items() if s in secs]
        out[s.id] = (', '.join(ranks) if types else 'Not on the buying order', owner)
    return out


# ---------------------------------------------------------------------------
# Routes – Rebalance
# ---------------------------------------------------------------------------
@app.route('/rebalance')
@login_required
def rebalance():
    P = current_portfolio()
    transactions = RebalanceTransaction.query.filter_by(
        portfolio_id=P.id, executed=False
    ).order_by(RebalanceTransaction.execution_order).all()

    # A plan is one coordinated set of trades: if any of them refers to an account or
    # security that has since been deleted, the whole plan is invalid – discard it.
    orphans = [t for t in transactions
               if t.account is None or (t.security is None and not t.requires_user_selection)]
    if orphans:
        _discard_pending_plan()
        log.warning('Discarded plan for portfolio %s: %d trade(s) referred to deleted accounts/securities',
                    P.id, len(orphans))
        flash('Your plan referred to an account or security that has since been deleted, so it was '
              'discarded. Click "Generate Rebalance Plan" for a new one.', 'warning')
        transactions = []

    # Group by account and calculate totals
    from collections import defaultdict
    grouped = defaultdict(lambda: {'account': None, 'sells': [], 'buys': [], 'total_buy': 0, 'total_sell': 0})

    for txn in transactions:
        acc_name = txn.account.name
        grouped[acc_name]['account'] = txn.account
        if txn.action == 'SELL':
            grouped[acc_name]['sells'].append(txn)
            grouped[acc_name]['total_sell'] += txn.amount
        else:
            grouped[acc_name]['buys'].append(txn)
            grouped[acc_name]['total_buy'] += txn.amount

    # Sort by total buy amount descending
    sorted_groups = sorted(grouped.items(), key=lambda x: x[1]['total_buy'], reverse=True)

    exchange_rates = get_exchange_rates(P)
    allocation_by_id, allocation_pct_by_id, total_portfolio = calculate_portfolio_allocation(
        P, exchange_rates
    )
    # What the "record trade" dialog needs for each trade (see execute_rebalance_transaction)
    exec_ctx = {}
    base = P.base_currency or 'CAD'
    for t in transactions:
        if t.account is None:
            continue
        sec_ccy = t.currency or (t.security.currency if t.security else base)
        taxable = not t.account.is_registered
        exec_ctx[t.id] = {
            'taxable': taxable,
            # Commission only matters for ACB (taxable) – or for cash, when trades cost something
            'show_commission': taxable or (P.trade_cost or 0) > 0,
            'commission': round(convert_to_base(P.trade_cost or 0.0, base, sec_ccy, exchange_rates), 2),
            'needs_fx': taxable and sec_ccy != base,
            'spot_rate': round(convert_to_base(1.0, sec_ccy, base, exchange_rates), 6),
            'sec_ccy': sec_ccy,
        }

    comparison_data = sorted([
        {
            'asset_class_name': r['name'],
            'current_value': r['value'],
            'current_pct': r['current'],
            'target_pct': r['target'],
            'difference': r['current'] - r['target'],
            'members': r['members'],
        }
        for r in planning_rows(P, allocation_by_id, allocation_pct_by_id)
    ], key=lambda x: x['current_pct'], reverse=True)
    return render_template(
        'rebalance.html',
        transactions=transactions,
        securities=_p_securities(),
        comparison_data=comparison_data,
        total_portfolio=total_portfolio,
        base_currency=P.base_currency,
        accounts=P.accounts,
        balanced_threshold=P.balanced_threshold,
        exec_ctx=exec_ctx,
        plan=_plan_summary(),
        plan_overrides=PlanOverride.query.filter_by(portfolio_id=P.id).all(),
        plan_groups=groups_of(P),
        group_securities={g.id: sorted((s for s in _p_securities() if not s.is_hybrid and s.asset_class_id in
                                        {m.asset_class_id for m in g.members}), key=lambda s: s.ticker)
                          for g in groups_of(P)},
        pending_redemptions=PendingRedemption.query.filter_by(
            portfolio_id=P.id, status='pending').order_by(PendingRedemption.requested_on).all(),
        today=datetime.utcnow().date(),
        spending=spending_summary(P),
        review_items=due_items(P),
        review_max_days=max_age_days(P),
        # The plan the user was asking for when the price check interrupted it
        review_args={'taxable': request.args.get('taxable') if request.args.get('taxable') in ('allow', 'never') else '',
                     'loss_switch': '1' if request.args.get('loss_switch') == '1' else ''},
    )


def _discard_pending_plan():
    P = current_portfolio()
    RebalanceTransaction.query.filter_by(portfolio_id=P.id, executed=False).delete()
    P.last_plan_summary = None
    db.session.commit()


def _plan_summary():
    P = current_portfolio()
    try:
        return json.loads(P.last_plan_summary) if P.last_plan_summary else None
    except ValueError:
        return None


def _regenerate_plan(override=None, loss_switch=False, trim=False, keep_review=False):
    """Run the optimiser and remember the summary (and any taxable-sell / loss-switch / trim
    opt-in). keep_review: a re-plan of the same plan (after a recorded trade, an override …)
    keeps the review step's confirmation."""
    P = current_portfolio()
    confirmed = bool((_plan_summary() or {}).get('review_confirmed')) if keep_review else False
    txns, summary = generate_plan(P, taxable_override=override, loss_switch=loss_switch, trim=trim)
    summary['review_confirmed'] = confirmed
    old = due_items(P)
    if old:
        summary['notes'].insert(0, f'Planned on figures not checked in the last {max_age_days(P)} days: '
                                   f'{describe(old)}. If they have moved, update them and plan again.')
    summary['override'] = override
    summary['loss_switch_accepted'] = bool(loss_switch)
    summary['generated_at'] = datetime.utcnow().isoformat() + 'Z'
    summary['prices_as_of'] = (current_user.prices_updated_at.isoformat() + 'Z'
                               if current_user.prices_updated_at else None)
    P.last_plan_summary = json.dumps(summary)
    db.session.commit()
    return txns


@app.route('/rebalance/generate', methods=['POST'])
@login_required
def generate_rebalance():
    # 'allow' comes from the "include taxable sells" button on the Ask-mode offer
    override = request.form.get('taxable') if request.form.get('taxable') in ('allow', 'never') else None
    # '1' comes from the "include the loss switches" button on the loss-switch offer
    loss_switch = request.form.get('loss_switch') == '1'
    # Trim offer: '1' accepts, '0' declines; otherwise an adjustment keeps what's on screen
    fresh = request.form.get('fresh') == '1'
    trim = (request.form.get('trim') == '1' if request.form.get('trim') in ('0', '1')
            else not fresh and bool((_plan_summary() or {}).get('trim_accepted')))
    # Share counts and cash use come straight from prices, so don't plan on stale ones.
    if prices_stale(current_user):
        try:
            refresh_prices(current_user)
        except PriceSheetError as exc:
            db.session.rollback()
            flash(f'Prices could not be updated ({exc}) – the plan uses the last prices you have.', 'warning')
    # Private funds etc. have no feed: ask for current figures first, unless told to go ahead.
    P = current_portfolio()
    if request.form.get('skip_price_check') != '1':
        due = due_items(P)
        if due:
            n = len(due)
            flash(f'Before planning, check {n} price{"s" if n != 1 else ""} that nothing updates automatically.', 'info')
            return redirect(url_for('rebalance', taxable=override, loss_switch='1' if loss_switch else None,
                                    _anchor='price-review'))
    if fresh:                                    # a new plan starts without the last one's overrides
        n = PlanOverride.query.filter_by(portfolio_id=P.id).delete()
        db.session.commit()
        if n:
            flash(f'Your {n} override{"s" if n != 1 else ""} from the last plan {"were" if n != 1 else "was"} cleared.',
                  'info')
    try:
        txns = _regenerate_plan(override, loss_switch=loss_switch, trim=trim)
        flash(f'Generated {len(txns)} rebalance transactions', 'success')
    except Exception as exc:
        log.exception('Error generating rebalance plan')
        flash(f'Error generating rebalance plan: {exc}', 'error')
    return redirect(url_for('rebalance'))


@app.route('/rebalance/review/confirm', methods=['POST'])
@login_required
def confirm_review():
    P = current_portfolio()
    summary = _plan_summary()
    if summary is not None:
        summary['review_confirmed'] = True
        P.last_plan_summary = json.dumps(summary)
        db.session.commit()
        flash('Split confirmed – place the trades in order.', 'success')
    return redirect(url_for('rebalance'))


@app.route('/rebalance/override', methods=['POST'])
@login_required
def add_plan_override():
    """Review step: in this account, buy this security for the group – all of the group's
    buy there, or exactly an amount. Then re-plan."""
    P = current_portfolio()
    account = _get(Account, request.form.get('account_id'))
    group = _get(AllocationGroup, request.form.get('group_id'))
    sec = _get(Security, request.form.get('security_id'))
    ids = {m.asset_class_id for m in group.members}
    if sec.is_hybrid or sec.asset_class_id not in ids:
        flash(f'{sec.ticker} isn\'t in one of {group.name}\'s asset classes.', 'error')
        return redirect(url_for('rebalance', _anchor='review'))
    try:
        amount = _form_float('amount', None)
    except ValueError as exc:
        flash(str(exc), 'error')
        return redirect(url_for('rebalance', _anchor='review'))
    if amount is not None and amount <= 0:
        amount = None
    ov = PlanOverride.query.filter_by(account_id=account.id, group_id=group.id).first()
    if ov is None:
        ov = PlanOverride(portfolio_id=P.id, account_id=account.id, group_id=group.id)
        db.session.add(ov)
    ov.security_id, ov.amount = sec.id, amount
    db.session.commit()
    what = (f'{fmt_money(amount, P.base_currency, P.base_currency, 0)} of {sec.ticker}' if amount is not None
            else f'{sec.ticker} for all of {group.name}')
    try:
        _replan(confirmed_stays=False)
        flash(f'Override saved: {account.name} buys {what}. The plan was recalculated.', 'success')
    except Exception as exc:
        log.exception('Re-plan after override failed')
        db.session.rollback()
        flash(f'Override saved, but the plan could not be recalculated: {exc}', 'error')
    return redirect(url_for('rebalance', _anchor='review'))


@app.route('/rebalance/override/<int:override_id>/delete', methods=['POST'])
@login_required
def delete_plan_override(override_id):
    ov = _get(PlanOverride, override_id)
    db.session.delete(ov)
    db.session.commit()
    try:
        _replan(confirmed_stays=False)
        flash('Override removed. The plan was recalculated.', 'success')
    except Exception as exc:
        log.exception('Re-plan after removing an override failed')
        db.session.rollback()
        flash(f'Override removed, but the plan could not be recalculated: {exc}', 'error')
    return redirect(url_for('rebalance', _anchor='review'))


@app.route('/prices/review', methods=['POST'])
@login_required
def review_prices():
    """Save (or confirm) typed prices and values; then plan, when that's the button used."""
    try:
        changed = apply_review(current_portfolio(), request.form)
        db.session.commit()
    except EntryError as exc:
        db.session.rollback()
        flash(f'Nothing was saved. {exc}', 'error')
        return redirect(url_for('rebalance', taxable=request.form.get('taxable') or None,
                                loss_switch=request.form.get('loss_switch') or None, _anchor='price-review'))
    flash('Updated ' + '; '.join(changed) + '.' if changed else 'Prices confirmed – nothing changed.', 'success')
    if request.form.get('then') == 'plan':
        return generate_rebalance()
    return redirect(url_for('rebalance'))


# ---------------------------------------------------------------------------
# Routes – Pending redemptions (illiquid holdings)
# ---------------------------------------------------------------------------
def _replan(confirmed_stays=True):
    """Re-plan with the same opt-ins as the plan on screen."""
    prev = _plan_summary() or {}
    return _regenerate_plan(prev.get('override'), loss_switch=bool(prev.get('loss_switch_accepted')),
                            trim=bool(prev.get('trim_accepted')), keep_review=confirmed_stays)


@app.route('/rebalance/withdrawal', methods=['POST'])
@login_required
def set_withdrawal():
    """Spending tiers: plan (or cancel) a withdrawal to fund external cash, then re-plan."""
    P = current_portfolio()
    if request.form.get('cancel'):
        P.planned_withdrawal = None
        db.session.commit()
        _regenerate_after_change('Withdrawal cancelled.')
        return redirect(url_for('rebalance', _anchor='withdrawal'))
    account = _get(Account, request.form.get('account_id'))
    try:
        amount = _form_float('amount', None)
    except ValueError as exc:
        flash(str(exc), 'error')
        return redirect(url_for('rebalance', _anchor='withdrawal'))
    if amount is None or amount <= 0:
        flash('Enter the amount to withdraw.', 'error')
        return redirect(url_for('rebalance', _anchor='withdrawal'))
    P.planned_withdrawal = json.dumps({'account_id': account.id, 'amount': round(amount, 2)})
    db.session.commit()
    _regenerate_after_change(f'Withdrawal of {fmt_money(amount, P.base_currency, P.base_currency, 0)} from '
                             f'{account.name} planned.')
    return redirect(url_for('rebalance', _anchor='withdrawal'))


@app.route('/rebalance/withdrawal/done', methods=['POST'])
@login_required
def withdrawal_done():
    """The planned withdrawal left the account: take it off its cash and re-plan."""
    from services.spending import planned_withdrawal
    P = current_portfolio()
    w = planned_withdrawal(P)
    if w is None:
        return redirect(url_for('rebalance'))
    account = _get(Account, w['account_id'])
    base = P.base_currency or 'CAD'
    amount = convert_to_base(w['amount'], base, account.currency or base, get_exchange_rates(P))
    if account.cash_in_base(account.currency or base, get_exchange_rates(P)) < amount - 0.01:
        flash(f'{account.name} has {fmt_money(account.cash_in_base(account.currency or base, get_exchange_rates(P)), account.currency or base, base, 0)} '
              f'of cash, less than the withdrawal. Record the sales in that account first.', 'error')
        return redirect(url_for('rebalance', _anchor='withdrawal'))
    account.spend_cash(amount, account.currency or base, get_exchange_rates(P))
    P.planned_withdrawal = None
    db.session.add(Withdrawal(portfolio_id=P.id, account_id=account.id, amount=w['amount'], date=date.today()))
    db.session.commit()
    _regenerate_after_change(f'Withdrawal recorded: {account.name} cash reduced by '
                             f'{fmt_money(amount, account.currency or base, base, 0)}.')
    return redirect(url_for('rebalance'))


def _regenerate_after_change(message):
    try:
        _replan()
        flash(message, 'success')
    except Exception as exc:
        log.exception('Plan regeneration failed: %s', exc)
        db.session.rollback()
        _discard_pending_plan()
        flash(message + ' The plan could not be regenerated – click "Generate Rebalance Plan".', 'warning')


def _parse_date(value):
    try:
        return datetime.strptime(value, '%Y-%m-%d').date() if value else None
    except ValueError:
        return None


def _form_float(name, default):
    """Number from the request form; blank/missing → default. Accepts 1,234.56."""
    raw = (request.form.get(name) or '').strip().replace(',', '').replace('$', '')
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        raise ValueError(f'{name.replace("_", " ").capitalize()} must be a number.')


@app.route('/redemptions/add', methods=['POST'])
@login_required
def add_redemption():
    account = _get(Account, request.form.get('account_id'))
    security_id = _get(Security, request.form.get('security_id')).id
    holding = Holding.query.filter_by(account_id=account.id, security_id=security_id).first()
    try:
        units = float(request.form.get('quantity') or 0)
    except ValueError:
        units = 0
    already = sum(r.quantity for r in PendingRedemption.query.filter_by(
        account_id=account.id, security_id=security_id, status='pending'))
    if not holding or units <= 0 or units > holding.quantity - already + 1e-6:
        flash('Redemption quantity must be more than 0 and no more than the units not already being redeemed.',
              'error')
        return redirect(url_for('rebalance'))
    db.session.add(PendingRedemption(
        user_id=current_user.id, portfolio_id=account.portfolio_id, account_id=account.id, security_id=security_id, quantity=units,
        requested_on=_parse_date(request.form.get('requested_on')) or datetime.utcnow().date(),
        expected_on=_parse_date(request.form.get('expected_on')),
        reinvest=request.form.get('withdraw') != '1',
    ))
    db.session.commit()
    _regenerate_after_change(f'Recorded redemption request: {units:g} units of {holding.security.ticker} '
                             f'in {account.name}. Those units are now left out of the plan'
                             + (', and the proceeds are planned as withdrawn.' if request.form.get('withdraw') == '1'
                                else '; the expected proceeds are earmarked for the buys marked "waiting".'))
    return redirect(url_for('rebalance'))


@app.route('/redemptions/<int:redemption_id>/receive', methods=['POST'])
@login_required
def receive_redemption(redemption_id):
    r = _get(PendingRedemption, redemption_id)
    if r.status != 'pending':
        flash('Redemption not found', 'error')
        return redirect(url_for('rebalance'))
    account, sec = r.account, r.security
    holding = Holding.query.filter_by(account_id=r.account_id, security_id=r.security_id).first()
    if not holding or holding.quantity < r.quantity - 1e-6:
        flash(f'You no longer hold {r.quantity:g} units of {sec.ticker} in {account.name} – '
              'update the holding first.', 'error')
        return redirect(url_for('rebalance'))
    try:
        proceeds = float(request.form.get('proceeds') or 0) or r.quantity * (sec.last_price or holding.price)
    except ValueError:
        flash('Proceeds must be a number', 'error')
        return redirect(url_for('rebalance'))
    P = current_portfolio()
    fx = get_exchange_rates(P)
    base = P.base_currency or 'CAD'
    # Book value leaves with the units (average cost); taxable accounts record the gain.
    gain_base = None
    if not account.is_registered and holding.book_value is not None and holding.quantity > 0:
        acb = holding.book_value * r.quantity / holding.quantity
        holding.book_value -= acb
        gain_base = convert_to_base(proceeds - acb, sec.currency, base, fx)
    holding.quantity -= r.quantity
    if holding.quantity <= 1e-9:
        db.session.delete(holding)
    account.add_cash(proceeds, sec.currency, fx)
    # Keep a record like any other sale (also feeds the superficial-loss check).
    db.session.add(RebalanceTransaction(
        user_id=current_user.id, portfolio_id=P.id, account_id=account.id, security_id=sec.id, action='SELL',
        quantity=r.quantity, price=proceeds / r.quantity, amount=proceeds, currency=sec.currency,
        executed=True, executed_at=datetime.utcnow(), realized_gain=gain_base, execution_order=0,
        trade_date=date.today(),
    ))
    r.status, r.received_on, r.proceeds = 'received', datetime.utcnow().date(), proceeds
    db.session.commit()
    _regenerate_after_change(f'Redemption of {sec.ticker} received: {fmt_money(proceeds, sec.currency, base)} '
                             f'added to {account.name} cash.')
    return redirect(url_for('rebalance'))


@app.route('/redemptions/<int:redemption_id>/reinvest', methods=['POST'])
@login_required
def set_redemption_reinvest(redemption_id):
    """Switch a pending redemption between reinvesting its proceeds and withdrawing them."""
    r = _get(PendingRedemption, redemption_id)
    if r.status != 'pending':
        flash('Redemption not found', 'error')
        return redirect(url_for('rebalance'))
    r.reinvest = request.form.get('reinvest') == '1'
    db.session.commit()
    _regenerate_after_change(f'{r.security.ticker} redemption: proceeds now planned as '
                             + ('reinvested.' if r.reinvest else 'withdrawn (left out of the plan).'))
    return redirect(url_for('rebalance'))


@app.route('/redemptions/<int:redemption_id>/cancel', methods=['POST'])
@login_required
def cancel_redemption(redemption_id):
    r = _get(PendingRedemption, redemption_id)
    if r.status != 'pending':
        flash('Redemption not found', 'error')
        return redirect(url_for('rebalance'))
    r.status = 'cancelled'
    db.session.commit()
    _regenerate_after_change(f'Redemption request for {r.security.ticker} cancelled.')
    return redirect(url_for('rebalance'))


@app.route('/rebalance/execute/<int:transaction_id>', methods=['POST'])
@login_required
def execute_rebalance_transaction(transaction_id):
    txn = _get(RebalanceTransaction, transaction_id)
    if txn.requires_user_selection:
        security_id = request.form.get('security_id')
        if not security_id:
            flash('Please select a security', 'error')
            return redirect(url_for('rebalance'))
        txn.security_id = _get(Security, security_id).id
    if txn.executed:
        flash('That trade has already been recorded.', 'error')
        return redirect(url_for('rebalance'))
    review = _plan_summary() or {}
    if review.get('review') and not review.get('review_confirmed'):
        flash('Confirm the split of the group buys first (Review card), then record trades.', 'error')
        return redirect(url_for('rebalance', _anchor='review'))
    if txn.awaiting_redemption:
        flash('That buy is paid for by redemption proceeds that haven\'t arrived yet. Mark the redemption '
              'received first; the plan is rebuilt with the actual amount.', 'error')
        return redirect(url_for('rebalance'))
    try:
        account = _get(Account, txn.account_id)
        holding = Holding.query.filter_by(
            account_id=txn.account_id, security_id=txn.security_id
        ).first()
        P = current_portfolio()
        fx = get_exchange_rates(P)
        base = P.base_currency or 'CAD'
        acct_ccy = account.currency or base
        sec_ccy = txn.currency or (txn.security.currency if txn.security else acct_ccy)
        taxable = not account.is_registered

        # The actual fill. Any field left out means "as planned" (and keeps older
        # clients/scripts that post nothing working).
        qty = _form_float('quantity', txn.quantity)
        price = _form_float('fill_price', txn.price)
        default_commission = convert_to_base(P.trade_cost or 0.0, base, sec_ccy, fx)
        commission = _form_float('commission', default_commission)
        if qty <= 0 or price <= 0:
            raise ValueError('Quantity and fill price must be more than 0.')
        if commission < 0:
            raise ValueError('Commission cannot be negative.')
        trade_date = date.today()
        if request.form.get('trade_date'):
            trade_date = _parse_date(request.form.get('trade_date'))
            if trade_date is None:
                raise ValueError('Trade date must be a date (YYYY-MM-DD).')
            if trade_date > date.today():
                raise ValueError('Trade date cannot be in the future.')

        # Rate for converting this trade's gain to base currency: the one entered (prefilled
        # with the Bank of Canada rate for the trade date), else BoC looked up here, else spot.
        fx_rate, fx_source = None, None
        if taxable and sec_ccy != base:
            if request.form.get('fx_rate'):
                fx_rate = _form_float('fx_rate', 0.0)
                if fx_rate <= 0:
                    raise ValueError('Exchange rate must be more than 0.')
                fx_source = 'boc' if request.form.get('fx_rate_source') == 'boc' else 'manual'
            else:
                try:
                    fx_rate, _ = boc_rate(sec_ccy, base, trade_date)
                    fx_source = 'boc'
                except BocRateError as exc:
                    log.warning('%s – using spot for trade %s', exc, txn.id)
                    fx_rate, fx_source = convert_to_base(1.0, sec_ccy, base, fx), 'spot'
                    flash(f'No Bank of Canada rate was available for {trade_date.isoformat()}, so the gain is '
                          f'converted at today\'s spot rate ({fx_rate:.4f}).', 'warning')

        gross = qty * price                                     # security currency
        txn.planned_quantity, txn.planned_price = txn.quantity, txn.price
        txn.quantity, txn.price, txn.amount = qty, price, round(gross, 2)
        txn.commission, txn.trade_date = commission, trade_date
        txn.fx_rate, txn.fx_rate_source = fx_rate, fx_source

        # Cash moves in the account's currency, at spot (the broker's own conversion isn't
        # known here). Book value is kept in the security's currency; realised gains are
        # reported in base currency at the trade's rate.
        if txn.action == 'SELL':
            if not holding or holding.quantity < qty - 1e-9:
                raise ValueError(
                    f'Insufficient quantity to sell: have '
                    f'{holding.quantity if holding else 0:g}, recorded sale of {qty:g}'
                )
            net = gross - commission
            # Average-cost ACB: the sold fraction of book value leaves with the shares.
            # ACB is only tracked in taxable accounts.
            txn.realized_gain = None
            if taxable and holding.book_value is not None and holding.quantity > 0:
                acb_sold = holding.book_value * (qty / holding.quantity)
                holding.book_value -= acb_sold
                gain_native = net - acb_sold
                txn.realized_gain = gain_native * fx_rate if fx_rate else convert_to_base(gain_native, sec_ccy, base, fx)
            holding.quantity -= qty
            if holding.quantity <= 1e-9:
                db.session.delete(holding)
            account.add_cash(net, sec_ccy, fx)
        else:  # BUY
            cost = gross + commission
            cost_acct = convert_to_base(cost, sec_ccy, acct_ccy, fx)
            cash = account.cash_in_base(acct_ccy, fx)          # both currencies, in the account's own
            short = cost_acct - cash
            if short > 0.01:
                # The broker filled it, so the app's cash figure was a little off (fill price
                # or FX slippage on the last buy). Small gaps are absorbed; big ones mean the
                # cash balance needs fixing first.
                if short > max(1.0, 0.005 * cost_acct):
                    raise ValueError(
                        f'This buy costs {cost_acct:,.2f} {acct_ccy} but {account.name} only has '
                        f'{cash:,.2f} {acct_ccy} in cash here. Update the cash balance on the '
                        f'Holdings page to match your brokerage, then record the trade.'
                    )
                flash(f'The buy cost {short:,.2f} {acct_ccy} more than the cash recorded for '
                      f'{account.name}; its cash is now set to 0.', 'warning')
            if holding:
                holding.quantity += qty
                if holding.book_value is not None and taxable:
                    holding.book_value += cost
            else:
                db.session.add(Holding(
                    account_id=txn.account_id,
                    security_id=txn.security_id,
                    quantity=qty,
                    price=(txn.security.last_price if txn.security else None) or price,
                    book_value=cost if taxable else None,
                    book_value_as_of=trade_date if taxable else None,
                ))
            # From the security's currency first; the rest converted from the other at spot.
            # A small gap left (see above) just leaves both at 0.
            account.spend_cash(cost, sec_ccy, fx)
        txn.executed = True
        txn.executed_at = datetime.utcnow()
        if txn.action == 'BUY':                  # an override's buy, once placed, is used up
            PlanOverride.query.filter_by(account_id=txn.account_id, security_id=txn.security_id).delete()
        db.session.commit()
        deviation = ''
        if abs(qty - txn.planned_quantity) > 1e-9 or abs(price - txn.planned_price) > 1e-9:
            deviation = f' (planned {txn.planned_quantity:g} @ {fmt_money(txn.planned_price, sec_ccy, base)})'
        flash(f'Recorded: {txn.action} {qty:g} {txn.security.ticker} @ {fmt_money(price, sec_ccy, base)}'
              f'{deviation}. Remaining trades re-planned from the actual cash.', 'success')

        # Regen is best-effort — don't let it mask the successful trade
        try:
            _replan()
        except Exception as regen_exc:
            # The remaining trades were planned together with the one just executed and
            # may no longer make sense on their own – don't leave half a plan on screen.
            log.exception('Post-execution regen failed: %s', regen_exc)
            db.session.rollback()
            _discard_pending_plan()
            flash('Trade executed, but a new plan could not be generated, so the rest of the old plan '
                  'was cleared. Click "Generate Rebalance Plan" to try again.', 'warning')

    except ValueError as exc:
        db.session.rollback()
        flash(str(exc), 'error')
    except Exception as exc:
        db.session.rollback()
        log.exception('Error executing transaction')
        flash(f'Error executing transaction: {exc}', 'error')
    return redirect(url_for('rebalance'))


# ---------------------------------------------------------------------------
# Routes – Settings
# ---------------------------------------------------------------------------
@app.route('/settings')
@login_required
def settings():
    P = current_portfolio()
    others = Portfolio.query.filter(Portfolio.user_id == current_user.id, Portfolio.id != P.id) \
                            .order_by(Portfolio.id).all()
    return render_template('settings.html', user=current_user, portfolio=P, other_portfolios=others,
                           manual_price_max_days=max_age_days(P), groups=_group_summaries(P),
                           class_orders=_class_order_summaries(P), buying_order_notice=_buying_order_notice(P),
                           fx_rows=(P.fx_tiers + [('', '')] * FX_TIER_ROWS)[:max(FX_TIER_ROWS, len(P.fx_tiers))],
                           spending=spending_summary(P), provinces=sorted(tax_rules.PROVINCE_NAMES.items(), key=lambda kv: kv[1]),
                           tax_year=tax_profile.tax_year(P, date.today().year), this_year=date.today().year,
                           tax_supported=tax_rules.supported(P.province or tax_rules.DEFAULT_PROVINCE),
                           changes=SettingChange.query.filter_by(portfolio_id=P.id)
                           .order_by(SettingChange.changed_at.desc(), SettingChange.id.desc()).limit(CHANGES_SHOWN).all())


CHANGES_SHOWN = 100


@app.route('/settings/changes/<int:change_id>/revert', methods=['POST'])
@login_required
def revert_setting_change(change_id):
    """Put a logged setting back to its old value (the revert is logged too)."""
    P = current_portfolio()
    change = SettingChange.query.filter_by(id=change_id, portfolio_id=P.id).first()
    err = changelog.revert(P, change) if change else "That change can't be found."
    if err:
        flash(err, 'error')
    else:
        g.changelog_source = 'revert'
        db.session.commit()
        msg = f'{change.setting} is back to {change.old_value}.'
        if 'Target' in change.setting or 'target (%)' in change.setting:
            msg += ' Check that targets still total 100%.'
        flash(msg, 'success')
    return redirect(url_for('settings', _anchor='changes'))


# --------------------------------------------------------------------------- #
# Strategy review (services/advisor.py): export a snapshot and prompt, paste Claude's
# answer back, accept or reject each proposal, see the what-if, apply.
# --------------------------------------------------------------------------- #
REVIEWS_SHOWN = 20
ADVISOR_ENDPOINTS = {'strategy_review', 'new_strategy_review', 'advisor_review', 'import_strategy_review',
                     'decide_proposal', 'apply_strategy_review', 'delete_strategy_review'}


@app.before_request
def _advisor_flag():
    """The strategy advisor is behind a feature flag (Settings → Strategy advisor): its pages
    don't exist until it's switched on."""
    if (request.endpoint or '') in ADVISOR_ENDPOINTS and current_user.is_authenticated \
            and not current_user.advisor_enabled:
        abort(404)


@app.route('/settings/advisor', methods=['POST'])
@login_required
def update_advisor_flag():
    current_user.advisor_enabled = request.form.get('advisor_enabled') == 'on'
    db.session.commit()
    flash('Strategy advisor ' + ('switched on: see Strategy review in the sidebar.' if current_user.advisor_enabled
                                 else 'switched off. Reviews already made are kept.'), 'success')
    return redirect(url_for('settings', _anchor='advisor'))


def _review_or_404(review_id):
    review = db.session.get(AdvisorReview, review_id)
    if review is None or review.portfolio_id != current_portfolio().id:
        abort(404)
    return review


@app.route('/advisor')
@login_required
def strategy_review():
    P = current_portfolio()
    household = advisor.household(P)
    return render_template('advisor.html', reviews=P.advisor_reviews[:REVIEWS_SHOWN], household=household,
                           max_step=advisor.MAX_TARGET_STEP)


@app.route('/advisor/new', methods=['POST'])
@login_required
def new_strategy_review():
    P = current_portfolio()
    snap = advisor.snapshot(P, get_exchange_rates, lambda p: app_gains_in(p, date.today().year))
    review = AdvisorReview(portfolio_id=P.id, snapshot_id=snap['snapshot_id'],
                           snapshot=json.dumps(snap, default=str))
    db.session.add(review)
    db.session.commit()
    return redirect(url_for('advisor_review', review_id=review.id))


@app.route('/advisor/<int:review_id>')
@login_required
def advisor_review(review_id):
    P = current_portfolio()
    review = _review_or_404(review_id)
    household = advisor.household(P)
    snap = json.loads(review.snapshot)
    whatif = None
    if review.imported_at:
        advisor.recheck(review, household)
        db.session.commit()
        rates = {p.id: get_exchange_rates(p) for p in household}     # may commit: before the what-if
        whatif = advisor.what_if(review, household, lambda p: rates[p.id])
        review = _review_or_404(review_id)
    counts = defaultdict(int)
    for r in review.proposals:
        counts[r.status] += 1
    return render_template('advisor_review.html', review=review, prompt=advisor.prompt(snap), whatif=whatif,
                           counts=counts, names={p.id: p.name for p in household},
                           settings_help=advisor.SETTINGS, max_step=advisor.MAX_TARGET_STEP)


@app.route('/advisor/<int:review_id>/import', methods=['POST'])
@login_required
def import_strategy_review(review_id):
    P = current_portfolio()
    review = _review_or_404(review_id)
    if review.applied_at:
        flash('This review has been applied already. Start a new one.', 'warning')
        return redirect(url_for('advisor_review', review_id=review.id))
    err = advisor.load_answer(review, request.form.get('answer', ''), advisor.household(P))
    if err:
        db.session.rollback()
        flash(err, 'error')
    else:
        db.session.commit()
        n = len(review.proposals)
        bad = sum(1 for r in review.proposals if r.status == 'invalid')
        flash(f'Read {n} proposal{"s" if n != 1 else ""}' + (f', {bad} of them failed the checks' if bad else '')
              + '.' if n else 'Read the answer: no proposals, only the memo.', 'success')
    return redirect(url_for('advisor_review', review_id=review.id))


@app.route('/advisor/<int:review_id>/proposals/<int:proposal_id>/<action>', methods=['POST'])
@login_required
def decide_proposal(review_id, proposal_id, action):
    review = _review_or_404(review_id)
    row = db.session.get(AdvisorProposal, proposal_id)
    if row is None or row.review_id != review.id or action not in ('accept', 'reject', 'reset'):
        abort(404)
    if row.status in ('invalid', 'applied'):
        flash("That proposal can't be changed now.", 'warning')
    else:
        row.status = {'accept': 'accepted', 'reject': 'rejected', 'reset': 'pending'}[action]
        db.session.commit()
    return redirect(url_for('advisor_review', review_id=review.id, _anchor='proposals'))


@app.route('/advisor/<int:review_id>/apply', methods=['POST'])
@login_required
def apply_strategy_review(review_id):
    """Apply the accepted proposals, each logged in Change history as 'advisor' with its reason."""
    g.pop('changelog', None)                   # logged here, per proposal, not by the POST hook
    P = current_portfolio()
    review = _review_or_404(review_id)
    household = advisor.household(P)
    advisor.recheck(review, household)
    rows = [r for r in review.proposals if r.status == 'accepted']
    if not rows:
        db.session.commit()
        flash('Accept at least one proposal first (one may have stopped passing the checks).', 'warning')
        return redirect(url_for('advisor_review', review_id=review.id))
    by_id = {p.id: p for p in household}
    day = review.created_at.strftime('%Y-%m-%d') if review.created_at else ''
    try:
        err = advisor.conflicts(rows)
        if err:
            raise ValueError(err)
        for r in rows:
            target = by_id.get(r.portfolio_id)
            if target is None:
                raise ValueError(f'{r.label}: that portfolio is no longer in the household.')
            before = changelog.snapshot(target)
            advisor.apply(target, r.setting, json.loads(r.value))
            db.session.expire_all()
            target = db.session.get(Portfolio, target.id)
            changelog.record(target, before, changelog.snapshot(target), source='advisor',
                             note=f'Strategy review {day}: {r.reason or r.label}'[:2000])
            r.status = 'applied'
        for pid in {r.portfolio_id for r in rows}:
            err = advisor.targets_ok(db.session.get(Portfolio, pid))
            if err:
                raise ValueError(err)
    except ValueError as exc:
        db.session.rollback()
        flash(f'Nothing was changed: {exc}', 'error')
        return redirect(url_for('advisor_review', review_id=review_id))
    review = _review_or_404(review_id)
    review.applied_at = datetime.utcnow()
    for r in review.proposals:
        if r.status in ('pending', 'accepted'):
            r.status = 'rejected'
    db.session.commit()
    flash(f'Applied {len(rows)} change{"s" if len(rows) != 1 else ""}. They are in Settings → Change history '
          '(by "advisor"), where each can be reverted. Generate a new rebalance plan to use them.', 'success')
    return redirect(url_for('advisor_review', review_id=review_id))


@app.route('/advisor/<int:review_id>/delete', methods=['POST'])
@login_required
def delete_strategy_review(review_id):
    review = _review_or_404(review_id)
    db.session.delete(review)
    db.session.commit()
    flash('Review deleted. Changes it applied stay (see Change history).', 'success')
    return redirect(url_for('strategy_review'))


def _num_field(f, key, label, lo, hi, integer=False):
    """A number typed in a form (commas, $ and % allowed), checked against [lo, hi]; '' = None."""
    raw = (f.get(key) or '').strip().replace(',', '').replace('$', '').rstrip('%').strip()
    if not raw:
        return None
    try:
        v = float(raw)
    except ValueError:
        raise ValueError(f'{label} must be a number.')
    if not lo <= v <= hi:
        raise ValueError(f'{label} must be between {lo:,g} and {hi:,g}.')
    return int(round(v)) if integer else v


@app.route('/settings/profile', methods=['POST'])
@login_required
def update_profile():
    """Person and tax profile: birth year, province, income sources, the household link, and
    this year's figures the app can't see (other income, outside gains, losses carried
    forward, contribution room)."""
    P = current_portfolio()
    f = request.form
    year = date.today().year
    try:
        province = (f.get('province') or tax_rules.DEFAULT_PROVINCE).upper()
        if province not in tax_rules.PROVINCE_NAMES:
            raise ValueError('Choose a province or territory.')
        person = dict(
            birth_year=_num_field(f, 'birth_year', 'Birth year', 1900, year, integer=True),
            province=province,
            employment_income=_num_field(f, 'employment_income', 'Employment income', 0, 1e8),
            pension_income=_num_field(f, 'pension_income', 'Pension', 0, 1e8),
            cpp_start_age=_num_field(f, 'cpp_start_age', 'CPP start age', 60, 70, integer=True),
            cpp_income=_num_field(f, 'cpp_income', 'CPP amount', 0, 1e6),
            oas_start_age=_num_field(f, 'oas_start_age', 'OAS start age', 65, 70, integer=True),
        )
        figures = dict(
            other_income=_num_field(f, 'other_income', 'Other income this year', 0, 1e9),
            outside_gains=_num_field(f, 'outside_gains', 'Gains outside the app', -1e9, 1e9),
            loss_carryforward=_num_field(f, 'loss_carryforward', 'Losses carried forward', 0, 1e9),
            rrsp_room=_num_field(f, 'rrsp_room', 'RRSP room', 0, 1e8),
            tfsa_room=_num_field(f, 'tfsa_room', 'TFSA room', 0, 1e8),
        )
        raw = (f.get('household_portfolio_id') or '').strip()
        spouse = None
        if raw:
            spouse = Portfolio.query.filter_by(id=int(raw) if raw.isdigit() else -1, user_id=current_user.id).first()
            if spouse is None or spouse.id == P.id:
                raise ValueError('Choose one of your other portfolios as the household link.')
    except ValueError as exc:
        flash(str(exc), 'error')
        return redirect(url_for('settings', _anchor='profile'))
    for k, v in person.items():
        setattr(P, k, v)
    # The household link goes both ways; unhook whatever either side pointed at before.
    if P.household_portfolio_id != (spouse.id if spouse else None):
        Portfolio.query.filter(Portfolio.user_id == current_user.id,
                               Portfolio.household_portfolio_id == P.id).update({'household_portfolio_id': None})
        if spouse is not None:
            Portfolio.query.filter(Portfolio.user_id == current_user.id,
                                   Portfolio.household_portfolio_id == spouse.id).update({'household_portfolio_id': None})
            spouse.household_portfolio_id = P.id
        P.household_portfolio_id = spouse.id if spouse else None
    ty = tax_profile.tax_year(P, year)
    if any(v is not None for v in figures.values()) or ty is not None:
        if ty is None:
            ty = TaxYear(portfolio_id=P.id, year=year)
            db.session.add(ty)
        for k, v in figures.items():
            setattr(ty, k, v)
    db.session.commit()
    flash('Person and tax profile saved.', 'success')
    return redirect(url_for('settings', _anchor='profile'))


@app.route('/settings/spending', methods=['POST'])
@login_required
def update_spending():
    """Spending tiers: yearly need (indexed from its as-of date), when withdrawals start,
    how early the short-term minimums apply, and the external cash target in years."""
    P = current_portfolio()
    f = request.form

    def num(key, label, lo, hi):
        raw = (f.get(key) or '').strip().replace(',', '').replace('$', '').rstrip('%')
        if not raw:
            return None
        try:
            v = float(raw)
        except ValueError:
            raise ValueError(f'{label} must be a number.')
        if not lo <= v <= hi:
            raise ValueError(f'{label} must be between {lo:g} and {hi:g}.')
        return v

    def day(key, label):
        raw = (f.get(key) or '').strip()
        if not raw:
            return None
        try:
            return datetime.strptime(raw, '%Y-%m-%d').date()
        except ValueError:
            raise ValueError(f'{label} must be a date.')

    try:
        need = num('spending_need', 'Yearly spending need', 0, 1e9)
        values = dict(
            spending_need=need or None,
            spending_as_of=day('spending_as_of', 'As of') or (date.today() if need else None),
            spending_index_pct=num('spending_index_pct', 'Indexing', 0, 20) or 0.0,
            retirement_date=day('retirement_date', 'Withdrawals start'),
            tiers_lead_years=num('tiers_lead_years', 'Years before', 0, 30) or 0.0,
            external_cash_years=num('external_cash_years', 'External cash years', 0, 50) or None,
            short_term_years=num('short_term_years', 'Short-term years', 0, 50) or None,
            equity_floor_pct=num('equity_floor_pct', 'Equity floor', 0, 100)
            if (f.get('equity_floor_pct') or '').strip() else 10.0)
        raw = (f.get('withdrawal_account_id') or '').strip()
        acct = Account.query.filter_by(id=int(raw), portfolio_id=P.id).first() if raw.isdigit() else None
        values['withdrawal_account_id'] = acct.id if acct else None
    except ValueError as exc:
        flash(str(exc), 'error')
        return redirect(url_for('settings', _anchor='spending'))
    for k, v in values.items():
        setattr(P, k, v)
    if not need:
        P.planned_withdrawal = None
    db.session.commit()
    flash('Spending tiers saved.' if need else 'Spending tiers turned off.', 'success')
    return redirect(url_for('settings', _anchor='spending'))


def _buying_order_notice(P):
    try:
        return json.loads(P.buying_order_notice) if P.buying_order_notice else None
    except ValueError:
        return None


def _class_order_summaries(P):
    """What the Settings card shows for each asset class: its own buying order, or its group's."""
    in_group = {m.asset_class_id: g for g in groups_of(P) for m in g.members}
    out = []
    for ac in _p_asset_classes():
        orders = {}
        for pref in ac.buying_order:
            orders.setdefault(pref.account_type, []).append(pref.security.ticker)
        out.append({'ac': ac, 'group': in_group.get(ac.id),
                    'orders': [(t, orders.get(t, [])) for t in class_types_to_show(P, ac)] if orders else []})
    return out


@app.route('/settings/buying-order/<int:class_id>', methods=['GET', 'POST'])
@login_required
def edit_class_order(class_id):
    P = current_portfolio()
    ac = _get(AssetClass, class_id)
    if request.method == 'POST':
        try:
            save_class_order(P, ac, request.form)
            db.session.commit()
        except EntryError as exc:
            db.session.rollback()
            flash(f'Nothing was saved. {exc}', 'error')
            return _class_order_form(P, _get(AssetClass, class_id), request.form), 400
        flash(f'Buying order for {ac.name} ' + ('removed: any of its securities can be bought in any account.'
                                                 if request.form.get('clear') == '1' else 'saved.'), 'success')
        for w in class_order_warnings(P, ac):
            flash(w, 'warning')
        return redirect(url_for('settings', _anchor='buying-order'))
    return _class_order_form(P, ac)


def _class_order_form(P, ac, form=None):
    saved = {}
    for pref in ac.buying_order:
        saved.setdefault(pref.account_type, []).append(str(pref.security_id))
    orders = []
    for t in class_types_to_show(P, ac):
        chosen = form.getlist(f'order_{t}') if form else saved.get(t, [])
        n = max(3, len([c for c in chosen if c]) + 1)
        orders.append({'type': t, 'chosen': (chosen + [''] * n)[:n],
                       'accounts': [a.name for a in _p_accounts() if account_type_key(a) == t]})
    group = next((g for g in groups_of(P) for m in g.members if m.asset_class_id == ac.id), None)
    securities = sorted(ac.securities, key=lambda s: s.ticker)
    return render_template('edit_class_order.html', ac=ac, orders=orders, securities=securities, group=group,
                           has_order=bool(ac.buying_order))


@app.route('/settings/buying-order/notice/dismiss', methods=['POST'])
@login_required
def dismiss_buying_order_notice():
    P = current_portfolio()
    P.buying_order_notice = None
    db.session.commit()
    return redirect(url_for('settings', _anchor='buying-order'))


def _group_summaries(P):
    """What the Settings card shows for each group."""
    out = []
    for grp in groups_of(P):
        orders = {}
        for pref in grp.preferences:
            orders.setdefault(pref.account_type, []).append(pref.security.ticker)
        ids = {m.asset_class_id for m in grp.members}
        out.append({'group': grp, 'orders': [(t, orders.get(t, [])) for t in types_to_show(P, grp)],
                    'caps': [s for s in _p_securities()
                             if s.portfolio_cap_pct is not None and set(s.class_weights) <= ids]})
    return out


@app.route('/settings/groups/new', methods=['GET', 'POST'])
@app.route('/settings/groups/<int:group_id>', methods=['GET', 'POST'])
@login_required
def edit_group(group_id=None):
    P = current_portfolio()
    grp = _get(AllocationGroup, group_id) if group_id else None
    if request.method == 'POST':
        try:
            grp, left = save_group(P, request.form, grp)
            db.session.commit()
        except EntryError as exc:
            db.session.rollback()
            flash(f'Nothing was saved. {exc}', 'error')
            # Show what was typed again, so one mistake doesn't mean starting over
            grp = _get(AllocationGroup, group_id) if group_id else None
            return _group_form(P, grp, request.form), 400
        flash(f'Group {grp.name} saved.', 'success')
        if left:
            flash(f'{", ".join(left)} left the group and {"have" if len(left) > 1 else "has"} no target now. '
                  'Set one on the Targets page.', 'warning')
        for w in group_warnings(P, grp):
            flash(w, 'warning')
        return redirect(url_for('settings', _anchor='groups'))
    return _group_form(P, grp)


def _group_form(P, grp, form=None):
    _, pct, _ = calculate_portfolio_allocation(P, get_exchange_rates(P))
    members = {m.asset_class_id: m for m in grp.members} if grp else {}
    elsewhere = {m.asset_class_id: o.name for o in groups_of(P) if o is not grp for m in o.members}
    targets = {t.asset_class_id: t.target_percentage for t in single_targets(P)}
    num = lambda v: '' if v is None else f'{v:g}'  # noqa: E731
    classes = []
    for ac in _p_asset_classes():
        m = members.get(ac.id)
        classes.append({
            'ac': ac, 'current': pct.get(ac.id, 0.0), 'target': targets.get(ac.id), 'elsewhere': elsewhere.get(ac.id),
            'on': form.get(f'member_{ac.id}') == 'on' if form else m is not None,
            'min': form.get(f'min_{ac.id}', '') if form else num(m and m.min_percentage),
            'max': form.get(f'max_{ac.id}', '') if form else num(m and m.max_percentage)})
    saved = {}
    for pref in (grp.preferences if grp else []):
        saved.setdefault(pref.account_type, []).append(str(pref.security_id))
    orders = []
    for t in types_to_show(P, grp):
        chosen = form.getlist(f'order_{t}') if form else saved.get(t, [])
        n = max(3, len([c for c in chosen if c]) + 1)
        orders.append({'type': t, 'chosen': (chosen + [''] * n)[:n],
                       'accounts': [a.name for a in _p_accounts() if account_type_key(a) == t]})
    securities = [s for s in _p_securities() if not s.is_hybrid and s.asset_class is not None]
    caps = {s.id: form.get(f'cap_{s.id}', '') if form else num(s.portfolio_cap_pct) for s in securities}
    return render_template('edit_group.html', group=grp, classes=classes, orders=orders, securities=securities, caps=caps,
                           name=form.get('name', '') if form else (grp.name if grp else ''),
                           target=form.get('target', '') if form else (num(grp.target_percentage) if grp else ''))


@app.route('/settings/groups/<int:group_id>/delete', methods=['POST'])
@login_required
def delete_group(group_id):
    grp = _get(AllocationGroup, group_id)
    name, classes = grp.name, ', '.join(m.asset_class.name for m in grp.members)
    PlanOverride.query.filter_by(group_id=grp.id).delete()
    db.session.delete(grp)
    db.session.commit()
    flash(f'Group {name} deleted. {classes} have no target now – set them here before you generate a plan.', 'warning')
    return redirect(url_for('targets'))


FX_TIER_ROWS = 6


def _parse_fx_tiers(form) -> list:
    """[[from amount, % fee], …] from the Settings rows fx_from_N / fx_pct_N. Blank rows are
    skipped; the first must start at 0 and the amounts must go up. Raises ValueError."""
    tiers = []
    for n in range(1, FX_TIER_ROWS + 1):
        raw_from = (form.get(f'fx_from_{n}') or '').strip().replace(',', '').replace('$', '')
        raw_pct = (form.get(f'fx_pct_{n}') or '').strip().rstrip('%')
        if not raw_from and not raw_pct:
            continue
        try:
            lo, pct = float(raw_from or 0), float(raw_pct or 0)
        except ValueError:
            raise ValueError('Conversion fee rows need an amount and a percentage.')
        if lo < 0 or not 0 <= pct <= 100:
            raise ValueError('Conversion fee amounts must be 0 or more, and fees between 0% and 100%.')
        tiers.append([lo, pct])
    tiers.sort()
    if tiers and tiers[0][0] != 0:
        raise ValueError('The first conversion fee row must start at 0, so every amount has a fee.')
    if len({lo for lo, _ in tiers}) != len(tiers):
        raise ValueError('Two conversion fee rows start at the same amount.')
    return tiers if any(pct for _, pct in tiers) else []


@app.route('/settings/update', methods=['POST'])
@login_required
def update_settings():
    """Rebalancing settings belong to the active portfolio; the price sheet to the login."""
    P = current_portfolio()
    base_currency = request.form.get('base_currency')
    if base_currency not in ('CAD', 'USD'):
        flash('Invalid currency selection', 'error')
        return redirect(url_for('settings'))
    try:
        threshold = max(0.0, float(request.form.get('balanced_threshold', 0.5)))
        trade_cost = max(0.0, float(request.form.get('trade_cost') or 0))
    except ValueError:
        flash('Threshold and trade cost must be numbers', 'error')
        return redirect(url_for('settings'))
    link = request.form.get('sl_link_portfolio_id') or None
    if link is not None:
        other = Portfolio.query.filter_by(id=int(link), user_id=current_user.id).first()
        link = other.id if other is not None and other.id != P.id else None
    P.base_currency = base_currency
    P.precision_rebalancing = request.form.get('precision_rebalancing') == 'on'
    P.balanced_threshold, P.trade_cost = threshold, trade_cost
    mode = request.form.get('taxable_sell_mode', 'ask')
    P.taxable_sell_mode = mode if mode in ('never', 'ask', 'allow') else 'ask'
    P.allow_loss_sells = request.form.get('allow_loss_sells') == 'on'
    raw = (request.form.get('loss_switch_min_pct') or '').strip().rstrip('%')
    if raw:
        try:
            P.loss_switch_min_pct = max(1.0, min(float(raw), 100.0))
        except ValueError:
            flash('Loss-switch threshold must be a percentage', 'error')
            return redirect(url_for('settings'))
    if request.form.get('fx_tiers_shown') == '1':
        try:
            tiers = _parse_fx_tiers(request.form)
        except ValueError as exc:
            flash(str(exc), 'error')
            return redirect(url_for('settings'))
        P.fx_fee_tiers = json.dumps(tiers) if tiers else None
    P.sl_link_portfolio_id = link
    raw = (request.form.get('manual_price_max_days') or '').strip()
    if raw:
        try:
            P.manual_price_max_days = max(0, min(int(float(raw)), 365))
        except (ValueError, OverflowError):
            flash('Days before checking typed prices must be a whole number', 'error')
            return redirect(url_for('settings'))
    price_sheet_id = request.form.get('price_sheet_id', '').strip()
    if price_sheet_id and price_sheet_id != current_user.price_sheet_id:
        current_user.price_sheet_id = price_sheet_id
        current_user.price_sheet_snapshot = None     # the old sheet's tickers say nothing about the new one
        current_user.prices_updated_at = None        # read the new sheet on the next page
    raw = (request.form.get('price_refresh_minutes') or '').strip()
    if raw:
        try:
            current_user.price_refresh_minutes = max(0, min(int(float(raw)), 24 * 60))
        except ValueError:
            flash('Price refresh interval must be a whole number of minutes', 'error')
            return redirect(url_for('settings'))
    db.session.commit()
    flash('Settings updated successfully', 'success')
    return redirect(url_for('settings'))


# ---------------------------------------------------------------------------
# Routes – Portfolios
# ---------------------------------------------------------------------------
# Pages that make sense in any portfolio; after switching we return to one of these
# (a page about a specific holding/security would 404 in the other portfolio).
_SWITCH_SAFE_PATHS = {'/dashboard', '/accounts', '/holdings', '/targets', '/securities',
                      '/rebalance', '/settings', '/portfolios', '/setup/accounts', '/setup/targets'}


def _owned_portfolio(portfolio_id):
    p = Portfolio.query.filter_by(id=portfolio_id, user_id=current_user.id).first()
    if p is None:
        abort(404)
    return p


@app.route('/portfolios')
@login_required
def portfolios():
    rows = []
    fx = get_exchange_rates(None)
    for p in Portfolio.query.filter_by(user_id=current_user.id).order_by(Portfolio.id).all():
        _, _, total = calculate_portfolio_allocation(p, fx)
        rows.append({'portfolio': p, 'accounts': len(p.accounts), 'securities': len(p.securities),
                     'total': total})
    return render_template('portfolios.html', rows=rows)


@app.route('/portfolios/add', methods=['POST'])
@login_required
def add_portfolio():
    name = request.form.get('name', '').strip()
    if not name:
        flash('Portfolio name is required', 'error')
        return redirect(url_for('portfolios'))
    src = current_portfolio()
    new = Portfolio(user_id=current_user.id, name=name, base_currency=src.base_currency)
    db.session.add(new)
    db.session.flush()
    if request.form.get('copy_setup') == 'on':
        _copy_setup(src, new)
    db.session.commit()
    session['portfolio_id'] = new.id
    flash(f'Portfolio "{name}" created and selected.'
          + (' Asset classes, securities and targets were copied – it has no accounts or holdings yet.'
             if request.form.get('copy_setup') == 'on' else ''), 'success')
    return redirect(url_for('setup_accounts'))


def _copy_setup(src, dst):
    """One-off convenience copy of asset classes, securities and targets. The copies are
    independent rows: nothing links the two portfolios afterwards (prices excepted)."""
    ac_map = {}
    for ac in src.asset_classes:
        ac_map[ac.id] = AssetClass(portfolio_id=dst.id, name=ac.name)
        db.session.add(ac_map[ac.id])
    db.session.flush()
    sec_map = {}
    for sec in src.securities:
        sec_map[sec.id] = Security(
            portfolio_id=dst.id, ticker=sec.ticker, name=sec.name, asset_class_id=ac_map[sec.asset_class_id].id,
            currency=sec.currency, auto_update_price=sec.auto_update_price,
            is_illiquid=sec.is_illiquid, is_managed=sec.is_managed, last_price=sec.last_price,
            price_updated_at=sec.price_updated_at, buy_status=sec.buy_status,
            allocations=[SecurityAllocation(asset_class_id=ac_map[a.asset_class_id].id, percentage=a.percentage)
                         for a in sec.allocations],
            account_limit=sec.account_limit, portfolio_cap_pct=sec.portfolio_cap_pct, short_term=sec.short_term, migration_sl_link=sec.migration_sl_link)
        db.session.add(sec_map[sec.id])
    db.session.flush()
    # Default replacements point at the copies, never across portfolios. Per-account
    # overrides aren't copied: the new portfolio has its own accounts.
    for sec in src.securities:
        if sec.replaced_by_id in sec_map:
            sec_map[sec.id].replaced_by_id = sec_map[sec.replaced_by_id].id
    for t in src.targets:
        db.session.add(Target(user_id=dst.user_id, portfolio_id=dst.id,
                              asset_class_id=ac_map[t.asset_class_id].id, target_percentage=t.target_percentage))
    for grp in src.allocation_groups:             # buying orders are by account type, so they carry over
        db.session.add(AllocationGroup(
            portfolio_id=dst.id, name=grp.name, target_percentage=grp.target_percentage,
            members=[AllocationGroupMember(asset_class_id=ac_map[m.asset_class_id].id, min_percentage=m.min_percentage,
                                           max_percentage=m.max_percentage) for m in grp.members],
            preferences=[GroupAccountPreference(account_type=x.account_type, rank=x.rank,
                                                security_id=sec_map[x.security_id].id) for x in grp.preferences]))
    for ac in src.asset_classes:                  # a class's own buying order, likewise
        for x in ac.buying_order:
            db.session.add(ClassAccountPreference(asset_class_id=ac_map[ac.id].id, account_type=x.account_type,
                                                  rank=x.rank, security_id=sec_map[x.security_id].id))


@app.route('/portfolios/<int:portfolio_id>/switch', methods=['POST'])
@login_required
def switch_portfolio(portfolio_id):
    p = _owned_portfolio(portfolio_id)
    session['portfolio_id'] = p.id
    back = urlparse(request.referrer or '').path
    return redirect(back if back in _SWITCH_SAFE_PATHS else url_for('dashboard'))


@app.route('/portfolios/<int:portfolio_id>/rename', methods=['POST'])
@login_required
def rename_portfolio(portfolio_id):
    p = _owned_portfolio(portfolio_id)
    name = request.form.get('name', '').strip()
    if name:
        p.name = name
        db.session.commit()
        flash(f'Renamed to "{name}".', 'success')
    return redirect(url_for('portfolios'))


@app.route('/portfolios/<int:portfolio_id>/delete', methods=['POST'])
@login_required
def delete_portfolio(portfolio_id):
    p = _owned_portfolio(portfolio_id)
    if Portfolio.query.filter_by(user_id=current_user.id).count() <= 1:
        flash("You can't delete your only portfolio.", 'error')
        return redirect(url_for('portfolios'))
    if request.form.get('confirm_name', '').strip() != p.name:
        flash(f'Type the portfolio name ("{p.name}") to confirm deleting it.', 'error')
        return redirect(url_for('portfolios'))
    name = p.name
    # No ORM cascade for these – remove explicitly, and unhook any superficial-loss links.
    RebalanceTransaction.query.filter_by(portfolio_id=p.id).delete()
    PendingRedemption.query.filter_by(portfolio_id=p.id).delete()
    Portfolio.query.filter_by(sl_link_portfolio_id=p.id).update({'sl_link_portfolio_id': None})
    Portfolio.query.filter_by(household_portfolio_id=p.id).update({'household_portfolio_id': None})
    db.session.delete(p)
    db.session.commit()
    if session.get('portfolio_id') == portfolio_id:
        session.pop('portfolio_id', None)
    g.pop('portfolio', None)
    flash(f'Portfolio "{name}" and everything in it was deleted.', 'success')
    return redirect(url_for('portfolios'))


# ---------------------------------------------------------------------------
# Routes – Exchange Rates
# ---------------------------------------------------------------------------
@app.route('/exchange-rates')
@login_required
def exchange_rates_view():
    rates = ExchangeRate.query.order_by(ExchangeRate.date.desc()).limit(50).all()
    return render_template('exchange_rates.html', rates=rates)


@app.route('/exchange-rates/update', methods=['POST'])
@login_required
def update_exchange_rates():
    from services.fx import fetch_exchange_rate
    currencies = ['CAD', 'USD']
    updated = sum(
        1 for f in currencies for t in currencies
        if f != t and fetch_exchange_rate(f, t)
    )
    flash(f'Updated {updated} exchange rates', 'success')
    return redirect(url_for('exchange_rates_view'))


@app.route('/exchange-rates/add', methods=['POST'])
@login_required
def add_exchange_rate():
    from_currency = request.form.get('from_currency')
    to_currency = request.form.get('to_currency')
    rate = request.form.get('rate')
    if not all([from_currency, to_currency, rate]):
        flash('All fields are required', 'error')
        return redirect(url_for('exchange_rates_view'))
    db.session.add(ExchangeRate(
        from_currency=from_currency,
        to_currency=to_currency,
        rate=float(rate),
        source='manual',
    ))
    db.session.commit()
    flash('Exchange rate added successfully', 'success')
    return redirect(url_for('exchange_rates_view'))


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
@app.route('/api/holdings', methods=['GET'])
@login_required
def api_get_holdings():
    accounts = _p_accounts()
    exchange_rates = get_exchange_rates(current_portfolio())
    return jsonify([
        {
            'account': account.name,
            'account_type': account.account_type,
            'ticker': h.security.ticker,
            'name': h.security.name,   
            'quantity': h.quantity,
            'price': h.price,
            'currency': h.security.currency,  
            'value': h.market_value,
            'value_base_currency': h.market_value_in_base_currency(exchange_rates),
            'asset_class': h.security.asset_class.name,
            'asset_classes': {a.asset_class.name: a.percentage for a in h.security.allocations}
                             or {h.security.asset_class.name: 100.0},
            'buy_status': h.security.buy_status or BUY_OPEN,
            'is_illiquid': h.security.is_illiquid,
            'is_managed': h.security.is_managed,
            'account_limit': h.security.account_limit,
            'broker_accounts': h.broker_account_count,
            'book_value_as_of': h.book_value_as_of.isoformat() if h.book_value_as_of else None,
        }
        for account in accounts
        for h in account.holdings
    ])


@app.route('/api/fx/boc', methods=['GET'])
@login_required
def api_boc_rate():
    """Bank of Canada rate currency→portfolio base currency for a date (prefills the
    exchange-rate field when a taxable foreign-currency trade is recorded)."""
    ccy = (request.args.get('currency') or '').upper()
    on = _parse_date(request.args.get('date')) or date.today()
    base = current_portfolio().base_currency or 'CAD'
    if ccy not in CURRENCIES or on > date.today():
        return jsonify({'error': 'Unsupported currency or date'}), 400
    try:
        rate, observed = boc_rate(ccy, base, on)
    except BocRateError as exc:
        return jsonify({'error': str(exc)}), 502
    return jsonify({'rate': round(rate, 6), 'observed_on': observed.isoformat(), 'from': ccy, 'to': base,
                    'source': 'boc'})


@app.route('/api/portfolio/summary', methods=['GET'])
@login_required
def api_portfolio_summary():
    P = current_portfolio()
    exchange_rates = get_exchange_rates(P)
    allocation, allocation_pct, total_value = calculate_portfolio_allocation(P, exchange_rates)
    return jsonify({
        'portfolio': P.name,
        'total_value': total_value,
        'base_currency': P.base_currency,
        'num_accounts': len(P.accounts),
        'asset_allocation': dict(allocation),
        'asset_allocation_pct': dict(allocation_pct),
    })


# ---------------------------------------------------------------------------
# Error handlers
# ---------------------------------------------------------------------------
@app.errorhandler(404)
def not_found(error):
    return render_template('404.html'), 404

@app.errorhandler(500)
def internal_error(error):
    db.session.rollback()
    return render_template('500.html'), 500

@app.errorhandler(403)
def forbidden(error):
    return render_template('403.html'), 403


# ---------------------------------------------------------------------------
# Startup
# ---------------------------------------------------------------------------
# Schema/data upgrades for existing databases live in migrations.py.
def _backfill_prices():
    """One price per security: fill Security.last_price from holdings where missing,
    then repair holdings stuck at price 0."""
    changed = False
    for sec in Security.query.filter(Security.last_price.is_(None)).all():
        h = (Holding.query.filter(Holding.security_id == sec.id, Holding.price > 0)
             .order_by(Holding.updated_at.desc()).first())
        if h:
            sec.last_price = h.price
            changed = True
    for h in Holding.query.filter((Holding.price.is_(None)) | (Holding.price <= 0)).all():
        if h.security and h.security.last_price:
            h.price = h.security.last_price
            changed = True
    if changed:
        db.session.commit()
        log.info('Backfilled security prices.')


def _init_db():
    with app.app_context():
        try:
            check_database_present(db.engine.url)
        except RuntimeError as e:
            # gunicorn's error log is a file under /app/logs; stderr reaches `docker logs` too.
            print(e, file=sys.stderr, flush=True)
            raise
        db.create_all()
        migrations.run_all()
        _backfill_prices()
        log.info('Database schema ensured.')


_init_db()

if __name__ == '__main__':
    app.run(debug=os.getenv('FLASK_ENV') != 'production', host='0.0.0.0', port=5000)

