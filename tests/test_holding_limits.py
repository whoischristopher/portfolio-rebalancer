"""Per-account maximum allocation (e.g. a private equity fund the broker caps at $220k per
account): the plan never buys a holding past account_limit × broker accounts, spills the
rest into other accounts with room, and says so when every account is full.

Run:  python -m pytest tests/ -q
"""
import os
import sys
import tempfile
import uuid
from datetime import datetime

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from services.optimizer import AccountIn, HoldingLimit, PositionIn, Problem, SecurityIn, solve  # noqa: E402

EQ, PRIV = 1, 2
NAMES = {EQ: "Equity", PRIV: "Private Equity"}
RRSP, TFSA = 1, 2
XEQT, PE = 10, 20


def _problem(rrsp_cash, tfsa_cash, pe_rrsp, pe_tfsa, limits, targets=None):
    secs = [SecurityIn(XEQT, "XEQT", EQ, 40, 40, "CAD"),
            SecurityIn(PE, "PE", PRIV, 1, 1, "CAD", sellable=False, managed=True)]
    accts = [AccountIn(RRSP, "RRSP", False, rrsp_cash), AccountIn(TFSA, "TFSA", False, tfsa_cash)]
    pos = [PositionIn(RRSP, XEQT, 10_000), PositionIn(TFSA, XEQT, 5_000)]
    if pe_rrsp:
        pos.append(PositionIn(RRSP, PE, pe_rrsp))
    if pe_tfsa:
        pos.append(PositionIn(TFSA, PE, pe_tfsa))
    levels = {(a, s): 0 for a in (RRSP, TFSA) for s in (XEQT, PE)}
    return Problem(accounts=accts, securities=secs, positions=pos, targets=targets or {EQ: 60, PRIV: 40},
                   class_names=NAMES, buy_levels=levels, holding_limits=limits)


def _limit(held, per_account=220_000, n=1):
    return HoldingLimit(room=max(0.0, per_account * n - held), limit=per_account * n, broker_accounts=n)


def _bought(res, account, security):
    return sum(t.amount_base for t in res.trades
               if t.action == "BUY" and t.account_id == account and t.security_id == security)


def test_buy_stops_at_the_limit_and_spills_to_the_other_account():
    # Total 1.2M after cash → PE target 480k; RRSP PE has 20k of room, TFSA none yet held (220k room).
    limits = {(RRSP, PE): _limit(200_000), (TFSA, PE): _limit(0)}
    res = solve(_problem(400_000, 200_000, 200_000, 0, limits))
    assert _bought(res, RRSP, PE) <= 20_000 + 0.01
    assert _bought(res, TFSA, PE) <= 220_000 + 0.01
    assert _bought(res, RRSP, PE) + _bought(res, TFSA, PE) > 200_000      # it did use the room
    assert any("up to its per-account limit" in n for n in res.notes)


def test_full_everywhere_says_open_another_account():
    limits = {(RRSP, PE): _limit(220_000), (TFSA, PE): _limit(230_000)}   # TFSA grew past its limit
    res = solve(_problem(400_000, 200_000, 220_000, 230_000, limits))
    assert _bought(res, RRSP, PE) == 0 and _bought(res, TFSA, PE) == 0
    assert not [t for t in res.trades if t.security_id == PE and t.action == "SELL"]   # never trimmed
    note = next(n for n in res.notes if "below target" in n)
    assert "open another broker account" in note and "RRSP" in note and "TFSA" in note


def test_second_broker_account_doubles_the_room():
    limits = {(RRSP, PE): _limit(220_000, n=2), (TFSA, PE): _limit(0, per_account=0.0)}
    limits[(TFSA, PE)] = HoldingLimit(room=0.0, limit=0.0)   # nothing allowed in the TFSA
    res = solve(_problem(400_000, 0, 220_000, 0, limits))
    assert 0 < _bought(res, RRSP, PE) <= 220_000 + 0.01
    assert any("2 broker accounts" in n for n in res.notes)


def test_fractional_final_buy_respects_the_limit():
    # Only PE is underweight and the RRSP has far more cash than PE room: leftover cash must
    # not be pushed into PE past the limit by the fractional final buy.
    limits = {(RRSP, PE): _limit(219_500), (TFSA, PE): HoldingLimit(room=0.0, limit=0.0)}
    res = solve(_problem(50_000, 0, 219_500, 0, limits, targets={EQ: 50, PRIV: 50}))
    assert _bought(res, RRSP, PE) <= 500 + 0.01


def test_no_limits_is_unchanged():
    a = solve(_problem(400_000, 200_000, 200_000, 0, {}))
    assert _bought(a, RRSP, PE) + _bought(a, TFSA, PE) > 260_000


# --------------------------------------------------------------------------- #
# Through the app: security limit, holding broker-account count, holdings page
# --------------------------------------------------------------------------- #
@pytest.fixture()
def app_pe():
    pytest.importorskip("flask_sqlalchemy")
    pytest.importorskip("flask_login")
    pytest.importorskip("authlib")
    if "app" not in sys.modules:
        os.environ.setdefault("SECRET_KEY", "test")
        os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'portfolio.db')}"
    from app import app, db
    from models import Account, AssetClass, ExchangeRate, Holding, Portfolio, Security, Target, User
    with app.app_context():
        if not ExchangeRate.query.count():
            for frm, to, r in (("USD", "CAD", 1.38), ("CAD", "USD", 1 / 1.38)):
                db.session.add(ExchangeRate(from_currency=frm, to_currency=to, rate=r,
                                            date=datetime.utcnow(), source="test"))
        tag = uuid.uuid4().hex[:8]
        u = User(google_id=f"hl-{tag}", email=f"hl-{tag}@example.com", name="Limits")
        db.session.add(u); db.session.flush()
        p = Portfolio(user_id=u.id, name="Mine", base_currency="CAD", taxable_sell_mode="ask", balanced_threshold=0.5)
        db.session.add(p); db.session.flush()
        eq, pv = AssetClass(portfolio_id=p.id, name="Equity"), AssetClass(portfolio_id=p.id, name="Private Equity")
        db.session.add_all([eq, pv]); db.session.flush()
        xeqt = Security(portfolio_id=p.id, ticker="XEQT", asset_class_id=eq.id, currency="CAD", last_price=40.0)
        pe = Security(portfolio_id=p.id, ticker="PE", asset_class_id=pv.id, currency="CAD", last_price=1.0,
                      is_illiquid=True, is_managed=True, auto_update_price=False)
        db.session.add_all([xeqt, pe]); db.session.flush()
        tfsa = Account(user_id=u.id, portfolio_id=p.id, name="TFSA", account_type="TFSA", is_registered=True,
                       cash_balance=300_000)
        db.session.add(tfsa); db.session.flush()
        h = Holding(account_id=tfsa.id, security_id=pe.id, quantity=210_000, price=1.0)
        db.session.add_all([h, Holding(account_id=tfsa.id, security_id=xeqt.id, quantity=10_000, price=40.0),
                            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=eq.id, target_percentage=50),
                            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=pv.id, target_percentage=50)])
        db.session.commit()
        ids = dict(user=u.id, p=p.id, tfsa=tfsa.id, pe=pe.id, h=h.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(ids["user"]); s["_fresh"] = True; s["portfolio_id"] = ids["p"]
    return app, db, c, ids


def _pe_bought(app, ids):
    from models import RebalanceTransaction
    with app.app_context():
        return sum(t.amount for t in RebalanceTransaction.query.filter_by(
            portfolio_id=ids["p"], executed=False, security_id=ids["pe"], action="BUY"))


def test_limit_set_on_security_and_holding_is_enforced(app_pe):
    app, db, c, ids = app_pe
    c.post("/rebalance/generate")
    assert _pe_bought(app, ids) > 10_000                     # no limit yet: buys well past 220k

    c.post(f"/securities/{ids['pe']}/edit", data={"ticker": "PE", "currency": "CAD", "account_limit": "220000",
                                                   "is_illiquid": "on", "is_managed": "on"})
    c.post("/rebalance/generate")
    assert _pe_bought(app, ids) <= 10_000 + 0.01
    page = c.get("/holdings").get_data(as_text=True)
    assert "room" in page

    c.post(f"/holdings/{ids['h']}/edit", data={"account_id": ids["tfsa"], "security_id": ids["pe"],
                                               "quantity": "210000", "price": "1", "broker_accounts": "2"})
    from models import Holding
    with app.app_context():
        assert db.session.get(Holding, ids["h"]).broker_accounts == 2
    c.post("/rebalance/generate")
    assert 10_000 < _pe_bought(app, ids) <= 230_000 + 0.01
    assert "Broker accounts holding it" in c.get(f"/holdings/{ids['h']}/edit").get_data(as_text=True)


def test_blank_limit_clears_it(app_pe):
    app, db, c, ids = app_pe
    from models import Security
    c.post(f"/securities/{ids['pe']}/edit", data={"ticker": "PE", "currency": "CAD", "account_limit": "220000"})
    c.post(f"/securities/{ids['pe']}/edit", data={"ticker": "PE", "currency": "CAD", "account_limit": ""})
    with app.app_context():
        assert db.session.get(Security, ids["pe"]).account_limit is None
