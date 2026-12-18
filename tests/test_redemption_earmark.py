"""Earmarked redemption proceeds: while a redemption of an illiquid holding is pending, its
expected proceeds count as cash in the same account. The buys they pay for are planned now,
marked as waiting, and can't be recorded until the money arrives. Proceeds marked as
withdrawn are left out of the plan altogether.

Run:  python -m pytest tests/ -q
"""
import os
import sys
import tempfile
import uuid
from datetime import datetime

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from services.optimizer import AccountIn, Trade  # noqa: E402


# --------------------------------------------------------------------------- #
# split_awaiting (pure)
# --------------------------------------------------------------------------- #
def _buy(acc, sec, qty, price):
    return Trade(account_id=acc, security_id=sec, action="BUY", quantity=qty, price_native=price,
                 currency="CAD", amount_base=qty * price)


def _split(trades, accounts, cost=0.0):
    pytest.importorskip("flask_sqlalchemy")
    from rebalancer import split_awaiting
    return split_awaiting(trades, accounts, cost)


def test_no_awaiting_cash_leaves_the_plan_alone():
    trades = [_buy(1, 1, 100, 10.0)]
    assert _split(trades, [AccountIn(1, "RRSP", False, 1000.0)]) == [(trades[0], False)]


def test_buy_bigger_than_the_cash_here_is_split():
    acc = AccountIn(1, "RRSP", False, cash=55_000.0, awaiting=50_000.0)
    out = _split([_buy(1, 1, 2_000, 25.0)], [acc])
    (now, w1), (later, w2) = out
    assert not w1 and w2
    assert now.quantity == 200 and now.amount_base == 5_000
    assert later.quantity == 1_800


def test_whole_buys_that_fit_go_before_a_split():
    acc = AccountIn(1, "RRSP", False, cash=50_500.0, awaiting=50_000.0)   # $500 here: too little to split
    big, small = _buy(1, 1, 2_000, 25.0), _buy(1, 2, 40, 10.0)
    out = dict((t.security_id, w) for t, w in _split([big, small], [acc]))
    assert out == {1: True, 2: False}


def test_sales_in_the_account_pay_for_buys_now():
    acc = AccountIn(1, "RRSP", False, cash=50_000.0, awaiting=50_000.0)
    sell = Trade(1, 3, "SELL", 400, 25.0, "CAD", 10_000.0)
    out = _split([sell, _buy(1, 1, 400, 25.0), _buy(1, 2, 5_000, 10.0)], [acc])
    waiting = {t.security_id for t, w in out if w}
    assert waiting == {2}


def test_other_accounts_are_untouched():
    accs = [AccountIn(1, "RRSP", False, 50_000.0, awaiting=50_000.0), AccountIn(2, "TFSA", False, 1_000.0)]
    out = _split([_buy(2, 1, 100, 10.0), _buy(1, 1, 100, 10.0)], accs)
    assert {(t.account_id, w) for t, w in out} == {(2, False), (1, True)}


# --------------------------------------------------------------------------- #
# Through the app
# --------------------------------------------------------------------------- #
@pytest.fixture()
def redeeming():
    """$1M portfolio. The RRSP holds $200K of a closed private fund (target 10%), so $100K is
    redeemed; the RRSP has $5K of cash, the non-registered account none."""
    pytest.importorskip("flask_sqlalchemy")
    pytest.importorskip("flask_login")
    pytest.importorskip("authlib")
    if "app" not in sys.modules:
        os.environ.setdefault("SECRET_KEY", "test")
        os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'portfolio.db')}"
    from app import app, db
    from models import (BUY_CLOSED, Account, AssetClass, ExchangeRate, Holding, PendingRedemption, Portfolio,
                        Security, Target, User)
    with app.app_context():
        if not ExchangeRate.query.count():
            for frm, to, r in (("USD", "CAD", 1.38), ("CAD", "USD", 1 / 1.38)):
                db.session.add(ExchangeRate(from_currency=frm, to_currency=to, rate=r,
                                            date=datetime.utcnow(), source="test"))
        tag = uuid.uuid4().hex[:8]
        u = User(google_id=f"rd-{tag}", email=f"rd-{tag}@example.com", name="Redeem")
        db.session.add(u); db.session.flush()
        p = Portfolio(user_id=u.id, name="Mine", base_currency="CAD", taxable_sell_mode="never",
                      balanced_threshold=0.5)
        db.session.add(p); db.session.flush()
        pe, eq, bd = (AssetClass(portfolio_id=p.id, name=n) for n in ("Private equity", "Equity", "Bonds"))
        db.session.add_all([pe, eq, bd]); db.session.flush()
        fund = Security(portfolio_id=p.id, ticker="PEFUND", asset_class_id=pe.id, currency="CAD", last_price=1.0,
                        is_illiquid=True, buy_status=BUY_CLOSED, auto_update_price=False)
        xeqt = Security(portfolio_id=p.id, ticker="XEQT", asset_class_id=eq.id, currency="CAD", last_price=25.0)
        zag = Security(portfolio_id=p.id, ticker="ZAG", asset_class_id=bd.id, currency="CAD", last_price=10.0)
        db.session.add_all([fund, xeqt, zag]); db.session.flush()
        rrsp = Account(user_id=u.id, portfolio_id=p.id, name="RRSP", account_type="RRSP", is_registered=True,
                       cash_balance=5_000)
        nr = Account(user_id=u.id, portfolio_id=p.id, name="Joint", account_type="Non-Registered",
                     is_registered=False)
        db.session.add_all([rrsp, nr]); db.session.flush()
        db.session.add_all([
            Holding(account_id=rrsp.id, security_id=fund.id, quantity=200_000, price=1.0),
            Holding(account_id=rrsp.id, security_id=xeqt.id, quantity=16_000, price=25.0),
            Holding(account_id=rrsp.id, security_id=zag.id, quantity=20_000, price=10.0),
            Holding(account_id=nr.id, security_id=xeqt.id, quantity=4_000, price=25.0, book_value=100_000),
            Holding(account_id=nr.id, security_id=zag.id, quantity=10_000, price=10.0, book_value=100_000),
            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=pe.id, target_percentage=10),
            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=eq.id, target_percentage=55),
            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=bd.id, target_percentage=35),
        ])
        db.session.commit()
        ids = dict(user=u.id, p=p.id, rrsp=rrsp.id, nr=nr.id, fund=fund.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(ids["user"]); s["_fresh"] = True; s["portfolio_id"] = ids["p"]
    return app, db, c, ids


def _plan(app, ids):
    from models import RebalanceTransaction
    with app.app_context():
        return [dict(id=t.id, account=t.account_id, action=t.action, amount=t.amount, waiting=t.awaiting_redemption,
                     order=t.execution_order)
                for t in RebalanceTransaction.query.filter_by(portfolio_id=ids["p"], executed=False)]


def _redeem(c, ids, **extra):
    c.post("/redemptions/add", data={"account_id": ids["rrsp"], "security_id": ids["fund"], "quantity": 100_000,
                                     "skip_price_check": "1", **extra})


def test_proceeds_are_earmarked_for_waiting_buys(redeeming):
    app, db, c, ids = redeeming
    _redeem(c, ids)
    plan = _plan(app, ids)
    buys = [t for t in plan if t["action"] == "BUY"]
    assert {t["account"] for t in plan} == {ids["rrsp"]}, "the gap is filled where the money lands"
    assert sum(t["amount"] for t in buys) > 90_000, "the proceeds are planned, not ignored"
    now = sum(t["amount"] for t in buys if not t["waiting"])
    assert 1_000 <= now <= 5_000 + 1, "only the cash already there is spent now"
    assert any(t["waiting"] for t in buys)
    assert max(t["order"] for t in plan if not t["waiting"]) < min(t["order"] for t in plan if t["waiting"])
    page = c.get("/rebalance").get_data(as_text=True)
    assert "Waiting for redemption proceeds" in page and "counted as cash on its way" in page


def test_a_waiting_buy_cant_be_recorded(redeeming):
    app, db, c, ids = redeeming
    from models import RebalanceTransaction
    _redeem(c, ids)
    waiting = next(t for t in _plan(app, ids) if t["waiting"])
    c.post(f"/rebalance/execute/{waiting['id']}", data={})
    with app.app_context():
        assert db.session.get(RebalanceTransaction, waiting["id"]).executed is False


def test_withdrawn_proceeds_stay_out_of_the_plan(redeeming):
    app, db, c, ids = redeeming
    from models import PendingRedemption
    _redeem(c, ids, withdraw="1")
    plan = _plan(app, ids)
    assert not any(t["waiting"] for t in plan)
    rrsp = [t for t in plan if t["account"] == ids["rrsp"]]
    spent = sum(t["amount"] if t["action"] == "BUY" else -t["amount"] for t in rrsp)
    assert spent <= 5_000 + 1, "only the cash already in the account is spent"
    # … and switching it back earmarks them again
    with app.app_context():
        rid = PendingRedemption.query.filter_by(portfolio_id=ids["p"], status="pending").one().id
    c.post(f"/redemptions/{rid}/reinvest", data={"reinvest": "1"})
    assert any(t["waiting"] for t in _plan(app, ids))


def test_receiving_the_money_releases_the_buys(redeeming):
    app, db, c, ids = redeeming
    from models import PendingRedemption
    _redeem(c, ids)
    with app.app_context():
        rid = PendingRedemption.query.filter_by(portfolio_id=ids["p"], status="pending").one().id
    c.post(f"/redemptions/{rid}/receive", data={"proceeds": "98000"})
    plan = _plan(app, ids)
    assert plan and not any(t["waiting"] for t in plan)
    assert sum(t["amount"] for t in plan if t["action"] == "BUY") > 90_000
