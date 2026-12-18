"""Buying order for a class that isn't in a group (Settings → Buying order), and the upgrade
that turns the old Securities-page restrictions into buying orders.

Run:  python -m pytest tests/ -q
"""
import json
import os
import sys
import tempfile
import uuid
from datetime import datetime

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from services.optimizer import (AccountIn, GroupRules, PositionIn, Problem, SecurityIn,  # noqa: E402
                                apply_groups, solve)

EQ, BD = 1, 2
RRSP, TFSA = 1, 2
XUS, VFV, ZAG = 10, 11, 12
TICK = {XUS: "XUS", VFV: "VFV", ZAG: "ZAG"}
PRICE = {XUS: 50.0, VFV: 100.0, ZAG: 14.0}
CLASS = {XUS: EQ, VFV: EQ, ZAG: BD}


def make(cash, values, order=None, caps=None):
    """US equity 60 / bonds 40; order: {account: [security, …]} for US equity."""
    p = Problem(
        accounts=[AccountIn(RRSP, "RRSP", False, cash.get(RRSP, 0)), AccountIn(TFSA, "TFSA", False, cash.get(TFSA, 0))],
        securities=[SecurityIn(s, TICK[s], CLASS[s], PRICE[s], PRICE[s], "CAD") for s in TICK],
        positions=[PositionIn(a, s, v / PRICE[s], v) for (a, s), v in values.items()],
        targets={EQ: 60, BD: 40}, class_names={EQ: "US Equity", BD: "Bonds"},
        buy_levels={(a, s): 0 for a in (RRSP, TFSA) for s in TICK
                    if order is None or CLASS[s] != EQ or s in order.get(a, ())},
        allow_taxable_sells=False)
    if order is not None:
        p.orders = {EQ: GroupRules("US Equity", order, [])}
    return apply_groups(p, [], caps or {})


def buys(res):
    return {(t.account_id, TICK[t.security_id]): round(t.amount_base) for t in res.trades if t.action == "BUY"}


HELD = {(RRSP, VFV): 50_000, (RRSP, ZAG): 40_000}          # US equity $10K short; VFV already held


def test_without_an_order_topping_up_wins():
    assert set(buys(solve(make({RRSP: 10_000}, HELD)))) == {(RRSP, "VFV")}


def test_first_choice_beats_topping_up():
    res = solve(make({RRSP: 10_000}, HELD, order={RRSP: [XUS, VFV], TFSA: [VFV]}))
    assert set(buys(res)) == {(RRSP, "XUS")}


def test_next_choice_once_the_first_is_at_its_maximum():
    # XUS capped at 5% of $100K: $5K of XUS, the rest VFV
    res = solve(make({RRSP: 10_000}, HELD, order={RRSP: [XUS, VFV], TFSA: [VFV]}, caps={XUS: 5.0}))
    got = buys(res)
    assert got[(RRSP, "XUS")] == pytest.approx(5_000, abs=60) and got[(RRSP, "VFV")] > 4_000


def test_an_account_type_without_a_list_buys_none_of_the_class():
    res = solve(make({TFSA: 10_000}, HELD, order={RRSP: [XUS, VFV]}))
    assert not [k for k in buys(res) if k[0] == TFSA and k[1] in ("XUS", "VFV")]


# --------------------------------------------------------------------------- #
# Through the app
# --------------------------------------------------------------------------- #
@pytest.fixture()
def env():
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
        u = User(google_id=f"bo-{tag}", email=f"bo-{tag}@example.com", name="Order")
        db.session.add(u); db.session.flush()
        p = Portfolio(user_id=u.id, name="Mine", base_currency="CAD", taxable_sell_mode="never", balanced_threshold=0.5)
        db.session.add(p); db.session.flush()
        eq, bd = AssetClass(portfolio_id=p.id, name="US Equity"), AssetClass(portfolio_id=p.id, name="Bonds")
        db.session.add_all([eq, bd]); db.session.flush()
        sec = {t: Security(portfolio_id=p.id, ticker=t, asset_class_id=c.id, currency="CAD", last_price=pr)
               for t, c, pr in (("XUS", eq, 50.0), ("VFV", eq, 100.0), ("ZAG", bd, 14.0))}
        db.session.add_all(sec.values()); db.session.flush()
        acc = {n: Account(user_id=u.id, portfolio_id=p.id, name=n, account_type=t, is_registered=True, cash_balance=c)
               for n, t, c in (("My RRSP", "RRSP", 10_000), ("Spouse RRSP", "RRSP", 0), ("My TFSA", "TFSA", 0))}
        db.session.add_all(acc.values()); db.session.flush()
        db.session.add_all([
            Holding(account_id=acc["My RRSP"].id, security_id=sec["VFV"].id, quantity=500, price=100.0),
            Holding(account_id=acc["My RRSP"].id, security_id=sec["ZAG"].id, quantity=40_000 / 14, price=14.0),
            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=eq.id, target_percentage=60),
            Target(user_id=u.id, portfolio_id=p.id, asset_class_id=bd.id, target_percentage=40),
        ])
        db.session.commit()
        ids = dict(user=u.id, p=p.id, eq=eq.id, bd=bd.id, sec={t: s.id for t, s in sec.items()},
                   acc={n: a.id for n, a in acc.items()})
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(ids["user"]); s["_fresh"] = True; s["portfolio_id"] = ids["p"]
    return app, db, c, ids


def _plan(app, ids):
    from app import db
    from models import RebalanceTransaction, Security
    with app.app_context():
        return {(t.action, db.session.get(Security, t.security_id).ticker)
                for t in RebalanceTransaction.query.filter_by(portfolio_id=ids["p"], executed=False)}


def test_settings_page_edits_a_class_order(env):
    app, db, c, ids = env
    page = c.get("/settings").get_data(as_text=True)
    assert "Buying order" in page and "Any of its securities, in any account" in page
    s = ids["sec"]
    page = c.post(f"/settings/buying-order/{ids['eq']}", data={"order_RRSP": [str(s["XUS"]), str(s["VFV"])]},
                  follow_redirects=True).get_data(as_text=True)
    assert "RRSP: XUS, then VFV" in page and "No US Equity will be bought in TFSA accounts" in page
    assert "RRSP (1.)" in c.get("/securities").get_data(as_text=True)
    c.post("/rebalance/generate")
    assert ("BUY", "XUS") in _plan(app, ids) and ("BUY", "VFV") not in _plan(app, ids)
    # Wrong class, duplicates: refused with nothing changed
    r = c.post(f"/settings/buying-order/{ids['eq']}", data={"order_RRSP": [str(s["ZAG"])]})
    assert r.status_code == 400 and b"isn&#39;t in US Equity" in r.data
    r = c.post(f"/settings/buying-order/{ids['eq']}", data={"order_RRSP": [str(s["XUS"]), str(s["XUS"])]})
    assert r.status_code == 400 and b"listed twice" in r.data
    # Removing it: anything, anywhere again – topping up VFV wins
    page = c.post(f"/settings/buying-order/{ids['eq']}", data={"clear": "1"}, follow_redirects=True).get_data(as_text=True)
    assert "any of its securities can be bought in any account" in page
    c.post("/rebalance/generate")
    assert ("BUY", "VFV") in _plan(app, ids)


def test_upgrade_converts_restrictions_and_drops_priorities(env):
    app, db, c, ids = env
    from migrations import convert_security_preferences
    from models import AssetClass, Portfolio, SecurityPreference
    with app.app_context():
        db.session.add_all([
            SecurityPreference(user_id=ids["user"], portfolio_id=ids["p"], security_id=ids["sec"]["XUS"],
                               restriction_type="restricted_to_accounts", account_config={"allowed": [ids["acc"]["My RRSP"]]}),
            SecurityPreference(user_id=ids["user"], portfolio_id=ids["p"], security_id=ids["sec"]["ZAG"],
                               restriction_type="prioritized_accounts", account_config={"priority_1": [ids["acc"]["My TFSA"]]}),
        ])
        db.session.commit()
        convert_security_preferences()
        convert_security_preferences()                           # nothing left to do the second time
        assert not SecurityPreference.query.count()
        order = sorted((p.account_type, p.rank, p.security.ticker)
                       for p in db.session.get(AssetClass, ids["eq"]).buying_order)
        # VFV is held in the RRSP, so it stays first there; XUS only in RRSP accounts
        assert order == [("RRSP", 1, "VFV"), ("RRSP", 2, "XUS"), ("TFSA", 1, "VFV")]
        assert not db.session.get(AssetClass, ids["bd"]).buying_order
        notes = json.loads(db.session.get(Portfolio, ids["p"]).buying_order_notice)
    assert any("RRSP: VFV, then XUS; TFSA: VFV" in n for n in notes)
    assert any("only some RRSP accounts (My RRSP)" in n for n in notes)
    assert any("Prioritized setting on ZAG" in n for n in notes)
    page = c.get("/settings").get_data(as_text=True)
    assert "Converted from the old Securities-page restrictions" in page
    c.post("/settings/buying-order/notice/dismiss")
    assert "Converted from the old" not in c.get("/settings").get_data(as_text=True)


def test_copying_a_portfolio_copies_class_orders(env):
    app, db, c, ids = env
    s = ids["sec"]
    c.post(f"/settings/buying-order/{ids['eq']}", data={"order_RRSP": [str(s["XUS"]), str(s["VFV"])]})
    c.post("/portfolios/add", data={"name": "Spouse", "copy_setup": "on"})
    from models import AssetClass, Portfolio
    with app.app_context():
        new = Portfolio.query.filter_by(user_id=ids["user"], name="Spouse").one()
        eq = AssetClass.query.filter_by(portfolio_id=new.id, name="US Equity").one()
        assert [(p.account_type, p.security.ticker, p.security.portfolio_id) for p in eq.buying_order] == [
            ("RRSP", "XUS", new.id), ("RRSP", "VFV", new.id)]
