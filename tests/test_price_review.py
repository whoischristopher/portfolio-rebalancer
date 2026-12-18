"""Typed prices and values (private funds etc.) are checked before a plan is generated.

Run:  python -m pytest tests/ -q
"""
import json
import os
import sys
import tempfile
import uuid
from datetime import datetime, timedelta

import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("SECRET_KEY", "test")
if "app" not in sys.modules:
    os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'portfolio.db')}"

OLD = datetime.utcnow() - timedelta(days=12)


@pytest.fixture()
def env():
    """XEQT (sheet-priced), PE at $1/unit in two accounts, and NAV, a fund with a typed unit price."""
    from app import app, db
    from models import Account, AssetClass, ExchangeRate, Holding, Portfolio, Security, Target, User
    with app.app_context():
        if not ExchangeRate.query.count():
            for frm, to, r in (("USD", "CAD", 1.38), ("CAD", "USD", 1 / 1.38)):
                db.session.add(ExchangeRate(from_currency=frm, to_currency=to, rate=r, date=datetime.utcnow(),
                                            source="test"))
        tag = uuid.uuid4().hex[:8]
        u = User(google_id=f"pr-{tag}", email=f"pr-{tag}@example.com", name="Review", price_sheet_id="sheet",
                 prices_updated_at=datetime.utcnow())
        db.session.add(u); db.session.flush()
        p = Portfolio(user_id=u.id, name="Mine", base_currency="CAD")
        db.session.add(p); db.session.flush()
        eq, pv = AssetClass(portfolio_id=p.id, name="Equity"), AssetClass(portfolio_id=p.id, name="Private")
        db.session.add_all([eq, pv]); db.session.flush()
        kw = dict(portfolio_id=p.id, currency="CAD")
        xeqt = Security(ticker="XEQT", asset_class_id=eq.id, last_price=40.0, **kw)
        pe = Security(ticker="PE", asset_class_id=pv.id, last_price=1.0, auto_update_price=False, is_illiquid=True, **kw)
        nav = Security(ticker="NAV", asset_class_id=pv.id, last_price=10.123456, auto_update_price=False, **kw)
        db.session.add_all([xeqt, pe, nav]); db.session.flush()
        tfsa = Account(user_id=u.id, portfolio_id=p.id, name="TFSA", is_registered=True, cash_balance=50_000)
        nr = Account(user_id=u.id, portfolio_id=p.id, name="NonReg", is_registered=False, cash_balance=0)
        db.session.add_all([tfsa, nr]); db.session.flush()
        h = {"xeqt": Holding(account_id=tfsa.id, security_id=xeqt.id, quantity=5000, price=40),
             "pe_t": Holding(account_id=tfsa.id, security_id=pe.id, quantity=100_000.123, price=1),
             "pe_n": Holding(account_id=nr.id, security_id=pe.id, quantity=80_000, price=1, book_value=70_000),
             "nav": Holding(account_id=tfsa.id, security_id=nav.id, quantity=1000, price=10.123456)}
        db.session.add_all(h.values())
        for a, pct in ((eq, 60), (pv, 40)):
            db.session.add(Target(user_id=u.id, portfolio_id=p.id, asset_class_id=a.id, target_percentage=pct))
        db.session.commit()
        ids = dict(user=u.id, p=p.id, s_pe=pe.id, s_nav=nav.id, s_xeqt=xeqt.id, tfsa=tfsa.id,
                   **{k: v.id for k, v in h.items()})
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(ids["user"]); s["_fresh"] = True; s["portfolio_id"] = ids["p"]
    return app, db, c, ids


def _age(app, db, ids, *keys, stamp=OLD):
    from models import Holding, Security
    with app.app_context():
        for k in keys:
            if k.startswith("s_"):
                db.session.get(Security, ids[k]).price_updated_at = stamp
            else:
                db.session.get(Holding, ids[k]).valued_at = stamp
        db.session.commit()


def _plan(app, db, ids):
    from models import Portfolio
    with app.app_context():
        raw = db.session.get(Portfolio, ids["p"]).last_plan_summary
    return json.loads(raw) if raw else None


def test_fresh_figures_do_not_interrupt(env):
    app, db, c, ids = env
    c.post("/rebalance/generate")
    assert _plan(app, db, ids)
    assert 'id="price-review"' not in c.get("/rebalance").get_data(as_text=True)


def test_old_figures_stop_the_plan_and_ask(env):
    app, db, c, ids = env
    _age(app, db, ids, "pe_t", "s_nav")
    r = c.post("/rebalance/generate", data={"taxable": "allow"})
    assert "price-review" in r.location and "taxable=allow" in r.location
    assert _plan(app, db, ids) is None
    page = c.get(r.location).get_data(as_text=True)
    assert f'name="value_{ids["pe_t"]}"' in page and f'name="price_{ids["s_nav"]}"' in page
    assert f'name="value_{ids["pe_n"]}"' not in page               # that position is recent
    assert "12 days ago" in page and 'name="taxable" value="allow"' in page
    assert "2 typed prices to check" in c.get("/dashboard").get_data(as_text=True)


def test_saving_updates_values_keeps_book_value_and_plans(env):
    app, db, c, ids = env
    from models import Holding, Security
    _age(app, db, ids, "pe_t", "pe_n", "s_nav")
    c.post("/prices/review", data={f"value_{ids['pe_t']}": "100000.12", f"value_{ids['pe_n']}": "$84,000.00",
                                   f"price_{ids['s_nav']}": "10.5", "then": "plan", "taxable": "allow"})
    with app.app_context():
        assert db.session.get(Holding, ids["pe_t"]).quantity == 100_000.123    # confirmed as shown: untouched
        n = db.session.get(Holding, ids["pe_n"])
        assert n.quantity == pytest.approx(84_000) and n.book_value == 70_000 and n.price == 1
        assert db.session.get(Security, ids["s_nav"]).last_price == 10.5
        assert db.session.get(Holding, ids["nav"]).price == 10.5
    plan = _plan(app, db, ids)
    assert plan and plan["override"] == "allow"
    assert not any("not checked" in n for n in plan["notes"])


def test_confirming_a_price_keeps_its_precision(env):
    app, db, c, ids = env
    from models import Security
    _age(app, db, ids, "s_nav")
    c.post("/prices/review", data={f"price_{ids['s_nav']}": "10.1235", "then": "save"})
    with app.app_context():
        s = db.session.get(Security, ids["s_nav"])
        assert s.last_price == 10.123456 and s.price_updated_at > OLD
    assert _plan(app, db, ids) is None                              # "Save only" doesn't plan


@pytest.mark.parametrize("bad", ["", "abc", "0", "-5", "inf", "nan"])
def test_bad_figures_save_nothing(env, bad):
    app, db, c, ids = env
    from models import Holding, Security
    _age(app, db, ids, "pe_t", "s_nav")
    page = c.post("/prices/review", data={f"value_{ids['pe_t']}": "120000", f"price_{ids['s_nav']}": bad,
                                          "then": "plan"}, follow_redirects=True).get_data(as_text=True)
    assert "Nothing was saved" in page
    with app.app_context():
        assert db.session.get(Holding, ids["pe_t"]).quantity == 100_000.123
        assert db.session.get(Security, ids["s_nav"]).last_price == 10.123456
    assert _plan(app, db, ids) is None


def test_skipping_plans_with_a_note(env):
    app, db, c, ids = env
    _age(app, db, ids, "pe_t")
    c.post("/rebalance/generate", data={"skip_price_check": "1"})
    assert any("PE in TFSA (12 days)" in n for n in _plan(app, db, ids)["notes"])


def test_setting_changes_or_disables_the_check(env):
    app, db, c, ids = env
    _age(app, db, ids, "pe_t")
    base = {"base_currency": "CAD", "balanced_threshold": "0.5"}
    c.post("/settings/update", data={**base, "manual_price_max_days": "30"})
    c.post("/rebalance/generate")
    assert _plan(app, db, ids)
    _age(app, db, ids, "pe_t", stamp=None)                          # e.g. just upgraded: age unknown
    assert "price-review" in c.post("/rebalance/generate").location
    c.post("/settings/update", data={**base, "manual_price_max_days": "0"})
    assert "price-review" not in c.post("/rebalance/generate").location


def test_sheet_priced_security_asked_about_only_when_the_sheet_stopped_pricing_it(env):
    app, db, c, ids = env
    _age(app, db, ids, "s_xeqt", stamp=None)                        # upgraded, not read yet
    assert "price-review" not in c.post("/rebalance/generate").location
    _age(app, db, ids, "s_xeqt")
    page = c.get(c.post("/rebalance/generate").location).get_data(as_text=True)
    assert "price sheet gives no price" in page


def test_saving_the_security_form_does_not_count_as_a_price_check(env):
    app, db, c, ids = env
    from models import Security
    _age(app, db, ids, "s_nav")
    form = {"ticker": "NAV", "currency": "CAD", "name": "New name", "price": "10.1235"}
    c.post(f"/securities/{ids['s_nav']}/edit", data=form)
    with app.app_context():
        s = db.session.get(Security, ids["s_nav"])
        assert s.name == "New name" and s.price_updated_at == OLD and s.last_price == 10.123456
    c.post(f"/securities/{ids['s_nav']}/edit", data={**form, "price": "11"})
    with app.app_context():
        s = db.session.get(Security, ids["s_nav"])
        assert s.price_updated_at > OLD and s.last_price == 11


def test_other_portfolios_holdings_cannot_be_changed(env):
    app, db, c, ids = env
    from models import Account, Holding, Portfolio, Security
    with app.app_context():
        other = Portfolio(user_id=ids["user"], name="Other")
        db.session.add(other); db.session.flush()
        from models import AssetClass
        ac = AssetClass(portfolio_id=other.id, name="X"); db.session.add(ac); db.session.flush()
        s = Security(portfolio_id=other.id, ticker="ZZ", asset_class_id=ac.id, last_price=1, auto_update_price=False)
        a = Account(user_id=ids["user"], portfolio_id=other.id, name="A"); db.session.add_all([s, a]); db.session.flush()
        h = Holding(account_id=a.id, security_id=s.id, quantity=5, price=1, valued_at=OLD)
        db.session.add(h); db.session.commit()
        hid = h.id
    c.post("/prices/review", data={f"value_{hid}": "999"})
    with app.app_context():
        assert db.session.get(Holding, hid).quantity == 5
