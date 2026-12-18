"""Asset class groups through the app: Settings, validation, every page that shows targets,
the plan, phase-outs, portfolio copies and upgrades.

Run:  python -m pytest tests/ -q
"""
import os
import sys
import tempfile
import uuid
from datetime import datetime

import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
if "app" not in sys.modules:
    os.environ.setdefault("SECRET_KEY", "test")
    os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'portfolio.db')}"


@pytest.fixture()
def env():
    """A $2M portfolio: equity 89 / bonds 9 + 2, bonds $60k short, cash in all three accounts."""
    from app import app, db
    from models import Account, AssetClass, ExchangeRate, Holding, Portfolio, Security, Target, User
    with app.app_context():
        if not ExchangeRate.query.count():
            for frm, to, r in (("USD", "CAD", 1.38), ("CAD", "USD", 1 / 1.38)):
                db.session.add(ExchangeRate(from_currency=frm, to_currency=to, rate=r, date=datetime.utcnow(),
                                            source="test"))
        tag = uuid.uuid4().hex[:8]
        u = User(google_id=f"gr-{tag}", email=f"gr-{tag}@example.com", name="Groups")
        db.session.add(u); db.session.flush()
        p = Portfolio(user_id=u.id, name="Mine", base_currency="CAD", taxable_sell_mode="never")
        db.session.add(p); db.session.flush()
        ac = {n: AssetClass(portfolio_id=p.id, name=n) for n in ("Equity", "Bond-CA", "Bond-US")}
        db.session.add_all(ac.values()); db.session.flush()
        for n, pct in (("Equity", 89), ("Bond-CA", 9), ("Bond-US", 2)):
            db.session.add(Target(user_id=u.id, portfolio_id=p.id, asset_class_id=ac[n].id, target_percentage=pct))
        sec = {}
        for t, k, price, ccy in (("XEQT", "Equity", 40, "CAD"), ("ZAG", "Bond-CA", 14, "CAD"), ("ZSDB", "Bond-CA", 30, "CAD"),
                                 ("ZDB", "Bond-CA", 15, "CAD"), ("BIV", "Bond-US", 77, "USD")):
            sec[t] = Security(portfolio_id=p.id, ticker=t, asset_class_id=ac[k].id, currency=ccy, last_price=float(price))
        db.session.add_all(sec.values()); db.session.flush()
        acc = {}
        for n, t, reg, cash in (("My RRSP", "RRSP", True, 20_000), ("My TFSA", "TFSA", True, 10_000),
                                ("Joint", "Non-Registered", False, 30_000)):
            acc[n] = Account(user_id=u.id, portfolio_id=p.id, name=n, account_type=t, is_registered=reg, cash_balance=cash)
        db.session.add_all(acc.values()); db.session.flush()
        for a, s, value in (("My RRSP", "XEQT", 890_000), ("Joint", "XEQT", 890_000), ("My TFSA", "ZAG", 160_000)):
            db.session.add(Holding(account_id=acc[a].id, security_id=sec[s].id, quantity=value / sec[s].last_price,
                                   price=sec[s].last_price, book_value=None if acc[a].is_registered else value))
        db.session.commit()
        ids = dict(user=u.id, p=p.id, ac={n: a.id for n, a in ac.items()}, sec={t: s.id for t, s in sec.items()},
                   acc={n: a.id for n, a in acc.items()})
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(ids["user"]); s["_fresh"] = True; s["portfolio_id"] = ids["p"]
    return app, db, c, ids


def form(ids, **kw):
    ca, us, s = ids["ac"]["Bond-CA"], ids["ac"]["Bond-US"], ids["sec"]
    d = {"name": "Bonds", "target": "11", f"member_{ca}": "on", f"min_{ca}": "5", f"max_{ca}": "11",
         f"member_{us}": "on", f"min_{us}": "0", f"max_{us}": "4",
         "order_RRSP": [s["BIV"], s["ZAG"], ""], "order_TFSA": [s["ZAG"]], "order_Non-Registered": [s["ZSDB"], s["ZDB"]],
         f"cap_{s['ZSDB']}": "1"}
    d.update(kw)
    return d


def save(c, ids, path="/settings/groups/new", **kw):
    return c.post(path, data=form(ids, **kw), follow_redirects=True).get_data(as_text=True)


def group_id(ids):
    from models import AllocationGroup
    g = AllocationGroup.query.filter_by(portfolio_id=ids["p"]).first()
    return g and g.id


def plan(app, ids):
    from models import RebalanceTransaction
    with app.app_context():
        return {(t.action, t.account.name, t.security.ticker): t.amount for t in
                RebalanceTransaction.query.filter_by(portfolio_id=ids["p"], executed=False)}


def test_saved_group_drives_the_plan(env):
    app, db, c, ids = env
    page = save(c, ids)
    assert "Group Bonds saved" in page and "BIV, then ZAG" in page and "ZSDB 1%" in page
    c.post("/rebalance/generate")
    got = plan(app, ids)
    assert set(got) == {("BUY", "My RRSP", "BIV"), ("BUY", "My TFSA", "ZAG"), ("BUY", "Joint", "ZSDB"), ("BUY", "Joint", "ZDB")}
    assert got[("BUY", "Joint", "ZSDB")] == pytest.approx(20_000, abs=31)       # 1% cap
    page = c.get("/rebalance").get_data(as_text=True)
    assert "ZSDB is at its 1% maximum" in page and "5–11%" in page


def test_group_replaces_the_class_targets_on_every_page(env):
    app, db, c, ids = env
    save(c, ids)
    from models import Target
    with app.app_context():
        assert [t.asset_class.name for t in Target.query.filter_by(portfolio_id=ids["p"])] == ["Equity"]
    for path in ("/dashboard", "/targets", "/setup/targets", "/rebalance", "/settings"):
        page = c.get(path).get_data(as_text=True)
        assert "Bonds" in page, path
    assert "100.0%" in c.get("/targets").get_data(as_text=True)
    assert "Get this portfolio set up" not in c.get("/dashboard").get_data(as_text=True)
    # a grouped class can't get a target of its own back by the side door
    page = c.post("/targets/update", data={"action": "add", "asset_class_id": ids["ac"]["Bond-CA"], "percentage": "5"},
                  follow_redirects=True).get_data(as_text=True)
    assert "part of a group" in page
    c.post("/setup/targets", data={f"t_{ids['ac']['Bond-CA']}": "5", f"t_{ids['ac']['Equity']}": "89"})
    with app.app_context():
        assert Target.query.filter_by(portfolio_id=ids["p"]).count() == 1


@pytest.mark.parametrize("change, msg", [
    (lambda i: {f"min_{i['ac']['Bond-CA']}": "9", f"min_{i['ac']['Bond-US']}": "3"}, "minimums add up to 12%"),
    (lambda i: {f"max_{i['ac']['Bond-CA']}": "6"}, "to 10%"),
    (lambda i: {f"min_{i['ac']['Bond-US']}": "5"}, "more than the maximum"),
    (lambda i: {f"member_{i['ac']['Bond-US']}": ""}, "at least two"),
    (lambda i: {"target": "abc"}, "must be a number"),
    (lambda i: {"target": "nan"}, "between 0 and 100"),
    (lambda i: {"order_TFSA": [i["sec"]["XEQT"]]}, "one of the group"),
    (lambda i: {"order_TFSA": [i["sec"]["ZAG"], i["sec"]["ZAG"]]}, "listed twice"),
])
def test_bad_groups_are_refused_and_nothing_changes(env, change, msg):
    app, db, c, ids = env
    page = save(c, ids, **change(ids))
    assert "Nothing was saved" in page and msg in page
    from models import Target
    with app.app_context():
        assert group_id(ids) is None and Target.query.filter_by(portfolio_id=ids["p"]).count() == 3


def test_a_class_belongs_to_one_group_only(env):
    app, db, c, ids = env
    save(c, ids)
    page = save(c, ids, name="Other", **{f"member_{ids['ac']['Equity']}": "on", f"max_{ids['ac']['Equity']}": "90"})
    assert "already in the group Bonds" in page


def test_total_must_be_100_before_planning(env):
    app, db, c, ids = env
    page = save(c, ids, target="10")
    assert "add up to 99%" in page
    page = c.post("/rebalance/generate", follow_redirects=True).get_data(as_text=True)
    assert "need to total 100%" in page and not plan(app, ids)


def test_edit_and_delete(env):
    app, db, c, ids = env
    save(c, ids)
    with app.app_context():
        gid = group_id(ids)
    page = c.get(f"/settings/groups/{gid}").get_data(as_text=True)
    assert 'value="11"' in page
    s = ids["sec"]
    page = save(c, ids, f"/settings/groups/{gid}", **{"order_RRSP": [s["ZAG"], s["BIV"]], f"cap_{s['ZSDB']}": "", "order_TFSA": []})
    assert "ZAG, then BIV" in page and "No Bonds will be bought in TFSA" in page and "ZSDB 1%" not in page
    page = c.post(f"/settings/groups/{gid}/delete", follow_redirects=True).get_data(as_text=True)
    assert "have no target now" in page
    with app.app_context():
        from models import AllocationGroupMember, GroupAccountPreference
        assert group_id(ids) is None
        assert not AllocationGroupMember.query.filter_by(group_id=gid).count()
        assert not GroupAccountPreference.query.filter_by(group_id=gid).count()


def test_old_restriction_is_taken_off_the_group_order(env):
    """Upgrading: BIV was restricted to the TFSA, so it comes off the group's RRSP list."""
    app, db, c, ids = env
    save(c, ids)
    from migrations import convert_security_preferences
    from models import SecurityPreference
    with app.app_context():
        db.session.add(SecurityPreference(user_id=ids["user"], portfolio_id=ids["p"], security_id=ids["sec"]["BIV"],
                                          restriction_type="restricted_to_accounts",
                                          account_config={"allowed": [ids["acc"]["My TFSA"]]}))
        db.session.commit()
        convert_security_preferences()
        assert not SecurityPreference.query.count()
    page = c.get("/settings").get_data(as_text=True)
    assert "taken off Bonds&#39;s buying order for RRSP accounts" in page
    c.post("/rebalance/generate")
    assert ("BUY", "My RRSP", "ZAG") in plan(app, ids)


def test_automatic_phase_out_follows_the_buying_order(env):
    app, db, c, ids = env
    save(c, ids)
    from models import Account, Portfolio, Security
    from rebalancer import replacement_map
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        zag = db.session.get(Security, ids["sec"]["ZAG"])
        zag.phase_out_auto = True
        db.session.commit()
        m = replacement_map(P, zag, Account.query.filter_by(portfolio_id=P.id).all(),
                            Security.query.filter_by(portfolio_id=P.id).all())
        assert m[ids["acc"]["My RRSP"]][0].ticker == "BIV"        # another class of the group
        assert m[ids["acc"]["Joint"]][0].ticker == "ZSDB"
        assert m[ids["acc"]["My TFSA"]][0] is None


def test_copy_and_delete_portfolio(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/portfolios/add", data={"name": "Spouse", "copy_setup": "on"})
    from models import AllocationGroup, Portfolio
    with app.app_context():
        new = Portfolio.query.filter_by(user_id=ids["user"], name="Spouse").one()
        g = AllocationGroup.query.filter_by(portfolio_id=new.id).one()
        assert [(m.asset_class.name, m.max_percentage) for m in g.members] == [("Bond-CA", 11), ("Bond-US", 4)]
        assert all(m.asset_class.portfolio_id == new.id for m in g.members)
        assert all(x.security.portfolio_id == new.id for x in g.preferences) and len(g.preferences) == 5
        assert {s.ticker: s.portfolio_cap_pct for s in new.securities}["ZSDB"] == 1
        nid = new.id
    c.post(f"/portfolios/{nid}/delete", data={"confirm_name": "Spouse"})
    with app.app_context():
        assert not AllocationGroup.query.filter_by(portfolio_id=nid).count() and group_id(ids)


def test_other_peoples_groups_are_404(env):
    app, db, c, ids = env
    save(c, ids)
    with app.app_context():
        from models import User, Portfolio
        gid = group_id(ids)
        u = User(google_id=uuid.uuid4().hex, email=f"{uuid.uuid4().hex}@example.com", name="X")
        db.session.add(u); db.session.flush()
        db.session.add(Portfolio(user_id=u.id, name="Theirs")); db.session.commit()
        uid = u.id
    other = app.test_client()
    with other.session_transaction() as s:
        s["_user_id"] = str(uid); s["_fresh"] = True
    assert other.get(f"/settings/groups/{gid}").status_code == 404
    assert other.post(f"/settings/groups/{gid}/delete").status_code == 404


def test_deleting_a_security_takes_it_off_the_order(env):
    app, db, c, ids = env
    save(c, ids)
    c.post(f"/securities/{ids['sec']['ZSDB']}/delete")
    c.post("/rebalance/generate")
    assert ("BUY", "Joint", "ZDB") in plan(app, ids)


def test_cap_on_the_security_form(env):
    app, db, c, ids = env
    from models import Security
    base = {"ticker": "ZDB", "currency": "CAD", "price": "15.0000"}
    for raw, want in (("2.5", 2.5), ("", None), ("150", None)):
        c.post(f"/securities/{ids['sec']['ZDB']}/edit", data={**base, "portfolio_cap_pct": raw})
        with app.app_context():
            assert db.session.get(Security, ids["sec"]["ZDB"]).portfolio_cap_pct == want
