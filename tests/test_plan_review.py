"""Review step: confirming the group split, per-account overrides, and the trim offer.

Run:  python -m pytest tests/ -q
"""
import json

import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

from test_groups_app import env, group_id, plan, save  # noqa: E402,F401  (env is a fixture)


def summary(app, ids):
    from models import Portfolio
    with app.app_context():
        return json.loads(Portfolio.query.get(ids["p"]).last_plan_summary or "{}")


def txn_id(app, ids, action, account, ticker):
    from models import RebalanceTransaction
    with app.app_context():
        for t in RebalanceTransaction.query.filter_by(portfolio_id=ids["p"], executed=False):
            if (t.action, t.account.name, t.security.ticker) == (action, account, ticker):
                return t.id


def gid(app, ids):
    with app.app_context():
        return group_id(ids)


def overrides(app, ids):
    from models import PlanOverride
    with app.app_context():
        return [(o.account.name, o.security.ticker, o.amount) for o in PlanOverride.query.filter_by(portfolio_id=ids["p"])]


def test_group_buys_need_confirming_before_trades_are_recorded(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    s = summary(app, ids)
    assert {(r["account"], r["ticker"]) for r in s["review"]} == {
        ("My RRSP", "BIV"), ("My TFSA", "ZAG"), ("Joint", "ZSDB"), ("Joint", "ZDB")}
    assert not s["review_confirmed"]
    page = c.get("/rebalance").get_data(as_text=True)
    assert "Review the group split" in page and "Confirm split" in page and "Confirm the group split first" in page
    t = txn_id(app, ids, "BUY", "My RRSP", "BIV")
    page = c.post(f"/rebalance/execute/{t}", data={}, follow_redirects=True).get_data(as_text=True)
    assert "Confirm the split" in page
    from models import RebalanceTransaction
    with app.app_context():
        assert not db.session.get(RebalanceTransaction, t).executed
    c.post("/rebalance/review/confirm")
    assert summary(app, ids)["review_confirmed"]
    c.post(f"/rebalance/execute/{t}", data={})
    with app.app_context():
        assert db.session.get(RebalanceTransaction, t).executed
    # the re-plan after a recorded trade keeps the confirmation
    assert summary(app, ids)["review_confirmed"]


def test_security_override_moves_the_whole_group_buy(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    c.post("/rebalance/review/confirm")
    c.post("/rebalance/override", data={"account_id": ids["acc"]["My RRSP"], "group_id": gid(app, ids),
                                         "security_id": ids["sec"]["ZAG"]})
    got = plan(app, ids)
    assert ("BUY", "My RRSP", "ZAG") in got and ("BUY", "My RRSP", "BIV") not in got
    assert overrides(app, ids) == [("My RRSP", "ZAG", None)]
    s = summary(app, ids)
    assert not s["review_confirmed"]                      # an override asks again
    assert any(r["account"] == "My RRSP" and "override" in r["reason"] for r in s["review"])


def test_amount_override_is_bought_and_the_rest_follows_the_order(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    c.post("/rebalance/override", data={"account_id": ids["acc"]["My RRSP"], "group_id": gid(app, ids),
                                         "security_id": ids["sec"]["ZAG"], "amount": "5000"})
    got = plan(app, ids)
    assert got[("BUY", "My RRSP", "ZAG")] == pytest.approx(5_000, abs=20)
    assert ("BUY", "My RRSP", "BIV") in got               # the rest still goes to the first choice


def test_override_outside_the_group_is_refused(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    page = c.post("/rebalance/override", data={"account_id": ids["acc"]["My RRSP"], "group_id": gid(app, ids),
                                                "security_id": ids["sec"]["XEQT"]}, follow_redirects=True).get_data(as_text=True)
    assert "isn&#39;t in one of Bonds" in page or "isn't in one of Bonds" in page
    assert overrides(app, ids) == []


def test_fresh_generate_clears_overrides_and_recording_the_buy_uses_one_up(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    g = gid(app, ids)
    c.post("/rebalance/override", data={"account_id": ids["acc"]["My RRSP"], "group_id": g, "security_id": ids["sec"]["ZAG"]})
    c.post("/rebalance/generate")                          # not fresh (e.g. "Plan without them"): kept
    assert overrides(app, ids) == [("My RRSP", "ZAG", None)]
    c.post("/rebalance/generate", data={"fresh": "1"})
    assert overrides(app, ids) == []
    c.post("/rebalance/override", data={"account_id": ids["acc"]["My RRSP"], "group_id": g, "security_id": ids["sec"]["ZAG"]})
    c.post("/rebalance/review/confirm")
    c.post(f"/rebalance/execute/{txn_id(app, ids, 'BUY', 'My RRSP', 'ZAG')}", data={})
    assert overrides(app, ids) == []


def test_override_breaking_a_limit_is_flagged(env):
    app, db, c, ids = env
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    # ZSDB is capped at 1% of the portfolio; force more than that into it
    c.post("/rebalance/override", data={"account_id": ids["acc"]["Joint"], "group_id": gid(app, ids),
                                         "security_id": ids["sec"]["ZSDB"], "amount": "29000"})
    s = summary(app, ids)
    assert s["override_warnings"] and any("ZSDB" in w for w in s["override_warnings"])
    assert "ZSDB" in c.get("/rebalance").get_data(as_text=True)


def test_class_past_its_max_is_offered_a_trim(env):
    app, db, c, ids = env
    # Bonds on target (11%), but Bond-US at 5.5% against a 4% max: no new money to fix it
    from models import Account, Holding
    with app.app_context():
        db.session.add(Holding(account_id=ids["acc"]["My RRSP"], security_id=ids["sec"]["BIV"],
                               quantity=130_000 / (77 * 1.38), price=77.0))
        for h in Holding.query.join(Account).filter(Account.portfolio_id == ids["p"]):
            if h.security_id == ids["sec"]["ZAG"]:
                h.quantity = 130_000 / 14
            elif h.security_id == ids["sec"]["XEQT"]:
                h.quantity = 260_000 * 89 / 11 / 2 / 40
        for a in Account.query.filter_by(portfolio_id=ids["p"]):
            a.cash_balance = 0
        db.session.commit()
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    s = summary(app, ids)
    assert [d["name"] for d in s.get("trim_offer", [])] == ["Bond-US"]
    assert ("SELL", "My RRSP", "BIV") not in plan(app, ids)
    assert "Include the trim" in c.get("/rebalance").get_data(as_text=True)
    c.post("/rebalance/generate", data={"trim": "1"})
    got = plan(app, ids)
    assert ("SELL", "My RRSP", "BIV") in got
    assert summary(app, ids).get("trim_accepted")
    c.post("/rebalance/generate", data={"trim": "0"})
    assert ("SELL", "My RRSP", "BIV") not in plan(app, ids)
