"""Spending tiers: indexed need, T2 minimums in years inside a group, the T1 target, and
the withdrawal to fund external cash.

Run:  python -m pytest tests/ -q
"""
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

from test_groups_app import env, plan, save  # noqa: E402,F401  (env is a fixture)


def test_need_is_indexed_from_its_as_of_date():
    from services.spending import external_cash_target, indexed_need, tiers_active
    p = SimpleNamespace(spending_need=60_000, spending_as_of=date(2026, 1, 1), spending_index_pct=2.0,
                        retirement_date=date(2030, 1, 1), tiers_lead_years=2, external_cash_years=1)
    assert indexed_need(p, date(2026, 1, 1)) == pytest.approx(60_000)
    assert indexed_need(p, date(2028, 1, 1)) == pytest.approx(60_000 * 1.02 ** 2, rel=1e-3)
    assert external_cash_target(p, date(2028, 1, 1)) == pytest.approx(62_424, rel=1e-3)
    assert not tiers_active(p, date(2027, 12, 1)) and tiers_active(p, date(2028, 1, 2))
    p.spending_need = None
    assert indexed_need(p) is None and not tiers_active(p)


def _setup(app, db, c, ids, retire):
    """Bonds on target (11%) and in band, all in ZAG (RRSP and TFSA), no cash. BIV is tagged
    short-term (T2) with a 1-year minimum."""
    from models import Account, Holding, Portfolio, Security
    with app.app_context():
        for h in Holding.query.join(Account).filter(Account.portfolio_id == ids["p"]):
            if h.security_id == ids["sec"]["ZAG"]:
                h.quantity = 140_000 / 14
            elif h.security_id == ids["sec"]["XEQT"]:
                h.quantity = 240_000 * 89 / 11 / 2 / 40
        db.session.add(Holding(account_id=ids["acc"]["My RRSP"], security_id=ids["sec"]["ZAG"], quantity=100_000 / 14,
                               price=14.0))
        for a in Account.query.filter_by(portfolio_id=ids["p"]):
            a.cash_balance = 0
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.spending_as_of, P.spending_index_pct = 60_000, date.today(), 2.0
        P.retirement_date, P.tiers_lead_years, P.short_term_years = retire, 2, 1
        db.session.get(Security, ids["sec"]["BIV"]).short_term = True
        db.session.commit()
    save(c, ids)


def test_short_term_minimum_is_built_once_tiers_are_active(env):
    app, db, c, ids = env
    _setup(app, db, c, ids, retire=date.today() + timedelta(days=365 * 5))
    c.post("/rebalance/generate", data={"fresh": "1"})
    assert plan(app, ids) == {}                     # not active yet: the group is in band, nothing to do
    page = c.get("/dashboard").get_data(as_text=True)
    assert "Spending tiers" in page and "of $60,000 needed" in page and "T2 minimum applies from" in page
    from models import Portfolio
    with app.app_context():
        db.session.get(Portfolio, ids["p"]).retirement_date = date.today() + timedelta(days=365)
        db.session.commit()
    c.post("/rebalance/generate", data={"fresh": "1"})
    got = plan(app, ids)
    assert got[("SELL", "My RRSP", "ZAG")] == pytest.approx(60_000, rel=0.05)
    assert got[("BUY", "My RRSP", "BIV")] * 1.38 == pytest.approx(60_000, rel=0.05)     # BIV is in USD
    assert not any(k[0] == "SELL" and k[1] == "Joint" for k in got)


def test_tagged_security_outside_a_group_is_flagged(env):
    app, db, c, ids = env
    from models import Portfolio, Security
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.short_term_years = 60_000, 2
        db.session.get(Security, ids["sec"]["XEQT"]).short_term = True
        db.session.commit()
    page = c.get("/settings").get_data(as_text=True)
    assert "XEQT is tagged short-term but not in an asset class group" in page


def test_security_form_sets_the_tag(env):
    app, db, c, ids = env
    from models import Security
    c.post(f"/securities/{ids['sec']['ZSDB']}/edit", data={"ticker": "ZSDB", "name": "ZSDB", "currency": "CAD",
                                                           "asset_class_id": ids["ac"]["Bond-CA"], "price": "30",
                                                           "short_term": "on"})
    with app.app_context():
        assert db.session.get(Security, ids["sec"]["ZSDB"]).short_term


def test_settings_card_and_t1_target(env):
    app, db, c, ids = env
    page = c.post("/settings/spending", data={"spending_need": "80,000", "spending_index_pct": "2",
                                              "retirement_date": "2030-06-01", "tiers_lead_years": "3",
                                              "external_cash_years": "1.5", "short_term_years": "2"}, follow_redirects=True).get_data(as_text=True)
    assert "Spending tiers saved" in page and "$120,000" in page and "2027-06-0" in page
    assert "$160,000" in page and "No security is tagged short-term yet" in page
    page = c.post("/settings/spending", data={"spending_need": "abc"}, follow_redirects=True).get_data(as_text=True)
    assert "must be a number" in page
    page = c.post("/settings/spending", data={"spending_need": ""}, follow_redirects=True).get_data(as_text=True)
    assert "turned off" in page


def test_withdrawal_prompt_plans_sales_and_is_taken_off_the_cash(env):
    app, db, c, ids = env
    from models import Account, Portfolio
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.spending_as_of, P.external_cash_years = 60_000, date.today(), 1
        P.retirement_date = date.today() - timedelta(days=1)
        for a in Account.query.filter_by(portfolio_id=ids["p"]):
            a.cash_balance = 0
        db.session.commit()
    save(c, ids)
    page = c.get("/rebalance").get_data(as_text=True)
    assert "Do you need to withdraw from the portfolio to fund external cash?" in page and "$60,000" in page
    c.post("/rebalance/withdrawal", data={"account_id": ids["acc"]["My RRSP"], "amount": "50000"})
    got = plan(app, ids)
    # the RRSP raises the $50k on top of rebalancing what stays (BIV is in USD)
    net = got[("SELL", "My RRSP", "XEQT")] - got.get(("BUY", "My RRSP", "BIV"), 0) * 1.38
    assert net == pytest.approx(50_000, abs=200)
    page = c.get("/rebalance").get_data(as_text=True)
    assert "Planned withdrawal" in page
    # not yet sold: marking it done is refused
    page = c.post("/rebalance/withdrawal/done", follow_redirects=True).get_data(as_text=True)
    assert "Record the sales" in page
    with app.app_context():
        db.session.get(Account, ids["acc"]["My RRSP"]).cash_balance = 55_000
        db.session.commit()
    c.post("/rebalance/withdrawal/done")
    with app.app_context():
        assert db.session.get(Account, ids["acc"]["My RRSP"]).cash_balance == pytest.approx(5_000)
        assert db.session.get(Portfolio, ids["p"]).planned_withdrawal is None


def test_no_prompt_before_withdrawals_start(env):
    app, db, c, ids = env
    from models import Portfolio
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.retirement_date = 60_000, date.today() + timedelta(days=400)
        db.session.commit()
    assert "fund external cash" not in c.get("/rebalance").get_data(as_text=True)


def test_upgrade_turns_a_class_minimum_in_years_into_tags(env):
    app, db, c, ids = env
    save(c, ids)
    from migrations import convert_member_years
    from models import AllocationGroupMember, Portfolio, Security
    with app.app_context():
        AllocationGroupMember.query.filter_by(asset_class_id=ids["ac"]["Bond-US"]).one().min_years = 3
        db.session.commit()
        convert_member_years()
        convert_member_years()                       # idempotent
        assert db.session.get(Portfolio, ids["p"]).short_term_years == 3
        assert db.session.get(Security, ids["sec"]["BIV"]).short_term
        assert not db.session.get(Security, ids["sec"]["ZAG"]).short_term
        assert AllocationGroupMember.query.filter_by(asset_class_id=ids["ac"]["Bond-US"]).one().min_years is None
