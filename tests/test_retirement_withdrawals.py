"""Spending tiers phase 2: where a withdrawal comes from inside its account, the yearly
prompt and history, and years of spending covered.

Run:  python -m pytest tests/ -q
"""
from datetime import date, timedelta

import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

from test_groups_app import env, plan, save  # noqa: E402,F401  (env is a fixture)


def _state(app, db, c, ids, equity_after):
    """$2M, no cash: XEQT split between the RRSP and Joint, ZSDB (T2) $50k in the RRSP, ZAG
    the rest of the bonds in the TFSA. Equities end at *equity_after* % once $20k leaves
    the RRSP."""
    from models import Account, Holding, Portfolio, Security
    total, w = 2_000_000, 20_000
    eq = equity_after / 100 * (total - w)
    with app.app_context():
        for h in Holding.query.join(Account).filter(Account.portfolio_id == ids["p"]):
            if h.security_id == ids["sec"]["XEQT"]:
                h.quantity = eq / 2 / 40
            elif h.security_id == ids["sec"]["ZAG"]:
                h.quantity = (total - eq - 50_000) / 14
        db.session.add(Holding(account_id=ids["acc"]["My RRSP"], security_id=ids["sec"]["ZSDB"], quantity=50_000 / 30,
                               price=30.0))
        for a in Account.query.filter_by(portfolio_id=ids["p"]):
            a.cash_balance = 0
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.spending_as_of, P.short_term_years = 60_000, date.today(), 0.5
        P.retirement_date = date.today() - timedelta(days=30)
        db.session.get(Security, ids["sec"]["ZSDB"]).short_term = True
        db.session.commit()
    save(c, ids)
    c.post("/rebalance/withdrawal", data={"account_id": ids["acc"]["My RRSP"], "amount": str(w)})
    return plan(app, ids)


def notes(app, ids):
    import json
    from models import Portfolio
    with app.app_context():
        return json.loads(Portfolio.query.get(ids["p"]).last_plan_summary)["notes"]


def test_equities_at_target_are_sold(env):
    app, db, c, ids = env
    got = _state(app, db, c, ids, equity_after=89.8)           # still in its band after selling $20k
    assert ("SELL", "My RRSP", "XEQT") in got and ("SELL", "My RRSP", "ZSDB") not in got


def test_equities_below_target_sell_short_term_first(env):
    app, db, c, ids = env
    got = _state(app, db, c, ids, equity_after=88.8)          # within its band, just under target
    assert got.get(("SELL", "My RRSP", "ZSDB"), 0) >= 19_900       # (and a little more, toward the equity target)
    assert ("SELL", "My RRSP", "XEQT") not in got
    assert any("short-term (T2) holdings are sold for it before equities" in n for n in notes(app, ids))


def test_equities_far_below_target_are_never_sold(env):
    app, db, c, ids = env
    got = _state(app, db, c, ids, equity_after=78)            # 10% below 89 is 80.1
    assert ("SELL", "My RRSP", "XEQT") not in got and ("SELL", "My RRSP", "ZSDB") in got
    assert any("no equities are sold for it" in n for n in notes(app, ids))


def test_withdrawal_history_yearly_prompt_and_default_account(env):
    app, db, c, ids = env
    from models import Account, Portfolio, Withdrawal
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.spending_as_of = 60_000, date.today()
        P.retirement_date, P.withdrawal_account_id = date.today() - timedelta(days=1), ids["acc"]["My TFSA"]
        db.session.commit()
    page = c.get("/rebalance").get_data(as_text=True)
    assert "A year&#39;s withdrawal is due" in page or "A year's withdrawal is due" in page
    assert 'value="60000"' in page
    assert f'<option value="{ids["acc"]["My TFSA"]}" selected' in page
    c.post("/rebalance/withdrawal", data={"account_id": ids["acc"]["My TFSA"], "amount": "5000"})
    c.post("/rebalance/withdrawal/done")
    with app.app_context():
        rows = Withdrawal.query.filter_by(portfolio_id=ids["p"]).all()
        assert [(r.amount, r.date) for r in rows] == [(5000, date.today())]
        assert db.session.get(Account, ids["acc"]["My TFSA"]).cash_balance == pytest.approx(5_000)
    page = c.get("/rebalance").get_data(as_text=True)
    assert "Last withdrawal: $5,000" in page and "withdrawal is due" not in page


def test_settings_save_floor_and_default_account(env):
    app, db, c, ids = env
    c.post("/settings/spending", data={"spending_need": "60000", "equity_floor_pct": "15",
                                       "withdrawal_account_id": str(ids["acc"]["Joint"])})
    from models import Portfolio
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        assert (P.equity_floor_pct, P.withdrawal_account_id) == (15, ids["acc"]["Joint"])


def test_dashboard_years_covered(env):
    app, db, c, ids = env
    from models import Portfolio, Security
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.spending_as_of, P.external_cash_years, P.short_term_years = 100_000, date.today(), 1, 1
        db.session.get(Security, ids["sec"]["ZAG"]).short_term = True
        db.session.commit()
    save(c, ids)
    page = c.get("/dashboard").get_data(as_text=True)
    # $2.0M portfolio (cash included), $160k ZAG (T2), no other bonds
    assert "T1 1.0 (target, not tracked) · T2 1.6 · T3 0.0" in page and "whole portfolio 20.0" in page
    assert "total 21.0" in page


def test_short_term_is_refilled_from_equities_above_their_band(env):
    app, db, c, ids = env
    from models import Account, Holding, Portfolio, Security
    with app.app_context():
        for h in Holding.query.join(Account).filter(Account.portfolio_id == ids["p"]):
            if h.security_id == ids["sec"]["XEQT"]:
                h.quantity = 950_000 / 40                     # equities 95% against 89%
            elif h.security_id == ids["sec"]["ZAG"]:
                h.quantity = 100_000 / 14
        for a in Account.query.filter_by(portfolio_id=ids["p"]):
            a.cash_balance = 0
        P = db.session.get(Portfolio, ids["p"])
        P.spending_need, P.spending_as_of, P.short_term_years = 60_000, date.today(), 1
        db.session.get(Security, ids["sec"]["BIV"]).short_term = True
        db.session.commit()
    save(c, ids)
    c.post("/rebalance/generate", data={"fresh": "1"})
    got = plan(app, ids)
    assert ("SELL", "My RRSP", "XEQT") in got
    assert got[("BUY", "My RRSP", "BIV")] * 1.38 >= 59_000          # T2 filled to a year of spending
