"""Cash per currency: each account holds its own currency and the other (CAD/USD). Buys in
a currency spend that cash first; only what's missing is converted (and charged the fee).

Run:  python -m pytest tests/ -q
"""
import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from services.optimizer import AccountIn, PositionIn, Problem, SecurityIn, solve  # noqa: E402

TIERS = [(0, 1.5), (10_000, 1.0), (25_000, 0.5), (100_000, 0.0)]
EQ, BD = 1, 2
RRSP = 1
VTI, ZAG = 11, 12
USD = 1.38


def make(cad, usd_base, tiers=TIERS):
    """US equity (VTI only, in USD) under target in an RRSP holding CAD and USD cash: its
    target is exactly the cash, so nothing needs selling."""
    eq = (cad + usd_base) / (60_000 + cad + usd_base) * 100
    return Problem(
        accounts=[AccountIn(RRSP, "RRSP", False, cad + usd_base, foreign_cash={"USD": usd_base} if usd_base else {})],
        securities=[SecurityIn(VTI, "VTI", EQ, 250 * USD, 250.0, "USD"), SecurityIn(ZAG, "ZAG", BD, 14.0, 14.0, "CAD")],
        positions=[PositionIn(RRSP, ZAG, 60_000 / 14, None)], targets={EQ: eq, BD: 100 - eq},
        class_names={EQ: "US Equity", BD: "Bonds"}, buy_levels={(RRSP, VTI): 0, (RRSP, ZAG): 0},
        allow_taxable_sells=False, fx_tiers=tiers)


def spent(res, ccy="USD"):
    return sum(t.amount_base for t in res.trades if t.action == "BUY" and t.currency == ccy)


def test_usd_cash_buys_usd_without_a_conversion():
    res = solve(make(cad=0, usd_base=20_000))
    assert spent(res) == pytest.approx(20_000, abs=400)
    assert not [n for n in res.notes if "convert" in n]


def test_only_the_shortfall_is_converted_and_charged():
    res = solve(make(cad=10_000, usd_base=12_000))
    note = next(n for n in res.notes if "convert about" in n)
    assert "after spending the USD cash already there" in note
    # Only the CAD part is converted: just under $10k (cash must also cover the fee), so the
    # 1.5% tier, on that part only – not 1% of all $22k
    assert "convert about US$7," in note and "(1.5%)" in note and "about $148" in note
    assert spent(res) == pytest.approx(21_850, abs=400)


def test_usd_cash_can_fund_cad_buys_by_converting_back():
    # Bonds short, only USD cash: converted back to buy ZAG (equity already over)
    p = make(cad=0, usd_base=20_000)
    p = Problem(**{**p.__dict__, "positions": [PositionIn(RRSP, VTI, 80_000 / (250 * USD), None)],
                   "targets": {EQ: 80, BD: 20}})
    res = solve(p)
    assert spent(res, "CAD") > 15_000
    assert any("of its USD cash to CAD" in n for n in res.notes)


def test_without_a_fee_schedule_both_balances_are_one_pot():
    res = solve(make(cad=10_000, usd_base=12_000, tiers=[]))
    assert spent(res) == pytest.approx(22_000, abs=400)


pytest.importorskip("flask_sqlalchemy")


def test_account_spends_its_currency_first():
    from models import Account
    fx = {"USD_TO_CAD": 1.38, "CAD_TO_USD": 1 / 1.38}
    a = Account(currency="CAD", cash_balance=1_000.0, cash_alt=500.0)
    assert a.alt_currency == "USD" and a.cash_in_base("CAD", fx) == pytest.approx(1_690)
    assert a.spend_cash(400, "USD", fx) == 0 and a.cash_alt == pytest.approx(100) and a.cash_balance == 1_000
    assert a.spend_cash(300, "USD", fx) == 0 and a.cash_alt == 0
    assert a.cash_balance == pytest.approx(1_000 - 200 * 1.38)
    a.add_cash(250, "USD", fx)
    a.add_cash(10, "CAD", fx)
    assert a.cash_alt == 250 and a.cash_balance == pytest.approx(1_000 - 200 * 1.38 + 10)
    assert a.spend_cash(10_000, "CAD", fx) > 0 and a.cash_balance == 0 and a.cash_alt == 0




from test_groups_app import env, plan  # noqa: E402,F401  (env is a fixture)


def test_holdings_page_saves_both_balances_and_a_usd_buy_spends_usd(env):
    app, db, c, ids = env
    from models import Account, RebalanceTransaction
    rrsp = ids["acc"]["My RRSP"]
    c.post(f"/accounts/{rrsp}/cash", data={"cash_balance": "0", "cash_alt": "30,000"})
    with app.app_context():
        a = db.session.get(Account, rrsp)
        assert (a.cash_balance, a.cash_alt) == (0, 30_000)
    assert "US$30,000" in c.get("/holdings").get_data(as_text=True)
    c.post("/rebalance/generate", data={"fresh": "1"})
    with app.app_context():
        t = next(t for t in RebalanceTransaction.query.filter_by(portfolio_id=ids["p"], account_id=rrsp, action="BUY")
                 if t.security.currency == "USD")
        tid, cost = t.id, t.quantity * t.price
    c.post(f"/rebalance/execute/{tid}", data={})
    with app.app_context():
        a = db.session.get(Account, rrsp)
        assert a.cash_alt == pytest.approx(30_000 - cost, abs=1) and a.cash_balance == pytest.approx(0, abs=1)
