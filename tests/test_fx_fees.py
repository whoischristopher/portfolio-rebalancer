"""Currency conversion fees (Settings → Currency conversion fee): a tiered schedule by the
size of each account's conversion, weighed like trading costs.

Run:  python -m pytest tests/ -q
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from services.optimizer import AccountIn, PositionIn, Problem, SecurityIn, fx_fee, solve  # noqa: E402

TIERS = [(0, 1.5), (10_000, 1.0), (25_000, 0.5), (100_000, 0.0)]
EQ, BD = 1, 2
RRSP, NR = 1, 2
XUU, VTI, ZAG = 10, 11, 12
USD = 1.38


def test_fee_by_tier():
    assert fx_fee(9_999, TIERS) == pytest.approx((149.985, 1.5))
    assert fx_fee(-10_000, TIERS) == pytest.approx((100.0, 1.0))
    assert fx_fee(30_000, TIERS) == pytest.approx((150.0, 0.5))
    assert fx_fee(250_000, TIERS) == (0.0, 0.0)
    assert fx_fee(5_000, []) == (0.0, 0.0)


def make(tiers, cash=20_000, held_vti_elsewhere=True):
    """US equity under target; it can be bought as XUU (CAD) or VTI (USD). VTI is the one
    held elsewhere, so without fees it's the natural pick."""
    positions = [PositionIn(RRSP, ZAG, 60_000 / 14, None)]
    if held_vti_elsewhere:
        positions.append(PositionIn(NR, VTI, 20_000 / (250 * USD), 20_000))
    return Problem(
        accounts=[AccountIn(RRSP, "RRSP", False, cash), AccountIn(NR, "Joint", True, 0)],
        securities=[SecurityIn(XUU, "XUU", EQ, 60.0, 60.0, "CAD"),
                    SecurityIn(VTI, "VTI", EQ, 250 * USD, 250.0, "USD"),
                    SecurityIn(ZAG, "ZAG", BD, 14.0, 14.0, "CAD")],
        positions=positions, targets={EQ: 50, BD: 50}, class_names={EQ: "US Equity", BD: "Bonds"},
        buy_levels={(a, s): 0 for a in (RRSP, NR) for s in (XUU, VTI, ZAG)},
        allow_taxable_sells=False, fx_tiers=tiers)


def bought(res):
    return {res_t.security_id for res_t in res.trades if res_t.action == "BUY"}


def test_without_fees_the_usd_fund_is_fine():
    assert VTI in bought(solve(make([])))


def test_with_fees_the_cad_fund_is_preferred():
    res = solve(make(TIERS))
    assert XUU in bought(res) and VTI not in bought(res)
    assert not [n for n in res.notes if "convert about" in n]


def test_fee_is_shown_and_paid_from_cash():
    # Only VTI can be bought: the plan converts and the fee comes out of the cash.
    p = make(TIERS)
    p.buy_levels = {k: v for k, v in p.buy_levels.items() if k[1] != XUU}
    res = solve(p)
    buys = [t for t in res.trades if t.action == "BUY" and t.security_id == VTI]
    assert buys
    net = sum((1 if t.action == "BUY" else -1) * t.amount_base for t in res.trades if t.account_id == RRSP)
    fee, pct = fx_fee(sum(t.amount_base for t in buys), TIERS)
    assert fee > 0 and net + fee <= 20_000 + 0.01
    assert any("Conversion fee about" in n and f"({pct:g}%)" in n for n in res.notes)


def test_settings_parse():
    pytest.importorskip("flask_sqlalchemy")
    pytest.importorskip("flask_login")
    pytest.importorskip("authlib")
    if "app" not in sys.modules:
        import tempfile
        os.environ.setdefault("SECRET_KEY", "test")
        os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'portfolio.db')}"
    from app import _parse_fx_tiers
    form = {"fx_from_1": "0", "fx_pct_1": "1.5", "fx_from_2": "10,000", "fx_pct_2": "1",
            "fx_from_3": "$100000", "fx_pct_3": "0%"}
    assert _parse_fx_tiers(form) == [[0, 1.5], [10_000, 1], [100_000, 0]]
    assert _parse_fx_tiers({}) == []
    assert _parse_fx_tiers({"fx_from_1": "0", "fx_pct_1": "0"}) == []          # all free = no schedule
    for bad in ({"fx_from_1": "500", "fx_pct_1": "1"}, {"fx_from_1": "0", "fx_pct_1": "x"},
                {"fx_from_1": "0", "fx_pct_1": "1", "fx_from_2": "0", "fx_pct_2": "2"}):
        with pytest.raises(ValueError):
            _parse_fx_tiers(bad)


def test_settings_round_trip():
    pytest.importorskip("flask_sqlalchemy")
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import test_buying_order as T
    app, db, c, ids = T.env.__wrapped__()
    from models import Portfolio
    c.post("/settings/update", data={"base_currency": "CAD", "balanced_threshold": "0.5", "trade_cost": "0",
                                     "taxable_sell_mode": "ask", "fx_tiers_shown": "1",
                                     "fx_from_1": "0", "fx_pct_1": "1.5", "fx_from_2": "10000", "fx_pct_2": "1"})
    with app.app_context():
        assert db.session.get(Portfolio, ids["p"]).fx_tiers == [(0, 1.5), (10000, 1)]
    page = c.get("/settings").get_data(as_text=True)
    assert 'name="fx_from_2" value="10000"' in page and 'name="fx_pct_1"' in page
