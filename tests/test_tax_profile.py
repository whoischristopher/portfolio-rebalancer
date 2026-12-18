"""Person and tax profile (strategy advisor, Phase 0): the tax module's figures, the
Settings form, the household link and the Dashboard's "Tax this year" tile.

Run:  python -m pytest tests/ -q
"""
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from services import tax


# --- services/tax.py -------------------------------------------------------------------

@pytest.mark.parametrize("income, rate", [
    # Published 2026 Ontario combined marginal rates (federal 14% lowest bracket).
    (30_000, 19.05), (60_000, 29.65), (100_000, 31.48), (120_000, 43.41), (160_000, 44.97), (300_000, 53.53),
])
def test_ontario_marginal_rates_2026(income, rate):
    assert tax.marginal_rate(income, 2026, "ON") * 100 == pytest.approx(rate, abs=0.01)


def test_marginal_rate_ignores_health_premium_steps():
    # The premium steps up by $150 just above $200,000; the marginal rate must not spike.
    assert tax.marginal_rate(200_000, 2026) == pytest.approx(0.4826, abs=1e-4)
    assert tax.ontario_health_premium(250_000) == 900 and tax.ontario_health_premium(15_000) == 0


def test_unsupported_province_gives_no_figures():
    assert tax.income_tax(100_000, 2026, "BC") is None and not tax.supported("QC") and tax.supported("on")


def test_years_without_tables_use_the_closest_earlier_one():
    assert tax.tables_year(2027) == 2026 and tax.tables_year(2020) == 2026
    assert tax.income_tax(80_000, 2027) == tax.income_tax(80_000, 2026)


def test_gains_tax_uses_half_inclusion_and_carried_losses():
    g = tax.gains_tax(150_000, 80_000, 0, 2026)
    assert g.taxable_gains == 40_000 and g.losses_applied == 0
    assert g.tax == pytest.approx(tax.income_tax(190_000, 2026) - tax.income_tax(150_000, 2026))
    g = tax.gains_tax(150_000, 80_000, 50_000, 2026)          # more carried losses than taxable gains
    assert g.losses_applied == 40_000 and g.losses_left == 10_000 and g.tax == 0 and g.marginal_on_gains == 0
    g = tax.gains_tax(150_000, -20_000, 5_000, 2026)          # a net loss adds to the carry-forward
    assert g.tax == 0 and g.losses_left == 15_000


def test_oas_clawback_and_rrif_minimums():
    assert tax.oas_threshold(2026) == 95_323 and tax.oas_threshold(2030) == 95_323
    assert tax.oas_clawback(105_323, 2026) == pytest.approx(1_500)
    assert tax.oas_headroom(90_323, 2026) == 5_000
    assert tax.rrif_factor(65) == pytest.approx(1 / 25)
    assert tax.rrif_factor(71) == pytest.approx(0.0528) and tax.rrif_factor(99) == 0.20
    assert tax.rrif_minimum(500_000, 80) == pytest.approx(34_100)


# --- services/profile.py ---------------------------------------------------------------

def _person(**kw):
    d = dict(birth_year=1962, province="ON", employment_income=None, pension_income=None, cpp_start_age=None,
             cpp_income=None, oas_start_age=None, retirement_date=None, tax_years=[])
    d.update(kw)
    return SimpleNamespace(**d)


def test_income_is_estimated_from_the_profile():
    from services.profile import estimated_income
    p = _person(employment_income=120_000, pension_income=40_000, retirement_date=date(2026, 7, 2),
                cpp_start_age=65, cpp_income=15_000)
    assert estimated_income(p, 2025) == 120_000
    assert estimated_income(p, 2026) == pytest.approx(120_000 * 0.5 + 40_000 * 0.5, rel=0.01)
    assert estimated_income(p, 2027) == 55_000               # pension + CPP (age 65)
    assert estimated_income(_person(), 2026) is None


def test_summary_counts_gains_and_oas_headroom():
    from services.profile import summary
    ty = SimpleNamespace(year=2026, other_income=90_000, outside_gains=2_000, loss_carryforward=1_000,
                         rrsp_room=None, tfsa_room=7_000)
    s = summary(_person(tax_years=[ty]), app_gains=10_000, year=2026)
    assert s["age"] == 64 and s["net_gains"] == 12_000 and s["losses_applied"] == 1_000
    assert s["oas_headroom"] == pytest.approx(95_323 - 96_000)   # taxable gains count, carried losses don't
    assert not s["oas_payable"] and s["oas_age"] == 65
    assert s["rrif_by"] == 2033 and s["rrif_factor"] is None and not s["income_estimated"]
    assert summary(_person(birth_year=None), app_gains=0, year=2026) is None


# --- app: Settings form and Dashboard tile ----------------------------------------------

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

from test_groups_app import env  # noqa: E402,F401  (fixture)


def test_profile_form_saves_person_year_and_household(env):
    app, db, c, ids = env
    from models import Portfolio, TaxYear
    with app.app_context():
        spouse = Portfolio(user_id=ids["user"], name="Spouse", base_currency="CAD")
        db.session.add(spouse); db.session.commit()
        spouse_id = spouse.id
    r = c.post("/settings/profile", data={
        "birth_year": "1965", "province": "ON", "employment_income": "150,000", "cpp_start_age": "65",
        "cpp_income": "$15000", "other_income": "160000", "outside_gains": "-2500", "loss_carryforward": "4000",
        "tfsa_room": "7000", "household_portfolio_id": str(spouse_id)}, follow_redirects=True)
    assert "Person and tax profile saved." in r.get_data(as_text=True)
    with app.app_context():
        P = db.session.get(Portfolio, ids["p"])
        assert (P.birth_year, P.province, P.employment_income, P.cpp_income) == (1965, "ON", 150_000, 15_000)
        assert P.household_portfolio_id == spouse_id and db.session.get(Portfolio, spouse_id).household_portfolio_id == P.id
        ty = TaxYear.query.filter_by(portfolio_id=P.id, year=date.today().year).one()
        assert (ty.other_income, ty.outside_gains, ty.loss_carryforward, ty.tfsa_room) == (160_000, -2_500, 4_000, 7_000)
    # Clearing the link clears both sides; a bad value is refused without saving anything.
    c.post("/settings/profile", data={"birth_year": "1965", "province": "ON"})
    with app.app_context():
        assert db.session.get(Portfolio, spouse_id).household_portfolio_id is None
    r = c.post("/settings/profile", data={"birth_year": "abc", "province": "ON"}, follow_redirects=True)
    assert "Birth year must be a number." in r.get_data(as_text=True)
    r = c.post("/settings/profile", data={"province": "XX"}, follow_redirects=True)
    assert "Choose a province" in r.get_data(as_text=True)


def test_dashboard_tile_counts_gains_recorded_in_the_app(env):
    app, db, c, ids = env
    from models import RebalanceTransaction
    assert "Tax this year" not in c.get("/dashboard").get_data(as_text=True)    # nothing entered yet
    with app.app_context():
        db.session.add(RebalanceTransaction(
            user_id=ids["user"], portfolio_id=ids["p"], account_id=ids["acc"]["Joint"], security_id=ids["sec"]["XEQT"],
            action="SELL", quantity=100, price=40, amount=4_000, currency="CAD", realized_gain=3_000,
            executed=True, executed_at=datetime.utcnow(), trade_date=date.today()))
        db.session.add(RebalanceTransaction(      # last year's gain doesn't count
            user_id=ids["user"], portfolio_id=ids["p"], account_id=ids["acc"]["Joint"], security_id=ids["sec"]["XEQT"],
            action="SELL", quantity=1, price=40, amount=40, currency="CAD", realized_gain=999,
            executed=True, executed_at=datetime.utcnow(), trade_date=date(date.today().year - 1, 6, 1)))
        db.session.commit()
    c.post("/settings/profile", data={"birth_year": "1960", "province": "ON", "other_income": "100000"})
    page = c.get("/dashboard").get_data(as_text=True)
    assert "Tax this year" in page and "$3,000" in page and "OAS clawback" in page
    c.post("/settings/profile", data={"birth_year": "1960", "province": "BC"})
    assert "only worked out for Ontario" in c.get("/dashboard").get_data(as_text=True)
