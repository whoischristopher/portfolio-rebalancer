"""Person and tax profile: the figures behind the Dashboard's "Tax this year" tile, and later
the strategy advisor's snapshot.

Everything here is read-only over the portfolio and its TaxYear rows; the tax arithmetic
lives in services/tax.py.
"""
from __future__ import annotations

from datetime import date

from services import tax


def age_in(portfolio, year: int) -> int | None:
    """Age reached during `year` (only the birth year is stored)."""
    return year - portfolio.birth_year if portfolio.birth_year else None


def _share_before(day: date | None, year: int) -> float:
    """Fraction of `year` before `day` (1 if day is after the year or None, 0 if before it)."""
    if day is None or day.year > year:
        return 1.0
    if day.year < year:
        return 0.0
    start, end = date(year, 1, 1), date(year + 1, 1, 1)
    return (day - start).days / (end - start).days


def estimated_income(portfolio, year: int) -> float | None:
    """A rough taxable income for `year` apart from capital gains, from the profile:
    employment until the retirement date, the pension after it, and CPP from its start age.
    OAS, RRSP/RRIF withdrawals, interest and dividends are not included. None = nothing set."""
    parts = []
    before = _share_before(portfolio.retirement_date, year)
    if portfolio.employment_income:
        parts.append(portfolio.employment_income * before)
    if portfolio.pension_income and portfolio.retirement_date:
        parts.append(portfolio.pension_income * (1 - before))
    age = age_in(portfolio, year)
    if portfolio.cpp_income and portfolio.cpp_start_age and age is not None and age >= portfolio.cpp_start_age:
        parts.append(portfolio.cpp_income)
    return sum(parts) if parts else None


def tax_year(portfolio, year: int):
    for ty in portfolio.tax_years:
        if ty.year == year:
            return ty
    return None


def summary(portfolio, app_gains: float, year: int | None = None) -> dict | None:
    """What the Dashboard shows for `year` (default this year). `app_gains` = net capital gains
    realised this year by trades and redemptions recorded in the app (base currency).
    None when nothing about the person or their tax has been entered."""
    year = year or date.today().year
    ty = tax_year(portfolio, year)
    if not portfolio.birth_year and ty is None and not portfolio.employment_income:
        return None
    province = (portfolio.province or tax.DEFAULT_PROVINCE).upper()
    other = ty.other_income if ty and ty.other_income is not None else None
    estimated = other is None
    if estimated:
        other = estimated_income(portfolio, year)
    outside = (ty.outside_gains or 0.0) if ty else 0.0
    carried = (ty.loss_carryforward or 0.0) if ty else 0.0
    gains = (app_gains or 0.0) + outside
    out = dict(
        year=year, tables_year=tax.tables_year(year), age=age_in(portfolio, year),
        province=province, province_name=tax.PROVINCE_NAMES.get(province, province),
        supported=tax.supported(province),
        other_income=other, income_estimated=estimated and other is not None,
        app_gains=app_gains or 0.0, outside_gains=outside, net_gains=gains, loss_carryforward=carried,
        rrsp_room=ty.rrsp_room if ty else None, tfsa_room=ty.tfsa_room if ty else None,
    )
    income = other or 0.0
    g = tax.gains_tax(income, gains, carried, year, province)
    out.update(gains_tax=g.tax, taxable_gains=g.taxable_gains, losses_applied=g.losses_applied,
               losses_left=g.losses_left, marginal_on_gains=g.marginal_on_gains,
               marginal=tax.marginal_rate(income + g.taxable_gains - g.losses_applied, year, province)
               if other is not None else None)
    # OAS clawback uses net income, which counts taxable gains before any carried-forward
    # losses (those come off later, in taxable income).
    age = out['age']
    out['show_oas'] = bool(portfolio.oas_start_age) or (age is not None and age >= 60)
    if out['show_oas'] and other is not None:
        net_income = income + g.taxable_gains
        out['oas_threshold'] = tax.oas_threshold(year)
        out['oas_headroom'] = tax.oas_headroom(net_income, year)
        out['oas_clawback'] = tax.oas_clawback(net_income, year)
        out['oas_age'] = portfolio.oas_start_age or 65
        out['oas_payable'] = age is not None and age >= out['oas_age']
    if portfolio.birth_year:
        out['rrif_by'] = portfolio.birth_year + tax.RRIF_CONVERSION_AGE
        jan1_age = year - portfolio.birth_year - 1
        out['rrif_factor'] = tax.rrif_factor(jan1_age) if jan1_age >= tax.RRIF_CONVERSION_AGE else None
    return out
