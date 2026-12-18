"""
Canadian personal income tax figures for the strategy advisor (Phase 0).

Pure functions, no database: income tax (federal + provincial), marginal rates, the tax on
capital gains realised this year after loss carry-forwards, the OAS recovery tax ("clawback")
and RRIF minimum withdrawals.

Scope and simplifications – this is for homework, not for filing:
  * Only the basic personal amount is claimed as a credit (no age amount, pension credit,
    CPP/EI credits, dividend tax credits, Ontario tax reduction or Ontario Trillium benefit).
  * Capital gains use the 50% inclusion rate. Net capital losses carried forward are the
    amounts on your CRA notice of assessment (already at the 50% inclusion rate), applied
    only against this year's taxable capital gains.
  * Provinces: only those in PROVINCIAL tables. Other provinces return None; the app says so.

Figures (2026), checked 18 Dec 2026:
  * Federal and Ontario brackets: CRA, "Canadian income tax rates for individuals – current
    and previous years" (canada.ca … /tax-rates-brackets/current-year.html).
  * Basic personal amounts and Ontario surtax: taxtips.ca, 2025–2026 Ontario tax rates.
  * OAS recovery thresholds: canada.ca, "Old Age Security pension recovery tax" (the 2026
    income-year figures are estimates until CRA confirms them).
  * RRIF minimum factors: CRA, Budget 2015 minimum withdrawal factors (age 71+);
    under 71 the factor is 1 / (90 − age).
A year without its own tables uses the latest one available (see tables_year()).
"""
from __future__ import annotations

from dataclasses import dataclass

CAPITAL_GAINS_INCLUSION = 0.5

# Each table: ascending (from income, rate). The first row starts at 0.
FEDERAL = {
    2026: dict(
        brackets=[(0, 0.14), (58_523, 0.205), (117_045, 0.26), (181_440, 0.29), (258_482, 0.33)],
        # The basic personal amount shrinks from its maximum to its minimum across the 29% bracket.
        bpa_max=16_452, bpa_min=14_829, bpa_phase=(181_440, 258_482),
    ),
}

PROVINCIAL = {
    'ON': {
        2026: dict(
            brackets=[(0, 0.0505), (53_891, 0.0915), (107_785, 0.1116), (150_000, 0.1216), (220_000, 0.1316)],
            bpa=12_989,
            # Surtax on Ontario tax (after credits): 20% above the first, a further 36% above the second.
            surtax=[(5_818, 0.20), (7_446, 0.36)],
            health_premium=True,
        ),
    },
}

PROVINCE_NAMES = {
    'AB': 'Alberta', 'BC': 'British Columbia', 'MB': 'Manitoba', 'NB': 'New Brunswick',
    'NL': 'Newfoundland and Labrador', 'NS': 'Nova Scotia', 'NT': 'Northwest Territories',
    'NU': 'Nunavut', 'ON': 'Ontario', 'PE': 'Prince Edward Island', 'QC': 'Quebec',
    'SK': 'Saskatchewan', 'YT': 'Yukon',
}
DEFAULT_PROVINCE = 'ON'

# OAS recovery tax: by income year, (threshold, recovery rate).
OAS_THRESHOLD = {2024: 90_997, 2025: 93_454, 2026: 95_323}
OAS_RECOVERY_RATE = 0.15

# RRIF minimum withdrawal factors from age 71 (percent of the 1 January value).
RRIF_FACTORS = {
    71: 5.28, 72: 5.40, 73: 5.53, 74: 5.67, 75: 5.82, 76: 5.98, 77: 6.17, 78: 6.36, 79: 6.58,
    80: 6.82, 81: 7.08, 82: 7.38, 83: 7.71, 84: 8.08, 85: 8.51, 86: 8.99, 87: 9.55, 88: 10.21,
    89: 10.99, 90: 11.92, 91: 13.06, 92: 14.49, 93: 16.34, 94: 18.79,
}
RRIF_FACTOR_95_PLUS = 20.0
RRIF_CONVERSION_AGE = 71   # an RRSP must become a RRIF (or annuity) by the end of the year you turn 71


def supported(province: str | None) -> bool:
    return (province or '').upper() in PROVINCIAL


def tables_year(year: int) -> int:
    """The year whose tables are used for `year`: its own, else the closest earlier one, else
    the earliest available."""
    years = sorted(FEDERAL)
    earlier = [y for y in years if y <= year]
    return earlier[-1] if earlier else years[0]


def _bracket_tax(income: float, brackets) -> float:
    tax = 0.0
    for i, (lo, rate) in enumerate(brackets):
        hi = brackets[i + 1][0] if i + 1 < len(brackets) else None
        if income <= lo:
            break
        tax += (min(income, hi) - lo if hi is not None else income - lo) * rate
    return tax


def _federal_tax(income: float, t: dict) -> float:
    lo, hi = t['bpa_phase']
    if income <= lo:
        bpa = t['bpa_max']
    elif income >= hi:
        bpa = t['bpa_min']
    else:
        bpa = t['bpa_max'] - (t['bpa_max'] - t['bpa_min']) * (income - lo) / (hi - lo)
    lowest = t['brackets'][0][1]
    return max(0.0, _bracket_tax(income, t['brackets']) - bpa * lowest)


def ontario_health_premium(income: float) -> float:
    """Ontario Health Premium (not indexed): at most $900 a year."""
    steps = [  # (from, base, rate on the excess, cap)
        (200_000, 750, 0.25, 900), (72_000, 600, 0.25, 750), (48_000, 450, 0.25, 600),
        (36_000, 300, 0.06, 450), (20_000, 0, 0.06, 300),
    ]
    for lo, base, rate, cap in steps:
        if income > lo:
            return min(cap, base + (income - lo) * rate)
    return 0.0


def _provincial_tax(income: float, t: dict, premium: bool = True) -> float:
    lowest = t['brackets'][0][1]
    basic = max(0.0, _bracket_tax(income, t['brackets']) - t['bpa'] * lowest)
    surtax = sum(max(0.0, basic - threshold) * rate for threshold, rate in t.get('surtax', []))
    hp = ontario_health_premium(income) if premium and t.get('health_premium') else 0.0
    return basic + surtax + hp


def income_tax(taxable_income: float, year: int, province: str = DEFAULT_PROVINCE,
               premium: bool = True) -> float | None:
    """Federal + provincial tax on `taxable_income` (dollars), or None for an unsupported
    province. premium=False leaves out the Ontario Health Premium (see marginal_rate)."""
    prov = PROVINCIAL.get((province or '').upper())
    if prov is None:
        return None
    y = tables_year(year)
    income = max(0.0, float(taxable_income or 0))
    p_tab = prov.get(y) or prov[max(prov)]
    return _federal_tax(income, FEDERAL[y]) + _provincial_tax(income, p_tab, premium)


def marginal_rate(taxable_income: float, year: int, province: str = DEFAULT_PROVINCE,
                  step: float = 100.0) -> float | None:
    """Tax on the next `step` dollars of ordinary income, as a fraction (e.g. 0.4341).
    Leaves out the Ontario Health Premium: it is at most $900 a year, but its short steps
    would show a misleading spike (e.g. 73% just above $200,000)."""
    now = income_tax(taxable_income, year, province, premium=False)
    if now is None:
        return None
    return (income_tax(taxable_income + step, year, province, premium=False) - now) / step


@dataclass
class GainsTax:
    net_gains: float           # capital gains minus capital losses this year (can be negative)
    taxable_gains: float       # after the inclusion rate, before carry-forwards
    losses_applied: float      # net capital losses carried forward used this year
    losses_left: float         # carry-forward still available after this year
    tax: float | None          # extra tax this year because of the gains (None: province unsupported)
    marginal_on_gains: float | None   # tax on the next dollar of capital gain


def gains_tax(other_income: float, gains: float, losses_carried: float, year: int,
              province: str = DEFAULT_PROVINCE) -> GainsTax:
    """Extra tax this year from `gains` (net capital gains, dollars) on top of `other_income`,
    after applying `losses_carried` (net capital losses from earlier years, as on the notice
    of assessment). A net loss this year adds to the carry-forward and costs no tax."""
    net = float(gains or 0)
    carried = max(0.0, float(losses_carried or 0))
    taxable = max(0.0, net) * CAPITAL_GAINS_INCLUSION
    applied = min(carried, taxable)
    left = carried - applied + (-net * CAPITAL_GAINS_INCLUSION if net < 0 else 0.0)
    base = income_tax(other_income, year, province)
    if base is None:
        return GainsTax(net, taxable, applied, left, None, None)
    after = taxable - applied
    tax = income_tax(other_income + after, year, province) - base
    # The next dollar of gain is sheltered while carry-forward remains.
    if carried - applied > 0:
        marginal = 0.0
    else:
        m = marginal_rate(other_income + after, year, province)
        marginal = m * CAPITAL_GAINS_INCLUSION
    return GainsTax(net, taxable, applied, left, tax, marginal)


def oas_threshold(income_year: int) -> int:
    years = sorted(OAS_THRESHOLD)
    earlier = [y for y in years if y <= income_year]
    return OAS_THRESHOLD[earlier[-1] if earlier else years[0]]


def oas_clawback(net_income: float, income_year: int) -> float:
    """OAS recovery tax on `net_income` (before any cap at the OAS actually received)."""
    return max(0.0, float(net_income or 0) - oas_threshold(income_year)) * OAS_RECOVERY_RATE


def oas_headroom(net_income: float, income_year: int) -> float:
    """Income that can still be added this year before the clawback starts (negative = over)."""
    return oas_threshold(income_year) - float(net_income or 0)


def rrif_factor(age: int) -> float:
    """Minimum withdrawal as a fraction of the RRIF's value on 1 January, by age on that date."""
    if age >= 95:
        return RRIF_FACTOR_95_PLUS / 100
    if age >= 71:
        return RRIF_FACTORS[age] / 100
    return 1 / (90 - age)


def rrif_minimum(value: float, age: int) -> float:
    return float(value or 0) * rrif_factor(age)
