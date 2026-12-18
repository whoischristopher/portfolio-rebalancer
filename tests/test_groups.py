"""Asset class groups: one target for several classes, the buying order per account, class
maximums / minimums, security caps and the last-resort relocation (services/optimizer.py).

Run:  python -m pytest tests/ -q
"""
import os
import random
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from services.optimizer import (AccountIn, GroupIn, HoldingLimit, PositionIn, Problem, SecurityIn,  # noqa: E402
                                apply_groups, solve)

CA_EQ, US_EQ, BOND_CA, BOND_US = 1, 2, 3, 4
NAMES = {CA_EQ: "CA Equity", US_EQ: "US Equity", BOND_CA: "Bond-CA", BOND_US: "Bond-US"}
RRSP, TFSA, NR, LIRA = 1, 2, 3, 4
XIC, XUU, BIV, ZAG, ZSDB, ZDB = 10, 11, 12, 13, 14, 15
TICK = {XIC: "XIC", XUU: "XUU", BIV: "BIV", ZAG: "ZAG", ZSDB: "ZSDB", ZDB: "ZDB"}
PRICE = {XIC: 40, XUU: 60, BIV: 77 * 1.38, ZAG: 14, ZSDB: 30, ZDB: 15}
CLASS = {XIC: CA_EQ, XUU: US_EQ, BIV: BOND_US, ZAG: BOND_CA, ZSDB: BOND_CA, ZDB: BOND_CA}
ORDER = {RRSP: [BIV, ZAG], LIRA: [BIV, ZAG], TFSA: [ZAG], NR: [ZSDB, ZDB]}
BONDS = -1


def make(cash, values, *, us_rrsp_only=False, order=None, members=None, caps=None, target=11.0, acb=None, **kw):
    """cash {account: $}, values {(account, security): $}; equities 40 / 49, bonds 11."""
    levels = {(a, s): 0 for a in (RRSP, TFSA, NR, LIRA) for s in TICK}
    if us_rrsp_only:
        for a in (TFSA, NR, LIRA):
            del levels[(a, XUU)]
    for key in kw.pop("forbid", ()):
        levels.pop(key)
    kw.setdefault("allow_taxable_sells", False)
    p = Problem(
        accounts=[AccountIn(RRSP, "RRSP", False, cash.get(RRSP, 0)), AccountIn(TFSA, "TFSA", False, cash.get(TFSA, 0)),
                  AccountIn(NR, "Non-Reg", True, cash.get(NR, 0)), AccountIn(LIRA, "LIRA", False, cash.get(LIRA, 0))],
        securities=[SecurityIn(s, TICK[s], CLASS[s], PRICE[s], 77 if s == BIV else PRICE[s], "USD" if s == BIV else "CAD")
                    for s in TICK],
        positions=[PositionIn(a, s, v / PRICE[s], (acb or {}).get((a, s), v)) for (a, s), v in values.items()],
        targets={CA_EQ: 40, US_EQ: 49}, class_names=NAMES, buy_levels=levels, **kw)
    group = GroupIn(1, "Bonds", target, members or {BOND_CA: (5, 11), BOND_US: (0, 4)},
                    ORDER if order is None else order)
    return apply_groups(p, [group], {ZSDB: 3} if caps is None else caps)


def trades(res, action=None):
    return {(t.action, t.account_id, TICK[t.security_id]): t.amount_base for t in res.trades
            if action in (None, t.action)}


def bond_trades(res):
    return {k: v for k, v in trades(res).items() if k[2] in ("BIV", "ZAG", "ZSDB", "ZDB")}


def share(res, name, when="after"):
    return next(d[when] for d in res.group_split[BONDS] if d["name"] == name)


# --------------------------------------------------------------------------- #
# The six acceptance tests
# --------------------------------------------------------------------------- #
CASH = {RRSP: 77_000, NR: 213_000, TFSA: 93_000}


def test_1_each_account_buys_its_first_choice():
    t = 8_000_000                        # 3% cap = $240k, so $213k of ZSDB fits
    res = solve(make(CASH, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (TFSA, ZAG): .11 * t - 383_000}))
    assert trades(res) == pytest.approx({("BUY", RRSP, "BIV"): 77_000, ("BUY", NR, "ZSDB"): 213_000,
                                         ("BUY", TFSA, "ZAG"): 93_000}, abs=1)
    assert any("BIV in RRSP" in n and "first choice" in n and "Bond-US would be 1.0% (maximum 4%)" in n for n in res.notes)


@pytest.mark.parametrize("fractional", [True, False])
def test_2_cap_reached_partway_spills_to_the_next_choice(fractional):
    t = 6_000_000                        # 3% cap = $180k
    res = solve(make(CASH, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (TFSA, ZAG): .11 * t - 383_000},
                     fractional_final=fractional))
    got = trades(res)
    assert set(got) == {("BUY", RRSP, "BIV"), ("BUY", NR, "ZSDB"), ("BUY", NR, "ZDB"), ("BUY", TFSA, "ZAG")}
    assert 180_000 - 31 <= got[("BUY", NR, "ZSDB")] <= 180_000 + 1e-6
    assert got[("BUY", NR, "ZDB")] == pytest.approx(33_000, abs=50)
    assert any("ZDB in Non-Reg" in n and "ZSDB is at its 3% maximum" in n for n in res.notes)


def test_3_class_at_its_maximum_sends_rrsp_money_to_the_next_choice():
    t = 6_000_000
    res = solve(make({RRSP: 77_000}, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (RRSP, BIV): .04 * t,
                                      (TFSA, ZAG): .07 * t - 77_000}))
    assert trades(res) == pytest.approx({("BUY", RRSP, "ZAG"): 77_000}, abs=1)
    assert any("Bond-US is at its 4% maximum" in n for n in res.notes)


@pytest.mark.parametrize("us", [0, 1, 2.5, 4])
@pytest.mark.parametrize("cash", [0, 20_000])
def test_4_group_on_target_means_no_bond_trades_whatever_the_split(us, cash):
    t = 6_000_000
    v = {(NR, XIC): .40 * t - cash, (RRSP, XUU): .49 * t, (TFSA, ZAG): (11 - us) / 100 * t - 400, (RRSP, ZAG): 400}
    if us:
        v[(RRSP, BIV)] = us / 100 * t
    res = solve(make({NR: cash}, v))
    assert not bond_trades(res)          # not even tidying up the $400 position
    assert bool(res.trades) == bool(cash)


def test_5_class_past_its_maximum_is_not_sold_and_new_money_goes_elsewhere():
    t = 6_000_000
    res = solve(make({RRSP: 60_000, LIRA: 30_000}, {
        (NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (RRSP, BIV): .045 * t, (TFSA, ZAG): .065 * t - 90_000}))
    assert trades(res) == pytest.approx({("BUY", RRSP, "ZAG"): 60_000, ("BUY", LIRA, "ZAG"): 30_000}, abs=1)
    assert any("Bond-US is 4.50%" in n and "Nothing is sold" in n for n in res.notes)
    # …and with nothing to invest, nothing happens
    res = solve(make({}, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (RRSP, BIV): .045 * t, (TFSA, ZAG): .065 * t}))
    assert not res.trades


def test_6_no_groups_or_caps_hands_back_the_same_problem():
    p = make({}, {(NR, XIC): 1000})
    plain = Problem(accounts=p.accounts, securities=p.securities, positions=p.positions, targets={CA_EQ: 100},
                    class_names=NAMES, buy_levels={})
    assert apply_groups(plain, []) is plain
    assert apply_groups(plain, [], {ZSDB: None}) is plain


# Recorded from the engine as it was before groups existed (commit 8a045a6).
BEFORE_GROUPS = "f627395e64081b32"


def test_6_without_groups_the_solver_gets_exactly_the_same_problem_as_before(monkeypatch):
    """Digest of everything passed to the solver for 40 random portfolios. Comparing inputs
    rather than trades keeps this independent of the SciPy/HiGHS version. If a deliberate
    change to the engine breaks it, record the new digest."""
    import hashlib
    from services import optimizer
    digest, real = hashlib.sha256(), optimizer.milp

    def spy(c, *, integrality, bounds, constraints, options):
        if first:
            first.clear()
            A = constraints.A.tocoo()
            cells = sorted(zip(A.row.tolist(), A.col.tolist(), A.data.tolist()))
            for arr in (c, integrality, bounds.lb, bounds.ub, constraints.lb, constraints.ub,
                        [x for cell in cells for x in cell]):
                digest.update(",".join(f"{float(x):.9g}" for x in arr).encode())
        return real(c, integrality=integrality, bounds=bounds, constraints=constraints, options=options)

    monkeypatch.setattr(optimizer, "milp", spy)
    for seed in range(40):
        first = [True]                   # stage 1 only: later stages build on the solver's answer
        optimizer.solve(random_problem(optimizer, seed))
    assert digest.hexdigest()[:16] == BEFORE_GROUPS


def random_problem(M, seed):
    g = random.Random(seed)
    classes = range(1, g.randint(2, 5) + 1)
    accounts = [M.AccountIn(i, f"A{i}", g.random() < .4, g.choice([0, g.uniform(0, 9e4)])) for i in range(1, g.randint(1, 4) + 1)]
    securities = []
    for j in range(len(classes) + g.randint(0, 4)):
        price, k = g.uniform(5, 200), j % len(classes) + 1
        other = g.choice(classes)
        securities.append(M.SecurityIn(100 + j, f"S{j}", k, price, price, "CAD", sellable=g.random() > .1,
                                       mix={k: .6, other: .4} if other != k and g.random() < .15 else None))
    positions = [M.PositionIn(1, 100, 500.0, None)]
    for a in accounts:
        for s in securities:
            if g.random() < .45:
                v = g.uniform(100, 2e5)
                positions.append(M.PositionIn(a.id, s.id, v / s.price, v * g.uniform(.5, 1.3) if a.taxable else None))
    parts = [g.random() + .1 for _ in classes]
    return M.Problem(accounts, securities, positions, {k: 100 * x / sum(parts) for k, x in zip(classes, parts)},
                     {k: f"C{k}" for k in classes},
                     {(a.id, s.id): g.choice([0, 0, 1, 2]) for a in accounts for s in securities if g.random() < .8},
                     threshold_pp=g.choice([.5, 1]), trade_cost=g.choice([0, 5]), allow_taxable_sells=g.random() < .5,
                     holding_limits={(1, 100): M.HoldingLimit(5e3, 5e3)} if g.random() < .2 else {})


# --------------------------------------------------------------------------- #
# Buying order and limits
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("amount", [8_000, 14_000, 25_000])
def test_order_beats_topping_up_an_existing_position(amount):
    t = 600_000
    res = solve(make({RRSP: amount}, {(NR, XIC): .40 * t, (TFSA, XUU): .49 * t, (RRSP, ZAG): .11 * t - amount}))
    assert set(trades(res)) == {("BUY", RRSP, "BIV")}


def test_class_maximum_is_shared_by_accounts():
    t = 6_000_000                        # Bond-US: $60k of room for RRSP and LIRA together
    res = solve(make({RRSP: 50_000, LIRA: 50_000}, {
        (NR, XIC): .40 * t, (TFSA, XUU): .49 * t, (RRSP, BIV): .03 * t, (TFSA, ZAG): .08 * t - 100_000}))
    got = trades(res)
    biv = sum(v for k, v in got.items() if k[2] == "BIV")
    assert 60_000 - 250 <= biv <= 60_000 + 1e-6
    assert sum(got.values()) == pytest.approx(100_000, abs=50)
    assert share(res, "Bond-US") <= 4 + 1e-9


def test_nothing_allowed_leaves_the_cash_and_says_why():
    t = 6_000_000
    v = {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (RRSP, ZAG): .11 * t - 25_000}
    no_equity = [(TFSA, XIC), (TFSA, XUU)]
    res = solve(make({TFSA: 25_000}, v, order={**ORDER, TFSA: []}, forbid=no_equity))
    assert not bond_trades(res)
    assert any("TFSA" in n and "no buying order" in n for n in res.notes)
    res = solve(make({TFSA: 25_000}, v, forbid=[(TFSA, ZAG), *no_equity]))
    assert not bond_trades(res)
    assert any("ZAG can't be bought there (buying order" in n for n in res.notes)


def test_unavailable_first_choice_is_skipped():
    t = 6_000_000
    v = {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (TFSA, ZAG): .11 * t - 77_000}
    res = solve(make({RRSP: 77_000}, v, forbid=[(RRSP, BIV)]))      # e.g. Restricted on the Securities page
    assert set(trades(res)) == {("BUY", RRSP, "ZAG")}
    res = solve(make({RRSP: 77_000}, v, recent_loss_sells={BIV}))
    assert set(trades(res)) == {("BUY", RRSP, "ZAG")}


def test_per_account_limit_on_the_first_choice_spills_too():
    t = 6_000_000
    res = solve(make({RRSP: 77_000}, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t, (TFSA, ZAG): .11 * t - 77_000},
                     holding_limits={(RRSP, BIV): HoldingLimit(30_000, 30_000)}))
    got = trades(res)
    assert got[("BUY", RRSP, "BIV")] == pytest.approx(30_000, abs=110)
    assert got[("BUY", RRSP, "ZAG")] == pytest.approx(47_000, abs=110)


def test_class_under_its_minimum_comes_before_the_order():
    t = 6_000_000                        # Bond-CA min 8% = $480k, has 7.5%
    m = {BOND_CA: (8, 11), BOND_US: (0, 4)}
    res = solve(make({RRSP: 60_000}, {(NR, XIC): .40 * t, (TFSA, XUU): .49 * t, (RRSP, BIV): .025 * t,
                                      (TFSA, ZAG): .075 * t}, members=m))
    got = trades(res)
    assert got[("BUY", RRSP, "ZAG")] == pytest.approx(30_000, abs=100)     # up to the minimum …
    assert got[("BUY", RRSP, "BIV")] == pytest.approx(30_000, abs=150)     # … then back to the order
    # on target, being under the minimum triggers nothing
    res = solve(make({}, {(NR, XIC): .40 * t, (TFSA, XUU): .49 * t, (RRSP, BIV): .035 * t, (TFSA, ZAG): .075 * t}, members=m))
    assert not res.trades


def test_cap_without_a_group():
    p = Problem(accounts=[AccountIn(TFSA, "TFSA", False, 100_000)],
                securities=[SecurityIn(1, "A", 1, 10, 10, "CAD"), SecurityIn(2, "B", 1, 20, 20, "CAD")],
                positions=[PositionIn(TFSA, 1, 1)], targets={1: 100}, class_names={1: "Equity"},
                buy_levels={(TFSA, 1): 0, (TFSA, 2): 2})
    res = solve(apply_groups(p, [], {1: 30}))
    got = {t.security_id: t.amount_base for t in res.trades}
    assert got[1] == pytest.approx(30_000, abs=15) and got[2] == pytest.approx(70_000, abs=25)


# --------------------------------------------------------------------------- #
# Selling
# --------------------------------------------------------------------------- #
def over_target(zdb_acb=None, **kw):
    t = 6_000_000                        # bonds 13%, US equity 2 points short
    return make({}, {(NR, XIC): .40 * t, (RRSP, XUU): .30 * t, (NR, XUU): .17 * t, (RRSP, ZAG): .065 * t,
                     (NR, ZDB): .065 * t}, acb={(NR, ZDB): zdb_acb} if zdb_acb else None, **kw)


def test_over_target_sells_registered_first():
    for acb in (.065 * 6_000_000, .064 * 6_000_000):        # no gain, and a small one
        res = solve(over_target(acb, allow_taxable_sells=True))
        assert {k for k in trades(res, "SELL")} == {("SELL", RRSP, "ZAG")}
        assert res.drift_after[BONDS] == pytest.approx(0, abs=0.02)


def test_over_target_prefers_a_non_registered_loss():
    res = solve(over_target(.08 * 6_000_000, allow_loss_sells=True))
    assert {k for k in trades(res, "SELL")} == {("SELL", NR, "ZDB")}


def test_over_target_never_buys_the_group():
    assert not [k for k in trades(solve(over_target()), "BUY") if k[2] in ("BIV", "ZAG", "ZSDB", "ZDB")]


def test_trims_the_class_over_its_maximum_first():
    t = 6_000_000
    res = solve(make({}, {(NR, XIC): .40 * t, (RRSP, XUU): .47 * t, (RRSP, BIV): .065 * t, (RRSP, ZAG): .065 * t}))
    assert {k for k in trades(res, "SELL")} == {("SELL", RRSP, "BIV")}


# --------------------------------------------------------------------------- #
# Last resort: move bonds between accounts to make room for another class
# --------------------------------------------------------------------------- #
def stuck(gap_pct, **kw):
    """Bonds on target; US equity short, only allowed in the RRSP, which has no cash."""
    t = 6_000_000
    gap = gap_pct / 100 * t
    return make({NR: gap}, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t - gap, (RRSP, ZAG): .11 * t}, us_rrsp_only=True, **kw)


def test_relocation_when_another_class_is_outside_its_band():
    res = solve(stuck(1.5))
    got = trades(res)
    assert set(got) == {("SELL", RRSP, "ZAG"), ("BUY", RRSP, "XUU"), ("BUY", NR, "ZSDB")}
    assert got[("SELL", RRSP, "ZAG")] == pytest.approx(90_000, abs=100)     # back to target, not just the band's edge
    assert not res.out_of_band
    assert any("only to make room for US Equity" in n and "rebought as ZSDB in Non-Reg" in n for n in res.notes)


def test_no_relocation_inside_the_band():
    assert not bond_trades(solve(stuck(0.45)))


def test_no_relocation_when_something_simpler_works():
    t = 6_000_000
    res = solve(make({NR: 90_000}, {(NR, XIC): .40 * t, (RRSP, XUU): .49 * t - 90_000, (RRSP, ZAG): .11 * t}))
    assert set(trades(res)) == {("BUY", NR, "XUU")}


def test_relocation_respects_caps_and_never_uses_a_taxable_loss():
    t = 6_000_000
    res = solve(make({TFSA: 90_000}, {(NR, XIC): .40 * t - 90_000, (TFSA, XUU): .49 * t, (NR, ZDB): .11 * t},
                     acb={(NR, ZDB): .13 * t}, allow_loss_sells=True, forbid=[(TFSA, XIC)]))
    assert not trades(res, "SELL")
    res = solve(stuck(4.0))
    assert share(res, "Bond-US") <= 4 and trades(res)[("BUY", NR, "ZSDB")] <= 180_000 + 1e-6
    assert trades(res)[("BUY", NR, "ZDB")] > 50_000


# --------------------------------------------------------------------------- #
# The mirror image: other classes aren't sold to make room for the group
# --------------------------------------------------------------------------- #
def test_equities_are_not_shuffled_to_avoid_the_second_choice():
    """Both equity funds are held in both accounts, so "sell XUU in the RRSP, buy BIV there,
    rebuy XUU in Non-Reg" would save opening ZSDB and ZDB. The cash is in Non-Reg: buy there."""
    t = 2_000_000
    res = solve(make({RRSP: 20_000, TFSA: 10_000, NR: 30_000}, {
        (RRSP, XUU): .3 * t, (NR, XUU): .19 * t, (NR, XIC): .2 * t, (RRSP, XIC): .2 * t, (TFSA, ZAG): .11 * t - 60_000},
        caps={ZSDB: 1}))
    assert set(trades(res)) == {("BUY", RRSP, "BIV"), ("BUY", TFSA, "ZAG"), ("BUY", NR, "ZSDB"), ("BUY", NR, "ZDB")}


def test_equities_are_still_sold_when_bonds_cannot_be_fixed_otherwise():
    t = 2_000_000
    res = solve(make({}, {(RRSP, XUU): .50 * t, (NR, XIC): .404 * t, (TFSA, ZAG): .096 * t}))
    assert set(trades(res)) == {("SELL", RRSP, "XUU"), ("BUY", RRSP, "BIV")} and not res.out_of_band
