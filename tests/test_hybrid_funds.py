"""Hybrid securities (one product, several asset classes) and products closed to new
positions – in the optimiser and through the app.

Run:  python -m pytest tests/ -q
"""
import json
import os
import sys
import tempfile
import uuid
from datetime import datetime

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from services.optimizer import AccountIn, HoldingLimit, PositionIn, Problem, SecurityIn, solve  # noqa: E402

EQ, PE, PC, INF = 1, 2, 3, 4
NAMES = {EQ: "Equity", PE: "Private Equity", PC: "Private Credit", INF: "Infrastructure"}
RRSP, TFSA = 1, 2
XEQT, S_PE, S_PC, PMF = 10, 20, 30, 40
MIX = {PE: 0.40, INF: 0.35, PC: 0.25}


def _problem(targets, mix=MIX, positions=None, cash=(100_000, 100_000), with_pmf=True, **kw):
    secs = [SecurityIn(XEQT, "XEQT", EQ, 40, 40, "CAD"),
            SecurityIn(S_PE, "PE", PE, 1, 1, "CAD", sellable=False, managed=True),
            SecurityIn(S_PC, "PC", PC, 1, 1, "CAD", sellable=False, managed=True)]
    # PE and PC are closed to new positions: held in, and so only buyable in, the RRSP.
    levels = {(RRSP, XEQT): 0, (TFSA, XEQT): 0, (RRSP, S_PE): 0, (RRSP, S_PC): 0}
    if with_pmf:
        secs.append(SecurityIn(PMF, "PMF", PE, 1, 1, "CAD", sellable=False, managed=True, mix=mix))
        levels |= {(RRSP, PMF): 0, (TFSA, PMF): 0}
    if positions is None:
        positions = [PositionIn(RRSP, XEQT, 25_000), PositionIn(TFSA, XEQT, 10_000),
                     PositionIn(RRSP, S_PE, 210_000), PositionIn(RRSP, S_PC, 190_000)]
    kw.setdefault("holding_limits", {(RRSP, S_PE): HoldingLimit(10_000, 220_000),
                                     (RRSP, S_PC): HoldingLimit(250_000, 440_000)})
    return Problem(accounts=[AccountIn(RRSP, "RRSP", False, cash[0]), AccountIn(TFSA, "TFSA", False, cash[1])],
                   securities=secs, positions=positions, targets=targets, class_names=NAMES, buy_levels=levels,
                   closed_to_new={S_PE, S_PC}, **kw)


def _bought(res, security):
    return sum(t.amount_base for t in res.trades if t.action == "BUY" and t.security_id == security)


def test_hybrid_fills_several_classes_at_once():
    res = solve(_problem({EQ: 68, PE: 15, PC: 13, INF: 4}))
    assert not res.out_of_band
    assert _bought(res, PMF) > 100_000
    # Drift after trading is exactly each class's share of what was bought.
    total = res.total_value
    assert res.drift_after[INF] == pytest.approx((0.35 * _bought(res, PMF) / total - 0.04) * 100, abs=1e-6)
    pe = 210_000 + _bought(res, S_PE) + 0.40 * _bought(res, PMF)
    assert res.drift_after[PE] == pytest.approx((pe / total - 0.15) * 100, abs=1e-6)
    assert _bought(res, S_PE) <= 10_000 + 0.01
    assert any("PMF covers several asset classes" in n and "Infrastructure" in n for n in res.notes)


def test_plain_mix_of_one_class_equals_a_plain_security():
    a = solve(_problem({EQ: 70, PE: 15, PC: 15}, mix={PE: 1.0}))
    b = solve(_problem({EQ: 70, PE: 15, PC: 15}, mix=None))
    assert a.drift_after == pytest.approx(b.drift_after, abs=0.01)


def test_hybrid_is_not_bought_when_it_does_more_harm_than_good():
    # PE is short; PC and infrastructure are at target. Past their bands, a hybrid dollar adds
    # 40 cents where it's needed and 60 where it isn't: the plan stops there and says why.
    pos = [PositionIn(RRSP, XEQT, 25_000), PositionIn(TFSA, XEQT, 10_000),
           PositionIn(RRSP, S_PE, 220_000), PositionIn(RRSP, S_PC, 280_000)]
    res = solve(_problem({EQ: 70, PE: 17, PC: 13, INF: 0}, positions=pos,
                         holding_limits={(RRSP, S_PE): HoldingLimit(0, 220_000)}))
    assert res.drift_after[PC] <= 0.5 + 0.01                      # buying stops once both others are past the band
    assert res.drift_after[PE] < -0.5 and sum(res.cash_left.values()) + _bought(res, XEQT) > 100_000
    note = next(n for n in res.notes if n.startswith("Private Equity is still"))
    assert "PE is closed to new positions" in note and "PMF also adds to other asset classes" in note
    assert "open another broker account" not in " ".join(res.notes)      # can't be done for a closed product


def test_closed_with_no_alternative_says_so():
    res = solve(_problem({EQ: 70, PE: 15, PC: 15}, with_pmf=False))
    assert any("nothing else in this asset class can be bought" in n for n in res.notes)
    assert any("takes no new positions" in n for n in res.notes)


def test_fractional_final_respects_every_class_of_the_hybrid():
    res = solve(_problem({EQ: 68, PE: 15, PC: 13, INF: 4}, cash=(100_000.37, 99_999.81)))
    assert max(abs(d) for d in res.drift_after.values()) <= 0.5 + 1e-6
    assert all(c >= -0.01 for c in res.cash_left.values())


def test_locked_hybrid_shifts_targets_of_all_its_classes():
    pos = [PositionIn(RRSP, XEQT, 10_000), PositionIn(RRSP, PMF, 600_000)]
    res = solve(_problem({EQ: 90, PE: 10, INF: 0, PC: 0}, positions=pos, cash=(0, 0), holding_limits={},
                         no_target={INF, PC}))
    assert res.effective_targets[PE] == pytest.approx(24)
    assert res.effective_targets[INF] == pytest.approx(21)
    assert set(res.redemptions) == {PE}            # no redemption asked for classes the user set no target for


def test_no_swap_between_a_hybrid_and_a_security_sharing_a_class():
    secs = [SecurityIn(1, "EQ", EQ, 10, 10, "CAD"), SecurityIn(2, "PCF", PC, 10, 10, "CAD"),
            SecurityIn(3, "MIX", PE, 10, 10, "CAD", mix={PE: 0.6, PC: 0.4})]
    res = solve(Problem(accounts=[AccountIn(RRSP, "RRSP", False, 0)], securities=secs,
                        positions=[PositionIn(RRSP, 1, 5_000), PositionIn(RRSP, 2, 5_000)],
                        targets={EQ: 50, PC: 30, PE: 20}, class_names=NAMES,
                        buy_levels={(RRSP, s): 0 for s in (1, 2, 3)}))
    actions = {(t.action, t.security_id) for t in res.trades}
    assert not {("SELL", 2), ("BUY", 3)} <= actions


# --------------------------------------------------------------------------- #
# Through the app
# --------------------------------------------------------------------------- #
@pytest.fixture()
def env():
    pytest.importorskip("flask_sqlalchemy")
    pytest.importorskip("flask_login")
    pytest.importorskip("authlib")
    if "app" not in sys.modules:
        os.environ.setdefault("SECRET_KEY", "test")
        os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'portfolio.db')}"
    from app import app, db
    from models import Account, AssetClass, ExchangeRate, Holding, Portfolio, Security, Target, User
    with app.app_context():
        if not ExchangeRate.query.count():
            for frm, to, r in (("USD", "CAD", 1.38), ("CAD", "USD", 1 / 1.38)):
                db.session.add(ExchangeRate(from_currency=frm, to_currency=to, rate=r, date=datetime.utcnow(),
                                            source="test"))
        tag = uuid.uuid4().hex[:8]
        u = User(google_id=f"hy-{tag}", email=f"hy-{tag}@example.com", name="Hybrid")
        db.session.add(u); db.session.flush()
        p = Portfolio(user_id=u.id, name="Mine", base_currency="CAD")
        db.session.add(p); db.session.flush()
        ac = {n: AssetClass(portfolio_id=p.id, name=n) for n in ("Equity", "Private Equity", "Private Credit")}
        db.session.add_all(ac.values()); db.session.flush()
        for n, pct in (("Equity", 70), ("Private Equity", 15), ("Private Credit", 15)):
            db.session.add(Target(user_id=u.id, portfolio_id=p.id, asset_class_id=ac[n].id, target_percentage=pct))
        kw = dict(portfolio_id=p.id, currency="CAD")
        xeqt = Security(ticker="XEQT", asset_class_id=ac["Equity"].id, last_price=40.0, **kw)
        pe = Security(ticker="PE", asset_class_id=ac["Private Equity"].id, last_price=1.0, is_illiquid=True,
                      auto_update_price=False, **kw)
        pc = Security(ticker="PC", asset_class_id=ac["Private Credit"].id, last_price=1.0, is_illiquid=True,
                      auto_update_price=False, **kw)
        db.session.add_all([xeqt, pe, pc]); db.session.flush()
        rrsp = Account(user_id=u.id, portfolio_id=p.id, name="RRSP", is_registered=True, cash_balance=100_000)
        tfsa = Account(user_id=u.id, portfolio_id=p.id, name="TFSA", is_registered=True, cash_balance=100_000)
        db.session.add_all([rrsp, tfsa]); db.session.flush()
        for a, s, q, pr in ((rrsp, xeqt, 25_000, 40), (tfsa, xeqt, 10_000, 40), (rrsp, pe, 210_000, 1),
                            (rrsp, pc, 190_000, 1)):
            db.session.add(Holding(account_id=a.id, security_id=s.id, quantity=q, price=pr))
        db.session.commit()
        ids = dict(user=u.id, p=p.id, rrsp=rrsp.id, tfsa=tfsa.id, pe=pe.id, pc=pc.id, xeqt=xeqt.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(ids["user"]); s["_fresh"] = True; s["portfolio_id"] = ids["p"]
    return app, db, c, ids


def _add_pmf(c, classes=("Private Equity", "Private Infrastructure", "Private Credit", ""),
             pcts=("40", "35", "25", "")):
    return c.post("/securities/add", data={"ticker": "PMF", "currency": "CAD", "price": "1", "is_illiquid": "on",
                                           "is_managed": "on", "asset_class_name": "Private Equity",
                                           "mix_class[]": list(classes), "mix_pct[]": list(pcts)},
                  follow_redirects=True).get_data(as_text=True)


def _buys(app, ids):
    from models import RebalanceTransaction
    with app.app_context():
        return {(t.account.name, t.security.ticker): t.amount for t in
                RebalanceTransaction.query.filter_by(portfolio_id=ids["p"], executed=False, action="BUY")}


def _sec(ids, ticker):
    from models import Security
    return Security.query.filter_by(portfolio_id=ids["p"], ticker=ticker).first()


def test_top_up_only_and_closed(env):
    app, db, c, ids = env
    edit = {"ticker": "PE", "currency": "CAD", "price": "1.0000", "is_illiquid": "on", "account_limit": "220000"}
    c.post(f"/securities/{ids['pe']}/edit", data=edit)
    c.post("/rebalance/generate")
    assert ("TFSA", "PE") in _buys(app, ids)                     # open: RRSP fills up, the rest goes to the TFSA
    c.post(f"/securities/{ids['pe']}/edit", data={**edit, "buy_status": "existing"})
    c.post("/rebalance/generate")
    assert ("TFSA", "PE") not in _buys(app, ids) and ("RRSP", "PE") in _buys(app, ids)
    assert "top-up only" in c.get("/securities").get_data(as_text=True)
    c.post(f"/securities/{ids['pe']}/edit", data={**edit, "buy_status": "closed"})
    c.post("/rebalance/generate")
    assert not [k for k in _buys(app, ids) if k[1] == "PE"]


def test_hybrid_end_to_end(env):
    app, db, c, ids = env
    from models import AssetClass, Holding, Portfolio
    page = _add_pmf(c)
    assert "Private Infrastructure has no target" in page and "Private Equity 40%" in page
    with app.app_context():
        pmf = _sec(ids, "PMF")
        assert pmf.asset_class.name == "Private Equity" and pmf.is_hybrid
        infra = AssetClass.query.filter_by(portfolio_id=ids["p"], name="Private Infrastructure").one().id
        pmf_id, pe_class = pmf.id, pmf.asset_class_id
    for s, limit in (("pe", "220000"), ("pc", "440000")):
        c.post(f"/securities/{ids[s]}/edit", data={"ticker": s.upper(), "currency": "CAD", "is_illiquid": "on",
                                                   "buy_status": "existing", "account_limit": limit})
    c.post("/rebalance/generate")
    with app.app_context():
        plan = json.loads(db.session.get(Portfolio, ids["p"]).last_plan_summary)
    assert any("35% of PMF" in n and "counts as 0%" in n for n in plan["notes"])
    assert any(d["name"] == "Private Infrastructure" and d["target"] == 0 for d in plan["drift"])

    # Fold infrastructure into PE: no more warning, and everything lands in its band.
    page = c.post(f"/securities/{pmf_id}/edit", data={
        "ticker": "PMF", "currency": "CAD", "price": "1.0000", "is_illiquid": "on",
        "mix_class[]": ["Private Equity", "Private Equity", "Private Credit"], "mix_pct[]": ["40", "35", "25"]},
        follow_redirects=True).get_data(as_text=True)
    assert "has no target" not in page and "Private Equity 75%" in page
    c.post("/rebalance/generate")
    with app.app_context():
        plan = json.loads(db.session.get(Portfolio, ids["p"]).last_plan_summary)
    assert not any(d["out_of_band"] for d in plan["drift"])
    assert any(k[1] == "PMF" for k in _buys(app, ids))

    # Holdings are split across classes everywhere the allocation is shown.
    with app.app_context():
        db.session.add(Holding(account_id=ids["tfsa"], security_id=pmf_id, quantity=100_000, price=1))
        db.session.commit()
    alloc = c.get("/api/portfolio/summary").get_json()["asset_allocation"]
    assert alloc[str(pe_class)] == pytest.approx(210_000 + 75_000)
    assert str(infra) not in alloc
    for url in ("/dashboard", "/holdings", "/securities", "/targets", "/setup/targets", "/rebalance",
                f"/securities/{pmf_id}/edit", "/securities/add"):
        assert c.get(url).status_code == 200
    assert c.get("/api/holdings").get_json()


@pytest.mark.parametrize("classes,pcts,msg", [
    (("Private Equity", "Infra"), ("40", "35"), "need to total 100%"),
    (("Private Equity", ""), ("40", "60"), "Choose an asset class"),
    (("Private Equity", "Infra"), ("100", ""), "Enter the share"),
    (("Private Equity", "Infra"), ("nan", "60"), "need to total 100%"),
])
def test_bad_splits_are_refused(env, classes, pcts, msg):
    app, db, c, ids = env
    assert msg in _add_pmf(c, classes, pcts)
    with app.app_context():
        from models import AssetClass
        assert _sec(ids, "PMF") is None
        assert not AssetClass.query.filter_by(portfolio_id=ids["p"], name="Infra").count()


def test_split_needs_no_single_asset_class(env):
    """The browser must not insist on the single asset class either (no `required` in the
    HTML – app.js adds it only while there's no split)."""
    import re
    app, db, c, ids = env
    field = re.search(r'<input[^>]*name="asset_class_name"[^>]*>', c.get("/securities/add").get_data(as_text=True))
    assert "required" not in field.group(0)
    split = {"mix_class[]": ["Private Equity", "Private Credit"], "mix_pct[]": ["60", "40"]}
    c.post("/securities/add", data={"ticker": "NOAC", "currency": "CAD", "price": "1", **split})
    with app.app_context():
        s = _sec(ids, "NOAC")
        assert s.is_hybrid and s.asset_class.name == "Private Equity"
        sid = s.id
    c.post(f"/securities/{sid}/edit", data={"ticker": "NOAC", "currency": "CAD", **split, "mix_pct[]": ["30", "70"]})
    with app.app_context():
        assert _sec(ids, "NOAC").asset_class.name == "Private Credit"
    page = c.post("/securities/add", data={"ticker": "NONE", "currency": "CAD", "mix_class[]": [""], "mix_pct[]": [""]},
                  follow_redirects=True).get_data(as_text=True)
    assert "Choose an asset class, or enter a split" in page       # a plain security still needs one


def test_hybrid_cannot_join_a_phase_out(env):
    app, db, c, ids = env
    _add_pmf(c)
    with app.app_context():
        pmf_id = _sec(ids, "PMF").id
    page = c.post(f"/securities/{ids['pe']}/edit", data={"ticker": "PE", "currency": "CAD", "replaced_by_id": pmf_id},
                  follow_redirects=True).get_data(as_text=True)
    assert "like-for-like" in page
    page = c.post(f"/securities/{pmf_id}/edit", data={"ticker": "PMF", "currency": "CAD", "replaced_by_id": ids["pe"]},
                  follow_redirects=True).get_data(as_text=True)
    assert "can&#39;t be part of a phase-out" in page


def test_clearing_the_split_and_copying_a_portfolio(env):
    app, db, c, ids = env
    from models import Portfolio, Security, SecurityAllocation
    _add_pmf(c)
    c.post(f"/securities/{ids['pe']}/edit", data={"ticker": "PE", "currency": "CAD", "buy_status": "existing"})
    c.post("/portfolios/add", data={"name": "Spouse", "copy_setup": "on"})
    with app.app_context():
        new = Portfolio.query.filter_by(user_id=ids["user"], name="Spouse").one()
        copy = Security.query.filter_by(portfolio_id=new.id, ticker="PMF").one()
        assert {a.asset_class.name: a.percentage for a in copy.allocations} == {
            "Private Equity": 40, "Private Infrastructure": 35, "Private Credit": 25}
        assert all(a.asset_class.portfolio_id == new.id for a in copy.allocations)
        assert Security.query.filter_by(portfolio_id=new.id, ticker="PE").one().buy_status == "existing"
        nid, copy_id = new.id, copy.id
    c.post(f"/portfolios/{nid}/delete", data={"confirm_name": "Spouse"})
    c.post(f"/portfolios/{ids['p']}/switch")
    with app.app_context():
        assert not SecurityAllocation.query.filter_by(security_id=copy_id).count()
        pmf_id = _sec(ids, "PMF").id
    c.post(f"/securities/{pmf_id}/edit", data={"ticker": "PMF", "currency": "CAD", "asset_class_name": "Private Credit",
                                                "mix_class[]": ["", ""], "mix_pct[]": ["", ""]})
    with app.app_context():
        pmf = _sec(ids, "PMF")
        assert not pmf.is_hybrid and pmf.asset_class.name == "Private Credit"


def test_redemption_from_a_hybrid(env):
    """Redeeming a hybrid lowers a class by only its share, so more must be redeemed – and
    units suggested for one class aren't suggested again for another."""
    app, db, c, ids = env
    from models import Holding, Portfolio
    _add_pmf(c, ("Private Equity", "Private Credit"), ("50", "50"))
    with app.app_context():
        Holding.query.filter(Holding.security_id.in_([ids["pe"], ids["pc"]])).delete()
        db.session.add(Holding(account_id=ids["tfsa"], security_id=_sec(ids, "PMF").id, quantity=1_600_000, price=1))
        db.session.commit()
    c.post("/rebalance/generate")                  # total 3.2M, PMF 1.6M → 25% in each class, target 15%
    with app.app_context():
        reds = json.loads(db.session.get(Portfolio, ids["p"]).last_plan_summary)["redemptions"]
    assert len(reds) == 1                          # the second class is covered by the same units
    y = reds[0]["holdings"][0]["suggested_value"]
    assert (800_000 - 0.5 * y) / (3_200_000 - y) == pytest.approx(0.15, abs=1e-4)
