"""Strategy review (Phase 1 of the advisor): export a snapshot and prompt, paste Claude's
answer back, check each proposal, what-if, apply with the change log.

Run:  python -m pytest tests/ -q
"""
import json
import re

import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

from test_groups_app import env as _env, save  # noqa: E402,F401  (a fixture)


@pytest.fixture()
def env(_env):
    """The groups test portfolio, with the strategy advisor switched on."""
    app, db, c, ids = _env
    from models import User
    with app.app_context():
        db.session.get(User, ids["user"]).advisor_enabled = True
        db.session.commit()
    return _env


def _start(c):
    r = c.post("/advisor/new")
    assert r.status_code == 302
    rid = int(r.headers["Location"].rstrip("/").split("/")[-1])
    return rid, c.get(f"/advisor/{rid}").get_data(as_text=True)


def _snapshot_id(app, rid):
    from models import AdvisorReview
    with app.app_context():
        from app import db
        return db.session.get(AdvisorReview, rid).snapshot_id


def _answer(sid, proposals, memo="Looked at the bond split and fund choice."):
    return f"{memo}\n\n```json\n{json.dumps({'snapshot_id': sid, 'proposals': proposals})}\n```\n"


GOOD = [
    {"portfolio": "Mine", "setting": "group_target", "group": "Bonds", "value": 13, "reason": "More years covered.",
     "relies_on": ["spending.yearly_need_today"], "confidence": "medium"},
    {"portfolio": "Mine", "setting": "class_target", "class": "Equity", "value": 87, "reason": "Pairs with Bonds.",
     "confidence": "medium"},
    {"setting": "buying_order", "of": "Bonds", "account_type": "RRSP", "value": ["ZAG", "BIV"],
     "reason": "Canadian bonds first in the RRSP.", "confidence": "low"},
]
BAD = [
    {"setting": "class_target", "class": "Equity", "value": 80, "reason": "Too far."},
    {"setting": "buying_order", "of": "Bonds", "account_type": "RRSP", "value": ["XEQT"], "reason": "Wrong class."},
    {"setting": "trade_now", "value": 1, "reason": "Not a setting."},
    {"setting": "class_target", "class": "Bond-CA", "value": 10, "reason": "Grouped class."},
]


def test_export_has_no_identity_and_rounds_amounts(env):
    app, db, c, ids = env
    save(c, ids)
    rid, page = _start(c)
    assert "Copy the prompt" in page and "Strategy review" in page
    from models import AdvisorReview, User
    with app.app_context():
        r = db.session.get(AdvisorReview, rid)
        u = db.session.get(User, ids["user"])
        text = r.snapshot
        snap = json.loads(text)
        email = u.email
    for secret in ("My RRSP", "My TFSA", "Joint", email, "gr-"):
        assert secret not in text
    accounts = snap["household"][0]["accounts"]
    assert {a["label"] for a in accounts} == {"RRSP 1", "TFSA 1", "Non-Registered 1"}
    for h in snap["household"][0]["holdings"]:
        assert h["value"] % 1000 == 0
    assert snap["household"][0]["buying_orders"]["Bonds"]["RRSP"] == ["BIV", "ZAG"]
    assert snap["snapshot_id"] in page


def test_import_checks_each_proposal(env):
    app, db, c, ids = env
    save(c, ids)
    rid, _ = _start(c)
    sid = _snapshot_id(app, rid)
    r = c.post(f"/advisor/{rid}/import", data={"answer": _answer(sid, GOOD + BAD)}, follow_redirects=True)
    page = r.get_data(as_text=True)
    assert "Read 7 proposals, 4 of them failed the checks." in page
    assert "Looked at the bond split" in page
    from models import AdvisorProposal
    with app.app_context():
        rows = AdvisorProposal.query.filter_by(review_id=rid).order_by(AdvisorProposal.position).all()
        got = [(r.status, r.error) for r in rows]
    assert [s for s, _ in got] == ["pending"] * 3 + ["invalid"] * 4
    assert "more than 5 points" in got[3][1]
    assert "XEQT is not in Bonds" in got[4][1]
    assert "Unknown setting" in got[5][1]
    assert "is in a group" in got[6][1]


def test_answer_for_another_snapshot_is_refused(env):
    app, db, c, ids = env
    rid, _ = _start(c)
    page = c.post(f"/advisor/{rid}/import", data={"answer": _answer("abc123abc123", GOOD)},
                  follow_redirects=True).get_data(as_text=True)
    assert "is for snapshot abc123abc123" in page
    page = c.post(f"/advisor/{rid}/import", data={"answer": "No JSON here."}, follow_redirects=True).get_data(as_text=True)
    assert "No JSON block found" in page


def _accept_all(app, c, rid, positions):
    from models import AdvisorProposal
    with app.app_context():
        rows = {r.position: r.id for r in AdvisorProposal.query.filter_by(review_id=rid)}
    for pos in positions:
        c.post(f"/advisor/{rid}/proposals/{rows[pos]}/accept")


def test_what_if_then_apply_logs_each_change(env):
    app, db, c, ids = env
    save(c, ids)
    rid, _ = _start(c)
    c.post(f"/advisor/{rid}/import", data={"answer": _answer(_snapshot_id(app, rid), GOOD)})
    _accept_all(app, c, rid, [0, 1, 2])
    page = c.get(f"/advisor/{rid}").get_data(as_text=True)
    assert "What-if" in page and "Today's settings" in page and "Apply 3 accepted changes" in page
    assert "11% → <strong>13%</strong>" in page
    # Nothing was saved by the what-if.
    from models import AllocationGroup, GroupAccountPreference, SettingChange, Target
    with app.app_context():
        assert AllocationGroup.query.filter_by(portfolio_id=ids["p"]).one().target_percentage == 11
    r = c.post(f"/advisor/{rid}/apply", follow_redirects=True)
    assert "Applied 3 changes" in r.get_data(as_text=True)
    with app.app_context():
        assert AllocationGroup.query.filter_by(portfolio_id=ids["p"]).one().target_percentage == 13
        eq = Target.query.filter_by(portfolio_id=ids["p"], asset_class_id=ids["ac"]["Equity"]).one()
        assert eq.target_percentage == 87
        order = [p.security.ticker for p in GroupAccountPreference.query.filter_by(account_type="RRSP")
                 .order_by(GroupAccountPreference.rank) if p.group.portfolio_id == ids["p"]]
        assert order == ["ZAG", "BIV"]
        logged = SettingChange.query.filter_by(portfolio_id=ids["p"], source="advisor").all()
        assert {s.setting for s in logged} >= {"Group Bonds · target (%)", "Group Bonds · buying order · RRSP"}
        assert all(s.note.startswith("Strategy review ") for s in logged)
        assert any("More years covered." in s.note for s in logged)
        # The POST hook didn't log the same changes a second time as 'form'.
        assert not SettingChange.query.filter(SettingChange.portfolio_id == ids["p"], SettingChange.source == "form",
                                              SettingChange.setting == "Group Bonds · target (%)",
                                              SettingChange.new_value == "13").count()
    page = c.get(f"/advisor/{rid}").get_data(as_text=True)
    assert "Applied" in page and "Paste Claude" not in page


def test_targets_must_still_total_100(env):
    app, db, c, ids = env
    save(c, ids)
    rid, _ = _start(c)
    c.post(f"/advisor/{rid}/import", data={"answer": _answer(_snapshot_id(app, rid), GOOD)})
    _accept_all(app, c, rid, [0])                     # Bonds +2 without Equity −2
    page = c.get(f"/advisor/{rid}").get_data(as_text=True)
    assert "be applied together" in page and "102%" in page
    page = c.post(f"/advisor/{rid}/apply", follow_redirects=True).get_data(as_text=True)
    assert "Nothing was changed" in page
    from models import AllocationGroup
    with app.app_context():
        assert AllocationGroup.query.filter_by(portfolio_id=ids["p"]).one().target_percentage == 11


def test_household_snapshot_and_spouse_proposal(env):
    app, db, c, ids = env
    from models import Account, AssetClass, Holding, Portfolio, Security, Target
    with app.app_context():
        sp = Portfolio(user_id=ids["user"], name="Spouse", base_currency="CAD", taxable_sell_mode="never")
        db.session.add(sp); db.session.flush()
        a, b = AssetClass(portfolio_id=sp.id, name="Equity"), AssetClass(portfolio_id=sp.id, name="Bonds")
        db.session.add_all([a, b]); db.session.flush()
        db.session.add_all([Target(user_id=ids["user"], portfolio_id=sp.id, asset_class_id=a.id, target_percentage=60),
                            Target(user_id=ids["user"], portfolio_id=sp.id, asset_class_id=b.id, target_percentage=40)])
        s = Security(portfolio_id=sp.id, ticker="VEQT", asset_class_id=a.id, currency="CAD", last_price=40.0)
        db.session.add(s); db.session.flush()
        acc = Account(user_id=ids["user"], portfolio_id=sp.id, name="Her RRSP", account_type="RRSP", is_registered=True,
                      cash_balance=5_000)
        db.session.add(acc); db.session.flush()
        db.session.add(Holding(account_id=acc.id, security_id=s.id, quantity=1000, price=40.0))
        p = db.session.get(Portfolio, ids["p"])
        p.household_portfolio_id, sp.household_portfolio_id = sp.id, p.id
        db.session.commit()
        sp_id = sp.id
    rid, _ = _start(c)
    from models import AdvisorReview
    with app.app_context():
        snap = json.loads(db.session.get(AdvisorReview, rid).snapshot)
    assert [h["portfolio"] for h in snap["household"]] == ["Mine", "Spouse"]
    assert "Her RRSP" not in json.dumps(snap)
    props = [{"portfolio": "Spouse", "setting": "class_target", "class": "Equity", "value": 55, "reason": "a"},
             {"portfolio": "Spouse", "setting": "class_target", "class": "Bonds", "value": 45, "reason": "b"}]
    c.post(f"/advisor/{rid}/import", data={"answer": _answer(snap["snapshot_id"], props)})
    _accept_all(app, c, rid, [0, 1])
    assert "Applied 2 changes" in c.post(f"/advisor/{rid}/apply", follow_redirects=True).get_data(as_text=True)
    from models import SettingChange
    with app.app_context():
        got = {t.asset_class.name: t.target_percentage for t in Target.query.filter_by(portfolio_id=sp_id)}
        assert got == {"Equity": 55, "Bonds": 45}
        assert SettingChange.query.filter_by(portfolio_id=sp_id, source="advisor").count() == 2


def test_other_users_review_is_not_found(env):
    app, db, c, ids = env
    from models import AdvisorReview, Portfolio
    with app.app_context():
        other = Portfolio(user_id=ids["user"], name="Other", base_currency="CAD")
        db.session.add(other); db.session.flush()
        r = AdvisorReview(portfolio_id=other.id, snapshot_id="x", snapshot="{}")
        db.session.add(r); db.session.commit()
        rid = r.id
    assert c.get(f"/advisor/{rid}").status_code == 404
    assert c.post(f"/advisor/{rid}/apply").status_code == 404


def test_parse_variants():
    from services.advisor import parse
    data, memo, err = parse('Memo here.\n{"snapshot_id": "a", "proposals": []}')
    assert err is None and data["proposals"] == []
    assert parse("")[2] and parse("```json\n{bad}\n```")[2].startswith("The JSON block could not be read")
    data, memo, err = parse('Memo.\n```json\n{"proposals": [{"setting": "x"}]}\n```')
    assert memo == "Memo." and data["proposals"][0]["setting"] == "x"
    assert re.search("no \"proposals\" list", parse('```json\n{"a": 1}\n```')[2])


def test_advisor_is_behind_a_flag(_env):
    app, db, c, ids = _env                           # flag off, as for every new login
    assert c.get("/advisor").status_code == 404
    assert c.post("/advisor/new").status_code == 404
    assert "Strategy review" not in c.get("/dashboard").get_data(as_text=True)
    assert "Enable strategy advisor" in c.get("/settings").get_data(as_text=True)
    page = c.post("/settings/advisor", data={"advisor_enabled": "on"}, follow_redirects=True).get_data(as_text=True)
    assert "switched on" in page
    assert "Strategy review" in c.get("/dashboard").get_data(as_text=True)
    assert c.get("/advisor").status_code == 200
    c.post("/settings/advisor", data={})
    assert c.get("/advisor").status_code == 404
