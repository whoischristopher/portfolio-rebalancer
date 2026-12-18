"""Change log for settings: every POST that changes a setting is logged with its old and new
value, and a single value can be put back.

Run:  python -m pytest tests/ -q
"""
import pytest

pytest.importorskip("flask_sqlalchemy")
pytest.importorskip("flask_login")
pytest.importorskip("authlib")

from test_groups_app import env, form, save  # noqa: E402,F401  (env is a fixture)


def _changes(app, ids):
    from models import SettingChange
    with app.app_context():
        return [(c.setting, c.old_value, c.new_value, c.source)
                for c in SettingChange.query.filter_by(portfolio_id=ids["p"]).order_by(SettingChange.id)]


def test_settings_form_changes_are_logged_and_revertible(env):
    app, db, c, ids = env
    c.post("/settings/profile", data={"birth_year": "1962", "province": "ON", "tfsa_room": "7000"})
    log = _changes(app, ids)
    assert ("Birth year", "—", "1962", "form") in log
    assert any(s.startswith("Tax ") and s.endswith("TFSA room") and new == "$7,000" for s, _, new, _ in log)
    c.post("/settings/profile", data={"birth_year": "1963", "province": "ON", "tfsa_room": "7000"})
    assert _changes(app, ids)[-1] == ("Birth year", "1962", "1963", "form")
    # Saving the same values again logs nothing.
    n = len(_changes(app, ids))
    c.post("/settings/profile", data={"birth_year": "1963", "province": "ON", "tfsa_room": "7000"})
    assert len(_changes(app, ids)) == n

    from models import Portfolio, SettingChange
    with app.app_context():
        last = SettingChange.query.filter_by(portfolio_id=ids["p"], setting="Birth year").order_by(SettingChange.id.desc()).first()
        last_id = last.id
    r = c.post(f"/settings/changes/{last_id}/revert", follow_redirects=True)
    assert "Birth year is back to 1962." in r.get_data(as_text=True)
    with app.app_context():
        assert db.session.get(Portfolio, ids["p"]).birth_year == 1962
        assert db.session.get(SettingChange, last_id).reverted_at is not None
    assert _changes(app, ids)[-1] == ("Birth year", "1963", "1962", "revert")
    r = c.post(f"/settings/changes/{last_id}/revert", follow_redirects=True)
    assert "already reverted" in r.get_data(as_text=True)
    page = c.get("/settings").get_data(as_text=True)
    assert "Change history" in page and "reverted" in page


def test_group_and_buying_order_changes_are_logged(env):
    app, db, c, ids = env
    save(c, ids)                                     # creates the Bonds group with its buying orders
    log = _changes(app, ids)
    assert ("Group Bonds · target (%)", "—", "11", "form") in log
    assert any(s == "Group Bonds · buying order · RRSP" and new == "BIV, ZAG" for s, _, new, _ in log)
    assert any(s.startswith("Target · Bond-CA") and new == "—" for s, _, new, _ in log)   # class targets moved into the group
    # A list change can't be reverted from the log; a setting that didn't exist before can't either.
    from models import SettingChange
    with app.app_context():
        rows = SettingChange.query.filter_by(portfolio_id=ids["p"]).all()
        assert all(r.revert is None for r in rows if r.setting.startswith("Group Bonds"))   # new rows or lists


def test_another_portfolios_change_cannot_be_reverted(env):
    app, db, c, ids = env
    from models import Portfolio, SettingChange
    with app.app_context():
        other = Portfolio(user_id=ids["user"], name="Other", base_currency="CAD")
        db.session.add(other); db.session.flush()
        ch = SettingChange(portfolio_id=other.id, setting="Birth year", old_value="1950", new_value="1951",
                           revert='{"model": "Portfolio", "id": %d, "field": "birth_year", "value": 1950}' % other.id)
        db.session.add(ch); db.session.commit()
        ch_id = ch.id
    r = c.post(f"/settings/changes/{ch_id}/revert", follow_redirects=True)
    assert "be found" in r.get_data(as_text=True)
