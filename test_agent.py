"""End-to-end checks of the chat agent's tools and the outreach engine on a throwaway Postgres. No Unipile, no model, no real sends.
Run:  TEST_DB_URL=postgresql://postgres@127.0.0.1:5432/gtmtest pytest test_agent.py      (the gtm schema in that DB is DROPPED)"""
import datetime as dt
import os
from types import SimpleNamespace as NS

import pytest

URL = os.environ.get("TEST_DB_URL", "")
if not any(h in URL for h in ("127.0.0.1", "localhost")):
    pytest.skip("needs TEST_DB_URL pointing at a local throwaway database", allow_module_level=True)
os.environ["SUPABASE_DB_URL"] = URL
os.environ.setdefault("GOOGLE_VERTEX_PROJECT", "test")
os.environ["SECRET_KEY"] = "test"
os.environ.pop("NOTIFY_EMAIL", None)

import db  # noqa: E402

assert os.environ["SUPABASE_DB_URL"] == URL, "a .env file overrode the test database"
import agent  # noqa: E402
import control  # noqa: E402
import mailbox  # noqa: E402
import outreach  # noqa: E402
import tools  # noqa: E402
import unipile  # noqa: E402

CAIRO = {"tz": "Africa/Cairo", "days": [0, 1, 2, 3, 4, 5, 6], "start": "00:00", "end": "23:59"}


@pytest.fixture(autouse=True)
def world(monkeypatch):
    """Fresh schema, two companies, a fake Unipile and a fake prospect model."""
    db.q("drop schema if exists gtm cascade; drop schema if exists cards cascade")
    db._columns.cache = db._enums.cache = None
    db.migrate()
    outreach._health.clear(), agent.RUNNING.clear(), agent.STOP.clear()
    w = NS(sent=[], inbox=[], accounts=[{"id": "M", "provider": "google", "name": "me@x.io", "status": "running"}], down=None, decisions=0, during=None,
           send_error=None, decide={"action": "email", "subject": "hello", "text": "hi there"})
    u = db.q("insert into gtm.users (email, pw_hash) values ('a@x.io','x') returning id")[0]["id"]
    db.q("insert into gtm.unipile_keys (user_id, key_enc) values (%s,%s)", (u, unipile.encrypt("k")))
    w.tid, w.other = (str(db.q("insert into gtm.tenants (name, owner_id, unipile_email_account) values (%s,%s,'M') returning id", (n, o))[0]["id"])
                      for n, o in (("mine", u), ("theirs", None)))
    db.current_tenant.set(w.tid)

    def call(method, path, key=None, **kw):
        if w.down:
            raise RuntimeError(w.down)
        if path == "/accounts":
            return {"data": w.accounts}
        if path.endswith("/emails/send"):
            if w.send_error:
                raise w.send_error
            w.sent.append(kw["json"])
            rid = kw["json"].get("reply_to_provider_id")
            if rid and (path.split("/")[1], rid) not in w.mail:  # what Gmail really does
                w.sent.pop()
                raise RuntimeError('unipile POST -> 404: {"type":"provider/resource_not_found"}')
            w.ids += 1
            w.mail.add((path.split("/")[1], f"e{w.ids}"))
            return {"id": f"e{w.ids}"}
        if path.endswith("/emails"):
            return {"data": [e for e in w.inbox if e["from"] == kw["params"]["from"]]}
        if "/emails/" in path:
            w.lookups += 1
            if (path.split("/")[1], path.split("/")[-1]) in w.mail:
                return {}
            raise RuntimeError(w.lookup_error or 'unipile GET -> 404: {"type":"provider/resource_not_found"}')
        raise AssertionError(path)

    def decide(p, reason, text, can, notes):
        w.decisions += 1
        if w.during:
            w.during(p)
        return {"reasoning": "r", "status": "active", "next_check_in_hours": 72, "plan": "p", "flag_level": "none", **w.decide}
    for cached in ("running", "listed"):
        if hasattr(getattr(unipile, cached, None), "cache_clear"):
            getattr(unipile, cached).cache_clear()
    w.mail, w.lookups, w.lookup_error, w.ids = set(), 0, None, 0  # (account, message id) that exist
    w.llm = {"violations": [], "gaps": []}  # what the reviewer and the enforcement check answer
    w.asked = []

    def llm(system, prompt, schema):
        w.asked.append(prompt)
        return {k: (v(prompt) if callable(v) else v) for k, v in w.llm.items()}
    monkeypatch.setattr(outreach, "_llm", llm)
    monkeypatch.setattr(unipile, "call", call)
    # a warmed-up mailbox on a healthy domain, and addresses that exist, unless a test says otherwise
    w.addr, w.checked, w.dns = {}, [], {"spf": True, "dmarc": True, "dkim": True, "blocklisted": None}

    def check_address(email):
        w.checked.append(email)
        got = w.addr.get(email, w.addr.get("*", ("ok", "valid")))
        if isinstance(got, Exception):
            raise got
        return got
    monkeypatch.setattr(mailbox, "check_address", check_address)
    monkeypatch.setattr(mailbox, "check_domain", lambda d, p: {"domain": d, "at": outreach._now().isoformat(), **w.dns})
    w.ramp = mailbox.ramp_cap
    monkeypatch.setattr(mailbox, "ramp_cap", lambda days: 500)
    monkeypatch.setitem(outreach.CAPS, "email", 500)
    monkeypatch.setattr(outreach, "_decide", decide)
    monkeypatch.setattr(outreach, "research", lambda p: outreach._set(p["id"], research={}))
    for mod in (control, agent):
        monkeypatch.setattr(mod, "threading", NS(Thread=lambda target, daemon: NS(start=lambda: None)))  # tests tick by hand
    return w


def add(tid, n=1, **kw):
    kw = {"status": "active", "paused": False, "research": {}, "objective": "o", **kw}
    ids = []
    for i in range(n):
        p = db.q("insert into gtm.prospects (tenant_id, name, company, email, objective, next_action_at) values (%s,%s,'Co',%s,'o',now()) returning id",
                 (tid, f"P{i}", f"p{i}-{os.urandom(3).hex()}@co.eg"))[0]["id"]
        outreach._set(p, **kw)
        ids.append(p)
    return ids


def touch(pid, channel="email", direction="out", body="b", days=0.0):
    p = outreach._get(pid)
    outreach._touch(p, channel, direction, body, at=outreach._now() - dt.timedelta(days=days))


def one(pid):
    return outreach._get(pid)


# ---------------------------------------------------------------- the failures that started this

def test_start_everyone_means_everyone(world):
    add(world.tid, 280, status="new", paused=True, research=None)
    r = control.act(world.tid, "start", "all")
    assert (r["matched"], r["changed"]) == (280, 280)
    assert r["campaign_now"]["prospects"]["total"] == 280 and r["campaign_now"]["prospects"]["being_worked"] == 280
    assert control.act(world.tid, "start", "all")["skipped"] == {"already started": 280}


def test_snapshot_tells_the_truth(world):
    ids = add(world.tid, 10)
    for i in ids:
        touch(i, days=1)
    touch(ids[0], "event", "event", "Email bounced (x@y.z)"), touch(ids[1], direction="in")
    s = control.snapshot(world.tid)
    assert (s["prospects"]["total"], s["sent"]["emails_total"], s["prospects"]["bounced"], s["prospects"]["replied"]) == (10, 10, 1, 1)
    assert s["blockers"] == [] and s["sending_now"]
    world.down = 'unipile GET /accounts -> 403: {"type":"api/inactive_subscription"}'
    outreach._health.clear()
    s = control.snapshot(world.tid)
    assert not s["sending_now"] and "subscription is inactive" in s["blockers"][0]


def test_query_says_when_incomplete(world):
    add(world.tid, 250)
    r = control.query(world.tid, "select name, email from prospects")
    assert r["total_rows"] == 250 and r["rows_shown"] == 200 and "INCOMPLETE" in r
    assert "INCOMPLETE" not in control.query(world.tid, "select count(*) n from prospects")
    r = control.query(world.tid, "select rpad('x', 9000, 'x') t from prospects limit 9")
    assert r["rows_shown"] < 9 and "INCOMPLETE" in r and "cut" in r["note"]


# ---------------------------------------------------------------- sandbox

def test_sql_never_reaches_another_company(world):
    add(world.other, 3), add(world.tid, 1)
    assert control.query(world.tid, "select count(*) n from prospects")["rows"] == [{"n": 1}]
    for bad in ["select * from gtm.tenants", "select * from gtm/**/.tenants", "select * from tenants", "select * from users", "select 1; select 2",
                f"select set_config('cards.key','{world.other}',true), count(*) from prospects", "update prospects set name='x'",
                "with x as (delete from prospects returning 1) select * from x", "select pg_sleep(9)"]:
        assert "error" in tools.call("query", {"sql": bad}), bad
    # even knowing the other company's id, the key is what counts
    key = db.q("select card_key from gtm.tenants where id=%s", (world.other,))[0]["card_key"]
    assert str(key) != world.other
    for bad in ["true) or exists (select 1 from gtm.users", "1=1; delete from prospects", ""]:
        with pytest.raises(Exception):
            control.act(world.tid, "pause", bad)
    assert control.act(world.tid, "pause", "true or true")["matched"] == 1  # still only our own


def test_untrusted_card_must_be_one_value(world):
    ok = {"table": "dashboard_cards", "op": "insert", "rows": [{"title": "t", "sql": "select count(*) from prospects", "explanation": "e"}]}
    assert '"current_value": 0' in tools.call("save", ok)
    ok["rows"][0]["sql"] = "select direction, count(*) from touches group by 1"
    assert "ONE value" in tools.call("save", ok)
    assert "error" in tools.call("save", {"table": "prospects", "op": "update", "id": "x", "values": {"status": "active"}})
    assert "error" in tools.call("save", {"table": "assets", "op": "update", "id": "x", "values": {"score": 100}})


# ---------------------------------------------------------------- actions

def test_bulk_skips_are_explained_and_dnc_needs_consent(world):
    a, b, c = add(world.tid, 3)
    outreach._set(a, status="do_not_contact"), outreach._set(b, paused=True)
    r = control.act(world.tid, "reschedule", "all", "2030-01-01T10:00")
    assert r["changed"] == 1 and r["skipped"] == {"do not contact (permanent)": 1, "paused": 1}
    r = control.act(world.tid, "set_status", "all", "do_not_contact")
    assert r["changed"] == 0 and "NOT_DONE" in r and one(c)["status"] == "active"
    assert control.act(world.tid, "set_status", "all", "do_not_contact", confirmed=True)["changed"] == 2
    assert control.act(world.tid, "clear_flag", "all")["skipped"] == {"no flag": 3}
    assert db.q("select count(*) n from gtm.audit_log")[0]["n"] == 2


def test_instruct_one_reports_what_was_sent(world):
    p, = add(world.tid)
    r = control.act(world.tid, "instruct", f"id = '{p}'", "say hi")
    assert "sent email: hi there" in r["results"]["P0"] and len(world.sent) == 1


def test_settings_are_all_or_nothing(world):
    with pytest.raises(Exception):
        control.settings(world.tid, paused=True, email_account="nobody@x.io")
    with pytest.raises(ValueError):
        control.settings(world.tid, paused=True, limits={"email": 9999})
    assert not control.snapshot(world.tid)["blockers"]
    r = control.settings(world.tid, sending_hours={"tz": "Africa/Cairo", "days": ["Sun", "Mon"], "start": "09:00", "end": "17:00"},
                         limits={"email": 50}, edit_instructions={"old_text": "", "new_text": "be brief"}, email_account="ME@x.io")
    assert "Mon Sun 09:00-17:00 Africa/Cairo" == r["campaign_now"]["limits"]["sending_hours"] and r["campaign_now"]["limits"]["per_day"]["email"] == 50
    assert outreach._instructions(world.tid) == "be brief"


# ---------------------------------------------------------------- engine

def test_dead_mailbox_costs_no_model_calls_and_keeps_flags(world):
    p, = add(world.tid, flag_level="info", flag_reason="mine")
    world.down = "inactive_subscription"
    assert outreach.tick()["blocked"] == 1
    assert world.decisions == 0 and one(p)["flag_reason"] == "mine"
    assert "inactive" in db.q("select send_blocked b from gtm.tenants where id=%s", (world.tid,))[0]["b"]
    world.down = None
    outreach.tick()
    assert len(world.sent) == 1 and db.q("select send_blocked b from gtm.tenants where id=%s", (world.tid,))[0]["b"] is None


def test_checks_for_replies_before_following_up(world):
    p, = add(world.tid)
    touch(p, days=4)
    world.inbox = [{"id": "r1", "from": one(p)["email"], "subject": "Re", "body_plain": "not interested", "date": outreach._now().isoformat()}]
    seen = []
    world.during = lambda x: seen.append(x["reply_pending_at"])
    outreach.step(p, "scheduled")
    assert seen and seen[0] is not None  # the model saw the reply, instead of following up over it
    q, = add(world.tid)
    touch(q, days=4)
    real, unipile.emails_from = unipile.emails_from, lambda *a: (_ for _ in ()).throw(RuntimeError("inbox down"))
    try:
        n = len(world.sent)
        assert "couldn't check for replies" in outreach.step(q, "scheduled") and len(world.sent) == n and one(q)["sync_error"]
    finally:
        unipile.emails_from = real


def test_user_change_during_writing_wins(world):
    for change in ({"status": "do_not_contact"}, {"paused": True}):
        p, = add(world.tid)
        world.during = lambda x: outreach._set(x["id"], **change)
        assert outreach.step(p, "x").startswith("stopped") and world.sent == []
        assert all(one(p)[k] == v for k, v in change.items())


def test_sending_hours_hold_everyone_but_replies(world):
    now = dt.datetime.now(dt.timezone.utc)
    shut = {"tz": "UTC", "days": [(now.weekday() + 3) % 7], "start": "09:00", "end": "17:00"}
    db.q("update gtm.tenants set send_window=%s where id=%s", (outreach.Jsonb(shut), world.tid))
    p, r = add(world.tid, 2)
    outreach._set(r, reply_pending_at=now)
    outreach.tick()
    assert [m["to"][0]["email"] for m in world.sent] == [one(r)["email"]]
    assert "outside sending hours" in outreach.step(p, "x") and one(p)["next_action_at"] > now + dt.timedelta(days=1)


def test_pace_spreads_the_day():
    w = {"tz": "UTC", "days": list(range(7)), "start": "09:00", "end": "17:00"}
    at = dt.datetime(2026, 12, 28, 9, tzinfo=dt.timezone.utc)
    real = outreach.limits, outreach._used, outreach.mailbox_state
    outreach.limits, outreach._used = (lambda t: {"per_day": {"email": 200}}), (lambda t, w: {"email": 0})
    outreach.mailbox_state = lambda t, w: None
    try:
        assert outreach.pace("t", w, at) == 10 and outreach.pace("t", None, at) == 10  # 200 a day needs 13 per run: capped
        outreach.limits = lambda t: {"per_day": {"email": 40}}
        assert outreach.pace("t", w, at) == 3 and outreach.pace("t", w, at + dt.timedelta(hours=7, minutes=50)) == 10
        outreach.mailbox_state = lambda t, w: {"left": 5}
        assert outreach.pace("t", w, at) == outreach.pace("t", None, at) == 1  # a new mailbox never sends its 5 in one burst
    finally:
        outreach.limits, outreach._used, outreach.mailbox_state = real


def test_new_subject_starts_a_new_thread(world):
    p, = add(world.tid)
    db.q("update gtm.tenants set outreach_limits='{\"min_gap_hours\": 0}'")
    outreach.step(p, "1")
    world.decide = {"action": "email", "subject": "ignored", "text": "two"}
    outreach.step(p, "2")
    world.decide = {"action": "email", "subject": "fresh", "text": "three", "new_thread": True}
    outreach.step(p, "3")
    assert [m["subject"] for m in world.sent] == ["hello", "Re: hello", "fresh"]
    assert "reply_to_provider_id" in world.sent[1] and "reply_to_provider_id" not in world.sent[2]


def test_unconfirmed_send_is_never_repeated(world):
    p, = add(world.tid)
    world.send_error = outreach.httpx.ReadTimeout("x")
    assert "may or may not" in outreach.step(p, "x")
    world.send_error = None
    outreach._set(p, next_action_at=outreach._now(), last_synced_at=outreach._now())
    outreach.step(p, "again")
    assert world.sent == []  # recorded as a touch, so the minimum gap holds


def test_bounce_is_not_an_opt_out(world):
    p, = add(world.tid)
    addr = one(p)["email"]
    outreach.on_webhook({"type": "email.new.bounce", "to": addr}, tenant=world.tid)
    assert (one(p)["status"], one(p)["email"], one(p)["next_action_at"]) == ("bounced", addr, None)
    assert outreach.step(p, "x") == "not worked: bounced"
    r = control.act(world.tid, "set_email", f"id='{p}'", "new@co.eg")
    assert "sent email" in r["results"]["P0"] and world.sent[0]["to"][0]["email"] == "new@co.eg"


def test_migration_from_the_live_schema(world):
    """Old constraint, bounces filed as do_not_contact: reclassified once; a later do_not_contact stays."""
    a, b, c = add(world.tid, 3)
    touch(a, "event", "event", "Email bounced (a@co.eg)"), touch(b, "event", "event", "Email bounced (b@co.eg)"), touch(b, direction="in")
    for p in (a, b, c):
        outreach._set(p, status="do_not_contact")
    outreach._set(a, email=None), outreach._set(b, email=None)
    db.q("alter table gtm.prospects drop constraint prospects_status_check")
    db.q("alter table gtm.prospects add constraint prospects_status_check check (status in ('new','active','engaged','meeting','not_interested','do_not_contact','completed','error'))")
    db.migrate()
    assert [one(p)["status"] for p in (a, b, c)] == ["bounced", "do_not_contact", "do_not_contact"] and one(a)["email"] == "a@co.eg"
    outreach._set(a, status="do_not_contact"), db.migrate()
    assert one(a)["status"] == "do_not_contact"


# ---------------------------------------------------------------- the client's own rules

LEFT = "p.research->'person'->>'at_listed_company'='no'"
SAME = ("exists (select 1 from prospects q where q.id<p.id and q.status<>'bounced' and coalesce(q.research->'person'->>'at_listed_company','')<>'no' "
        "and q.research->'person'->>'source'=p.research->'person'->>'source')")
BOUNCES = ("select count(*) filter (where status='bounced') > 0.05*count(*) and count(*)>=20 from prospects p "
           "where exists (select 1 from touches t where t.prospect_id=p.id and t.direction='out')")


def test_hold_rule_blocks_until_it_no_longer_applies(world):
    gone, stays = add(world.tid, 2)
    outreach._set(gone, research={"person": {"at_listed_company": "no"}})
    r = control.rule(world.tid, "set", "Left the company", "hold", LEFT)
    assert r["holds_now"] == 1 and r["campaign_now"]["rules"] == [{"kind": "hold", "name": "Left the company", "holding": 1}]
    assert r["campaign_now"]["prospects"]["due_now"] == 1
    outreach.tick()
    assert [m["to"][0]["email"] for m in world.sent] == [one(stays)["email"]] and world.decisions == 1
    assert "held by the rule" in outreach.step(gone, "forced")  # not even when asked directly
    outreach._set(gone, reply_pending_at=outreach._now())
    outreach.step(gone, "reply")
    assert len(world.sent) == 2  # people who write to us are answered
    outreach._set(gone, reply_pending_at=None, research={"person": {"at_listed_company": "yes"}})
    assert outreach.held(world.tid) == {}


def test_hold_rule_applies_to_what_research_just_found(world, monkeypatch):
    p, = add(world.tid, status="new", research=None)
    monkeypatch.setattr(outreach, "research", lambda x: outreach._set(x["id"], research={"person": {"at_listed_company": "no"}}))
    control.rule(world.tid, "set", "left", "hold", LEFT)
    outreach.tick()
    assert world.sent == [] and world.decisions == 0 and one(p)["research"]


def test_same_person_twice_gets_one_sequence(world):
    ids = add(world.tid, 3, research={"person": {"source": "https://linkedin.com/in/x"}})
    control.rule(world.tid, "set", "one row per person", "hold", SAME)
    outreach.tick()
    assert len(world.sent) == 1 and len(outreach.held(world.tid)) == 2 and min(ids) not in outreach.held(world.tid)


def test_duplicate_with_a_dead_first_address_is_still_contacted(world):
    a, b = sorted(add(world.tid, 2, research={"person": {"source": "https://linkedin.com/in/x"}}))
    control.rule(world.tid, "set", "one row per person", "hold", SAME)
    assert list(outreach.held(world.tid)) == [b]
    outreach._set(a, status="bounced")
    assert outreach.held(world.tid) == {}
    control.rule(world.tid, "set", "all", "hold", "p.id is not null")
    assert next(r["holding"] for r in control.snapshot(world.tid)["rules"] if r["name"] == "all") == 1  # the bounced one isn't waiting


def test_stop_rule_pauses_alerts_and_respects_a_resume(world):
    ids = add(world.tid, 21, next_action_at=outreach._now() + dt.timedelta(days=9))
    for i in ids:
        touch(i, days=5)
    control.rule(world.tid, "set", "bounces over 5%", "stop", BOUNCES)
    due, = add(world.tid)
    for i in ids[:2]:
        outreach._set(i, status="bounced")
    outreach.tick()
    s = control.snapshot(world.tid)
    assert any("bounces over 5%" in b for b in s["blockers"]) and not s["sending_now"]
    assert [m["to"][0]["email"] for m in world.sent] == ["a@x.io"]  # nobody was written to, only the owner was told
    control.settings(world.tid, paused=False, actor="user")
    outreach.tick()
    assert one(due)["email"] in [m["to"][0]["email"] for m in world.sent]  # resumed on purpose: not paused again at once
    for i in ids[:2]:
        outreach._set(i, status="active")
    outreach.tick()
    assert db.q("select fired_at f from gtm.outreach_rules")[0]["f"] is None  # armed again


def test_message_rule_redrafts_once_then_refuses(world):
    p, q = add(world.tid, 2)
    control.rule(world.tid, "set", "approved numbers", "message", "Never claim more than 30%")
    world.llm["violations"] = lambda prompt: [{"rule": "approved numbers", "why": "says 50%"}] if "50%" in prompt.split("ABOUT TO BE SENT")[-1] else []
    drafts = iter([{"action": "email", "subject": "s", "text": "50% off"}, {"action": "email", "subject": "s", "text": "up to 30%"}])
    real = outreach._decide
    outreach._decide = lambda *a: {**real(*a), **next(drafts)}
    outreach.step(p, "x")
    assert [m["plain_text"] for m in world.sent] == ["up to 30%"]
    outreach._decide = lambda *a: {**real(*a), "text": "50% off"}
    assert "broke the client's rules" in outreach.step(q, "x")
    assert "50% off" not in [m["plain_text"] for m in world.sent] and one(q)["flag_level"] == "action"
    outreach._decide = lambda *a: {**real(*a), "text": "fine now"}
    outreach.step(q, "x")
    assert one(q)["flag_level"] is None  # solved: the flag goes away


def test_one_bad_rule_alerts_once_not_per_person(world):
    ids = add(world.tid, 3)
    control.rule(world.tid, "set", "strict", "message", "x")
    world.llm["violations"] = [{"rule": "strict", "why": "y"}]
    for i in ids:
        outreach.step(i, "x")
    assert len(world.sent) == 1 and all(one(i)["flag_level"] == "action" for i in ids)


def test_reviewer_does_not_see_the_re_prefix(world):
    p, = _emailed(world)
    control.rule(world.tid, "set", "threads", "message", "1 and 2 share a subject")
    world.asked.clear()
    outreach.step(p, "x")
    shown = world.asked[-1].split("ABOUT TO BE SENT")[-1]
    assert '"subject": "first"' in shown and "same thread" in shown and world.sent[0]["subject"] == "Re: first"


def test_a_broken_rule_stops_sending_instead_of_being_skipped(world):
    for kind, bad in [("hold", "no_such_column = 1"), ("hold", "1=1); delete from prospects; --"), ("stop", "select 5"), ("stop", "select 'yes'"), ("nope", "x")]:
        with pytest.raises(Exception):
            control.rule(world.tid, "set", "r", kind, bad)
    assert outreach.rules(world.tid) == []
    p, r = add(world.tid, 2)
    outreach._set(r, reply_pending_at=outreach._now())
    db.q("insert into gtm.outreach_rules (tenant_id, kind, name, rule) values (%s,'hold','old','gone_column = 1')", (world.tid,))
    outreach.tick()
    assert one(p)["email"] not in [m["to"][0]["email"] for m in world.sent] and one(r)["email"] in [m["to"][0]["email"] for m in world.sent]
    assert "can't be checked" in " ".join(control.snapshot(world.tid)["blockers"]) and "can't be checked" in outreach.step(p, "x")


def test_rules_stay_inside_their_company(world):
    add(world.other, 2)
    control.rule(world.tid, "set", "everyone", "hold", "true or true")
    assert outreach.held(world.other) == {} and outreach.held(world.tid) == {}
    assert "error" in tools.call("save", {"table": "outreach_rules", "op": "insert", "rows": [{"kind": "hold", "name": "x", "rule": "true"}]})
    assert '"n": 1' in tools.call("query", {"sql": "select count(*) n from outreach_rules"})


def test_pitches_are_split_evenly_and_reported(world):
    for n in ("ROI", "Speed"):
        control.rule(world.tid, "set", n, "variant", f"lead with {n}")
    ids = add(world.tid, 6)
    outreach.tick()
    touch(ids[0], direction="in")
    got = {r["name"]: r for r in control.snapshot(world.tid)["rules"]}
    assert (got["ROI"]["people"], got["Speed"]["people"]) == (3, 3) and got["ROI"]["replied"] + got["Speed"]["replied"] == 1
    assert "lead with" in outreach._client_rules_prompt(one(ids[0]))
    old, = add(world.tid)
    touch(old, days=9)
    outreach.step(old, "x")
    assert one(old)["variant_id"] is None  # already in a conversation: not part of the test


def test_gap_is_enforced_without_asking_the_model(world):
    control.settings(world.tid, limits={"min_gap_hours": 72, "max_unanswered": 4})
    p, = add(world.tid)
    world.decide = {"action": "email", "subject": "s", "text": "t", "next_check_in_hours": 1}
    outreach.step(p, "x")
    assert one(p)["next_action_at"] > outreach._now() + dt.timedelta(hours=71)  # the model asked for 1 hour
    n = world.decisions
    assert outreach.step(p, "manager says now").startswith("waiting until") and world.decisions == n and len(world.sent) == 1
    q, = add(world.tid)
    touch(q, "linkedin_invite", days=0.1)
    outreach.step(q, "they accepted")
    assert len(world.sent) == 2  # a connection request is not a message


def test_daily_cap_waits_for_tomorrow_without_the_model(world):
    control.settings(world.tid, limits={"email": 1})
    a, b = add(world.tid, 2)
    outreach.step(a, "x"), outreach.step(b, "x")
    assert len(world.sent) == 1 and world.decisions == 1 and one(b)["next_action_at"] > outreach._now()


def test_written_requirements_that_nothing_enforces_are_reported(world):
    world.llm["gaps"] = lambda prompt: [] if "72" in prompt else [{"requirement": "3-4 days apart", "problem": "contradicts", "fix": "limits.min_gap_hours 72"}]
    r = control.settings(world.tid, instructions="Max 4 emails, 3-4 days apart")
    assert r["not_enforced"][0]["requirement"] == "3-4 days apart" and any("3-4 days" in x for x in r["campaign_now"]["warnings"])
    r = control.settings(world.tid, limits={"min_gap_hours": 72})
    assert r["not_enforced"] == [] and not any("not enforced" in x for x in r["campaign_now"]["warnings"])


def test_older_campaign_is_checked_on_resume(world):
    db.q("update gtm.tenants set outreach_instructions='3 days apart', outreach_paused=true, rule_gaps=null where id=%s", (world.tid,))
    assert "not checked yet" in control.snapshot(world.tid)["not_enforced"]
    world.llm["gaps"] = [{"requirement": "3 days apart", "problem": "not_enforced", "fix": "limits.min_gap_hours 72"}]
    assert control.settings(world.tid, paused=False)["not_enforced"][0]["requirement"] == "3 days apart"


def test_prompt_follows_the_settings(world):
    p = outreach._rules_text(world.tid)
    assert "follow up the next day" in p["pace"] and "if your manager's instructions name hours" in p["timing"]
    control.settings(world.tid, limits={"min_gap_hours": 72}, sending_hours={"tz": "Africa/Cairo", "days": ["Sun"], "start": "09:00", "end": "17:00"})
    p = outreach._rules_text(world.tid)
    assert "next day" not in p["pace"] and "72h" in p["pace"] and "Sun 09:00-17:00" in p["timing"]
    text = outreach.SYSTEM.format(sender="s", company="c", **p)
    assert "24/7" not in text and "never hold a message back" not in text and "next day" not in text


def test_research_again_sends_nothing_and_works_while_paused(world, monkeypatch):
    monkeypatch.setattr(outreach, "research", lambda x: outreach._set(x["id"], research={"v": 2}))
    a, b = add(world.tid, 2, research={"v": 1}, paused=True)
    control.settings(world.tid, paused=True)
    assert control.act(world.tid, "research", "all")["changed"] == 2
    outreach.tick()
    assert [one(i)["research"] for i in (a, b)] == [{"v": 2}] * 2 and world.sent == [] and one(a)["research_requested_at"] is None

    def bad(x):
        raise RuntimeError("boom")
    monkeypatch.setattr(outreach, "research", bad)
    control.act(world.tid, "research", "all"), outreach.tick()
    assert one(a)["research"] == {"v": 2} and one(a)["research_requested_at"] is None and "boom" in one(a)["flag_reason"]


def test_alerts_reach_the_owner_once_and_never_leak_the_webhook(world, monkeypatch):
    posts = []
    monkeypatch.setattr(outreach.httpx, "post", lambda url, json, timeout: posts.append((url, json["text"])) or NS(raise_for_status=lambda: None))
    for bad in ("http://169.254.169.254/x", "https://evil.com/hooks.slack.com/", "https://hooks.slack.com.evil.com/x"):
        with pytest.raises(ValueError):
            control.settings(world.tid, alert_webhook=bad)
    hook = "https://hooks.slack.com/services/T/B/SECRET"
    r = control.settings(world.tid, alert_webhook=hook)
    assert r["test_alert"] == "sent to the webhook" and posts[0][0] == hook
    assert "SECRET" not in str(r) and "SECRET" not in str(db.q("select * from gtm.audit_log")) + str(db.q("select * from gtm.tenants"))
    add(world.tid)
    world.down = "inactive_subscription"
    outreach._health.clear(), outreach.tick(), outreach.tick()
    assert len(posts) == 2 and "subscription is inactive" in posts[1][1]


def test_finished_sequences_do_not_flood_the_owner(world):
    a, b = add(world.tid, 2)
    world.decide = {"action": "none", "status": "completed", "flag_level": "done", "flag_reason": "no answer"}
    outreach.step(a, "x")
    assert world.sent == [] and one(a)["status"] == "completed" and one(a)["flag_reason"]
    world.decide = {"action": "none", "status": "meeting", "flag_level": "done", "flag_reason": "booked"}
    outreach.step(b, "x")
    assert len(world.sent) == 1


def _emailed(world, n=1):
    """People who already got an email from the mailbox in use, long enough ago for the next one."""
    ids = add(world.tid, n)
    world.decide = {"action": "email", "subject": "first", "text": "t"}
    for i in ids:
        outreach.step(i, "x")
    db.q("update gtm.touches set created_at = created_at - interval '9 days'")
    world.sent.clear()
    return ids


def _switch(world, new="NEWBOX"):
    world.accounts = [*world.accounts, {"id": new, "provider": "google", "status": "running", "name": "new"}]
    unipile.listed.cache_clear(), outreach._health.clear()
    control.settings(world.tid, email_account=new)


def test_same_mailbox_keeps_the_thread_without_extra_calls(world):
    p, = _emailed(world)
    outreach.step(p, "x")
    assert world.sent[0]["subject"] == "Re: first" and world.sent[0]["reply_to_provider_id"] and world.lookups == 0


def test_same_subject_always_means_the_same_thread(world):
    p, q = _emailed(world, 2)
    world.decide = {"action": "email", "subject": "re: First ", "text": "t", "new_thread": True}
    outreach.step(p, "x")
    assert world.sent[0]["subject"] == "Re: first" and world.sent[0]["reply_to_provider_id"]
    world.decide = {"action": "email", "subject": "other", "text": "t", "new_thread": True}
    outreach.step(q, "x")
    assert world.sent[1]["subject"] == "other" and "reply_to_provider_id" not in world.sent[1]


def test_new_mailbox_starts_a_new_thread_once(world):
    p, q = _emailed(world, 2)
    _switch(world)
    world.decide = {"action": "email", "subject": "Re: second", "text": "t"}
    outreach.step(p, "x")
    assert world.sent[0]["subject"] == "second" and "reply_to_provider_id" not in world.sent[0]  # no fake Re:
    assert "different mailbox" in outreach._timeline(one(p))[0] and one(p)["thread_account"] == "NEWBOX"
    db.q("update gtm.touches set created_at = created_at - interval '9 days'")
    outreach.step(p, "x")
    assert world.sent[1]["subject"] == "Re: second" and world.sent[1]["reply_to_provider_id"] and world.lookups == 1  # threads work again
    assert len(outreach._unanswered(outreach._timeline(one(p))[1])) == 3  # emails from the old mailbox still count
    outreach._set(q, next_action_at=outreach._now())
    outreach.tick()
    assert one(q)["email"] in [m["to"][0]["email"] for m in world.sent]


def test_reconnected_same_mailbox_keeps_the_thread(world):
    p, = _emailed(world)
    world.mail |= {("NEWBOX", i) for _, i in world.mail}  # same Gmail under a new account id
    _switch(world)
    outreach.step(p, "x")
    assert world.sent[0]["subject"] == "Re: first" and one(p)["thread_account"] == "NEWBOX"


def test_unsure_about_the_thread_never_drops_it(world):
    p, = _emailed(world)
    _switch(world)
    world.lookup_error = "unipile GET -> 500: oops"
    outreach.step(p, "x")
    assert world.sent == [] and one(p)["last_email_id"] and one(p)["email_subject"] == "first"


def test_threads_from_before_this_column_are_checked(world):
    p, = _emailed(world)
    outreach._set(p, thread_account=None)
    outreach.step(p, "x")
    assert world.sent[0]["subject"] == "Re: first" and world.lookups == 1


def test_failing_for_everyone_stops_the_round_and_alerts(world):
    add(world.tid, 8)
    world.send_error = RuntimeError("403 nope")
    outreach.tick()
    assert world.decisions == 3
    assert db.q("select detail->>'key' k from gtm.audit_log where action='alert'")[0]["k"] == "errors"


def test_two_jobs_is_not_leaving_and_titles_stay_with_their_company(monkeypatch, world):
    monkeypatch.undo()
    p, = add(world.tid, research=None)
    monkeypatch.setattr(outreach, "health", lambda t: {"linkedin": "no account picked"})
    monkeypatch.setattr(tools, "web_search", lambda *a, **k: [{"url": "u"}])
    ident = {"person": {"candidate": 0, "title_at_listed_company": "Founder", "current_title": "Sales Manager", "current_company": "Other", "at_listed_company": "yes"},
             "company": {"name": "Co", "domain": None, "location": None, "news_query": "q"}, "evidence": "e"}
    monkeypatch.setattr(outreach, "_llm", lambda s, pr, sch: ident if "person" in sch["properties"] else {"news": []})
    outreach.research(one(p))
    assert one(p)["title"] == "Founder"
    outreach._set(p, title="Sales Manager")  # the wrong title the old code stored
    outreach.research(one(p))
    assert one(p)["title"] == "Founder"
    outreach._set(p, title="CEO", data={"Title": "CEO"})
    outreach.research(one(p))
    assert one(p)["title"] == "CEO"  # what the client uploaded wins
    assert "NOT\n  evidence that they left" in outreach.IDENTIFY


# ---------------------------------------------------------------- the chat loop

def reply(text=None, calls=(), finish="STOP"):
    return NS(text=text, function_calls=[NS(name=n, args=a) for n, a in calls], candidates=[NS(content=agent.types.Content(role="model", parts=[]), finish_reason=NS(name=finish))])


def script(monkeypatch, *steps):
    seen, it = [], iter(steps)

    def gen(model, contents, config):
        seen.append(config.system_instruction)
        x = next(it)
        if isinstance(x, Exception):
            raise x
        return x
    monkeypatch.setattr(agent, "client", NS(models=NS(generate_content=gen)))
    return seen


def test_every_model_call_sees_fresh_numbers(world, monkeypatch):
    add(world.tid, 280, status="new", paused=True)
    db.q("insert into gtm.chat_messages (tenant_id, role, content) values (%s,'assistant','we have 61 prospects')", (world.tid,))
    seen = script(monkeypatch, reply(calls=[("outreach", {"action": "start", "where": "all"})]), reply("Started 280."))
    r = agent.run(world.tid, "run the campaign")
    assert '"uploaded_not_started": 280' in seen[0] and '"being_worked": 280' in seen[1] and r["reply"] == "Started 280."
    m = db.q("select content, tools from gtm.chat_messages where role='assistant' order by id desc limit 1")[0]
    assert m["content"] == "Started 280." and m["tools"][0]["tool"] == "outreach"


RULE = ("outreach_rule", {"op": "set", "kind": "message", "name": "a", "rule": "no price"})


def _gap_checks(world):
    return sum("INSTRUCTIONS:" in p for p in world.asked)


def test_rules_changed_in_one_turn_are_checked_once_at_the_end(world, monkeypatch):
    control.settings(world.tid, instructions="No price. Sign as Bo.")
    world.asked.clear()
    more = [("outreach_rule", {**RULE[1], "name": n}) for n in "bcd"]
    script(monkeypatch, reply(calls=[RULE, *more]), reply("All set."))
    assert agent.run(world.tid, "set rules")["reply"] == "All set." and _gap_checks(world) == 1
    script(monkeypatch, reply("Hello"))
    agent.run(world.tid, "hi")
    assert _gap_checks(world) == 1  # nothing changed: nothing to check


def test_missing_rule_is_handed_back_to_the_agent_once(world, monkeypatch):
    control.settings(world.tid, instructions="No price. Sign as Bo.")
    world.asked.clear()
    world.llm["gaps"] = lambda p: [] if "signature" in p.split("INSTRUCTIONS:")[0] else [{"requirement": "Sign as Bo", "problem": "not_enforced", "fix": "message"}]
    sign = ("outreach_rule", {**RULE[1], "name": "signature", "rule": "Sign as Bo"})
    script(monkeypatch, reply(calls=[RULE]), reply("Done?"), reply(calls=[sign]), reply("Now done."))
    assert agent.run(world.tid, "set rules")["reply"] == "Now done." and control.snapshot(world.tid)["not_enforced"] == []
    world.llm["gaps"] = [{"requirement": "x", "problem": "not_enforced", "fix": "y"}]  # can't be satisfied: must not loop
    script(monkeypatch, reply(calls=[RULE]), reply("one"), reply(calls=[RULE]), reply("Guidance only."))
    assert agent.run(world.tid, "again")["reply"] == "Guidance only."


def test_interrupted_turn_still_checks_what_it_changed(world, monkeypatch):
    control.settings(world.tid, instructions="No price")
    world.asked.clear()
    script(monkeypatch, reply(calls=[RULE]), RuntimeError("503"))
    assert "Error" in agent.run(world.tid, "set rules")["reply"] and _gap_checks(world) == 1
    control.rule(world.tid, "set", "z", "message", "outside a chat it is checked at once")
    assert _gap_checks(world) == 2


def test_stop_rule_that_is_already_true_warns_and_can_count_from_now(world):
    ids = add(world.tid, 21, next_action_at=outreach._now() + dt.timedelta(days=9))
    for i in ids:
        touch(i, days=5)
    db.q("update gtm.prospects set status='bounced' where id = any(%s::uuid[])", ([str(i) for i in ids[:5]],))
    r = control.rule(world.tid, "set", "bounces", "stop", BOUNCES)
    assert r["true_right_now"] and "t.created_at > '" in r["warning"] and any("already true" in x for x in r["campaign_now"]["warnings"])
    since = r["warning"].split("t.created_at > '")[1].split("'")[0]
    r = control.rule(world.tid, "set", "bounces", "stop", BOUNCES.replace("t.direction='out'", f"t.direction='out' and t.created_at > '{since}'"))
    assert not r["true_right_now"] and "warning" not in r and not any("already true" in x for x in r["campaign_now"]["warnings"])
    outreach.tick()
    assert not db.q("select outreach_paused p from gtm.tenants where id=%s", (world.tid,))[0]["p"]
    for i in add(world.tid, 21, status="bounced"):
        touch(i, days=-0.001)
    outreach.tick()
    assert db.q("select outreach_paused p from gtm.tenants where id=%s", (world.tid,))[0]["p"]  # new bounces still stop it


def test_failed_and_empty_turns_are_recoverable(world, monkeypatch):
    seen = script(monkeypatch, reply(calls=[("query", {"sql": "select 1 a"})]), RuntimeError("503"), reply(""), reply("", finish="SAFETY"), reply("ok"))
    assert "say 'continue'" in agent.run(world.tid, "hi")["reply"]
    r = agent.run(world.tid, "continue")
    assert "Tools you ran in the previous turn" in seen[2] and "select 1 a" in seen[2] and "SAFETY" in r["reply"]
    agent.RUNNING.add(world.tid)
    assert "Still working" in agent.run(world.tid, "again")["reply"]


def test_context_stays_small(world):
    import json
    decl = sum(len(json.dumps([n, d, s])) for n, (_, d, s) in tools.TOOLS.items())
    print("\nsystem", len(agent.SYSTEM), "schema", len(db.schema_text()), "tools", decl, "state", len(json.dumps(control.snapshot(world.tid), default=str)))
    assert len(tools.TOOLS) <= 8 and decl < 8_000
    assert "status{new|active" in db.schema_text()


def test_new_chat_keeps_strategy_and_other_chats_summary(world, monkeypatch):
    import json
    import uuid
    db.insert("strategies", [{"name": "Signal-led", "messaging_pillars": ["zero missed leads"]}, {"name": "old one", "status": "archived"}])
    db.q("insert into gtm.strategies (tenant_id, name) values (%s,'SECRET of another company')", (world.other,))
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    summary = NS(text=json.dumps({"title": "Tone", "summary": ["never mention pricing"]}))
    seen = script(monkeypatch, reply("noted"), summary, reply("hello again"))
    agent.run(world.tid, "never mention pricing", a)
    r = agent.run(world.tid, "hi", b)  # chat a has no summary yet: it is made first
    assert r["chat_id"] == b and "never mention pricing" in seen[2] and "zero missed leads" in seen[2]
    assert "old one" not in seen[2] and "SECRET" not in seen[2]
    assert [m["content"] for m in db.q("select content from gtm.chat_messages where chat_id=%s order by id", (b,))] == ["hi", "hello again"]
    with pytest.raises(LookupError):
        agent.run(world.other, "peek", a)
    assert "chats(" not in db.schema_text()


def test_long_chat_keeps_its_older_part(world, monkeypatch):
    chat = agent._chat(world.tid, None)
    for i in range(45):
        db.q("insert into gtm.chat_messages (tenant_id, chat_id, role, content) values (%s,%s,'user',%s)", (world.tid, chat["id"], f"m{i}"))
    db.q("update gtm.chats set summary='- budget is 5k', summarized_to=(select max(id) from gtm.chat_messages) where id=%s", (chat["id"],))
    seen = script(monkeypatch, reply("ok"))
    agent.run(world.tid, "go on")
    assert "budget is 5k" in seen[0]


def test_failed_summary_never_breaks_chat(world, monkeypatch):
    import uuid
    script(monkeypatch, reply("one"), RuntimeError("503"), reply("two"))
    agent.run(world.tid, "x", str(uuid.uuid4()))
    assert agent.run(world.tid, "y", str(uuid.uuid4()))["reply"] == "two"


def test_old_messages_become_first_chat(world):
    db.q("insert into gtm.chat_messages (tenant_id, role, content) values (%s,'user','before'), (%s,'user','theirs')", (world.tid, world.other))
    db.migrate(), db.migrate()
    rows = db.q("select c.tenant_id = m.tenant_id ok from gtm.chat_messages m join gtm.chats c on c.id=m.chat_id")
    assert [r["ok"] for r in rows] == [True, True] and db.q("select count(*) n from gtm.chats")[0]["n"] == 2


# ---------------------------------------------------------------- staying inside the free database allowance

def _app(monkeypatch):
    """Import app.py without its background threads."""
    import importlib, sys, threading
    monkeypatch.delenv("RUN_SCHEDULER", raising=False), monkeypatch.delenv("PUBLIC_URL", raising=False)
    monkeypatch.setenv("TICK_TOKEN", "t")
    started = []
    with monkeypatch.context() as m:
        m.setattr(threading, "Thread", lambda target, daemon: NS(start=lambda: started.append(target)))
        sys.modules.pop("app", None)
        return importlib.import_module("app"), started


def test_used_up_allowance_reads_as_unavailable(world):
    with pytest.raises(db.Unavailable):
        db.q("do $$ begin raise exception 'compute time quota exceeded' using errcode = '53000'; end $$")
    assert db.q("select 1 x")[0]["x"] == 1


def test_reply_wakes_the_engine(world):
    outreach.WAKE.clear()
    outreach._reply_arrived(outreach._get(add(world.tid)[0]))
    assert outreach.WAKE.is_set()


def test_scheduler_sleeps_until_the_next_run_or_a_reply(world, monkeypatch):
    import threading
    app, _ = _app(monkeypatch)
    ran, second, third = [], threading.Event(), threading.Event()

    def tick():
        ran.append(1)
        if len(ran) == 2:
            second.set()
            return {"skipped": "tick already running"}  # must come back by itself, not in half an hour
        if len(ran) == 3:
            third.set()
            raise SystemExit  # ends the thread
        return {}
    monkeypatch.setattr(outreach, "tick", tick), monkeypatch.setattr(outreach, "REPLY_DELAY", (0, -5))
    outreach.WAKE.clear()
    threading.Thread(target=app._scheduler, daemon=True).start()
    assert not second.wait(1) and len(ran) == 1
    outreach.WAKE.set()
    assert second.wait(5) and third.wait(5)


def test_site_loads_without_the_database_and_recovers(world, monkeypatch):
    from fastapi.testclient import TestClient
    db._conn.close()
    monkeypatch.setenv("SUPABASE_DB_URL", "postgresql://postgres@127.0.0.1:1/none")
    monkeypatch.setattr(db, "_down_until", 0.0)
    app, started = _app(monkeypatch)
    c = TestClient(app.app)
    c.cookies.set("session", "x")
    assert started == [app._start_db] and not app._db_ready.is_set()
    assert c.get("/").status_code == c.get("/healthz").status_code == 200
    for r in (c.get("/api/me"), c.post("/api/auth/login", json={"email": "a@x.io", "password": "password"}), c.post("/api/tick?token=t")):
        assert r.status_code == 503 and "unavailable" in r.json()["detail"]
    monkeypatch.setenv("SUPABASE_DB_URL", URL)
    monkeypatch.setattr(db, "_down_until", 0.0)
    app._start_db()
    assert app._db_ready.is_set() and c.get("/api/me").status_code == 401


# ---------------------------------------------------------------- mailbox health: checks, ramp, stops, opens, inbox tests

def box(world):
    outreach._health.clear()
    return outreach.mailbox_state(world.tid)


def to(world):
    return [m["to"][0]["email"] for m in world.sent]


def sent_from(pid, days=0.0, **kw):
    p = outreach._get(pid)
    outreach._touch(p, "email", "out", "b", at=outreach._now() - dt.timedelta(days=days), account="M", **kw)


def test_addresses_are_checked_once_before_the_first_email(world):
    good, dead, unsure = add(world.tid, 3, status="new", research=None)
    world.addr = {one(dead)["email"]: ("bad", "invalid"), one(unsure)["email"]: ("risky", "catch_all")}
    outreach.tick()
    assert to(world) == [one(good)["email"]] and world.decisions == 1
    assert one(dead)["status"] == "bounced" and "does not exist" in one(dead)["flag_reason"] and one(dead)["research"] is None  # no research spent
    assert outreach.held(world.tid) == {unsure: outreach.UNCONFIRMED}
    assert control.snapshot(world.tid)["prospects"]["bounced"] == 0  # nothing was sent, so nothing bounced
    n = len(world.checked)
    outreach.tick()
    assert len(world.checked) == n == 3 and len(world.sent) == 1
    control.settings(world.tid, limits={"allow_unverified": 1})
    outreach.tick()
    assert to(world)[1:] == [one(unsure)["email"]] and len(world.checked) == 3
    r = control.act(world.tid, "set_email", f"id='{dead}'", "new@co.eg")
    assert "sent email" in str(r["results"])
    assert world.checked[-1] == "new@co.eg"


def test_dead_address_leaves_linkedin_open(world):
    world.accounts.append({"id": "L", "provider": "linkedin", "name": "li", "status": "running"})
    db.q("update gtm.tenants set unipile_linkedin_account='L' where id=%s", (world.tid,))
    unipile.listed.cache_clear(), outreach._health.clear()
    p, = add(world.tid, linkedin_url="https://www.linkedin.com/in/x", li_id="x", li_state="not_connected", last_synced_at=outreach._now())
    world.addr = {"*": ("bad", "invalid")}
    seen = []
    real = outreach._decide
    outreach._decide = lambda p, r, t, can, notes: seen.append((can, notes)) or {**real(p, r, t, can, notes), "action": "none"}
    outreach.step(p, "x")
    assert seen[0][0] == ["linkedin_invite"] and "does not exist" in str(seen[0][1]) and one(p)["status"] == "active"


def test_checker_down_sends_nothing_but_answers_replies(world):
    p, r = add(world.tid, 2)
    world.addr = {"*": mailbox.CheckFailed("no credits")}
    outreach._set(r, reply_pending_at=outreach._now())
    outreach.tick()
    assert one(p)["email"] not in to(world) and one(r)["email"] in to(world) and one(p)["next_action_at"] > outreach._now()
    assert db.q("select detail->>'key' k from gtm.audit_log where action='alert'")[0]["k"] == "verify"


def test_address_that_took_earlier_emails_is_trusted(world):
    a, b = add(world.tid, 2, last_email_id="old")
    for i in (a, b):
        touch(i, days=9)
    touch(b, "event", "event", "Email bounced (x)", days=8)
    world.addr = {"*": ("risky", "catch_all")}
    assert mailbox.verify(one(a)) == "ok" and mailbox.verify(one(b)) == "risky"


def test_new_mailbox_ramps_up_over_sending_days(world, monkeypatch):
    monkeypatch.setattr(mailbox, "ramp_cap", world.ramp)
    db.q("update gtm.tenants set outreach_limits='{\"email\": 200}' where id=%s", (world.tid,))  # the client's own limit can't lift it
    assert (box(world)["cap"], box(world)["status"]) == (5, "Warming")
    ids = add(world.tid, 12)
    monkeypatch.setattr(outreach, "pace", lambda *a: 10)
    outreach.tick(), outreach.tick()
    assert len(world.sent) == 5 and box(world)["left"] == 0 and world.decisions == 5
    late = next(i for i in ids if one(i)["email"] not in to(world))
    assert "waiting until" in outreach.step(late, "manager insists") and len(world.sent) == 5
    outreach._set(late, reply_pending_at=outreach._now(), next_action_at=outreach._now())
    outreach.tick()
    assert to(world)[-1] == one(late)["email"]  # answers are never held back by the ramp
    for d in range(1, 21):
        for i in ids[:5]:
            sent_from(i, days=d)
        sent_from(ids[6], days=d + 25)  # a day with one email doesn't count
    assert box(world)["sending_days"] == 20 and box(world)["cap"] == 40 and box(world)["status"] == "Ready"
    assert any("bounced" not in w and "warming" in w for w in control.snapshot(world.tid)["warnings"]) is False


def test_bounces_stop_the_mailbox_until_a_person_resumes(world, monkeypatch):
    ids = add(world.tid, 30, next_action_at=outreach._now() + dt.timedelta(days=9))
    for i in ids:
        sent_from(i, days=2)
    due, wrote = add(world.tid, 2)
    bounce = lambda i: outreach.on_webhook({"type": "email.new.bounce", "to": one(i)["email"]}, tenant=world.tid)
    bounce(ids[0])
    assert box(world)["status"] == "Ready"  # one bounce is not a pattern
    bounce(ids[1])
    assert box(world)["status"] == "Stop" and "2 of 30" in box(world)["problem"]
    outreach._set(wrote, reply_pending_at=outreach._now())
    outreach.tick(), outreach.tick()
    assert one(due)["email"] not in to(world) and one(wrote)["email"] in to(world) and to(world).count("a@x.io") == 1  # told once
    assert "mailbox is stopped" in " ".join(control.snapshot(world.tid)["blockers"])
    assert "not worked" in outreach.step(due, "forced") and world.decisions == 1
    monkeypatch.setattr(mailbox, "ramp_cap", world.ramp)
    control.settings(world.tid, resume_mailbox=True)
    m = box(world)
    assert (m["status"], m["cap"], m["last_30_days"]["bounced"]) == ("Warming", 5, 0) and one(due)["next_action_at"] <= outreach._now()
    with pytest.raises(ValueError):
        control.resume_mailbox(world.tid)


def test_broken_domain_setup_stops_and_heals_by_itself(world):
    world.dns = {"spf": True, "dmarc": False, "dkim": None, "blocklisted": None}
    p, = add(world.tid)
    outreach.tick()
    assert one(p)["email"] not in to(world) and "DMARC" in box(world)["problem"]
    with pytest.raises(ValueError):
        control.resume_mailbox(world.tid)  # a person can't wave this one through
    world.dns = {"spf": None, "dmarc": None, "dkim": None, "blocklisted": None}  # lookup failed: unknown is not broken
    db.q("update gtm.mailboxes set dns=jsonb_set(dns, '{at}', '\"2020-01-01T00:00:00+00:00\"')")
    outreach.tick()
    assert one(p)["email"] in to(world) or "not worked" not in outreach.step(p, "x")
    assert box(world)["problem"] is None


def _track(monkeypatch, world, pct=100):
    got = {"Answer": [{"type": 5, "data": "track.lnk-fllw.com."}]}
    monkeypatch.setattr(mailbox, "_http", NS(get=lambda *a, **k: NS(json=lambda: got)))
    control.settings(world.tid, tracking_domain="https://Track.co.eg/", limits={"track_opens_pct": pct})
    return got


def test_open_tracking_counts_people_not_robots(world, monkeypatch):
    p, q = add(world.tid, 2)
    outreach.step(p, "x")
    assert "html" not in world.sent[0] and "tracking_options" not in world.sent[0]  # off until there is a domain of our own
    db.q("delete from gtm.touches"), _track(monkeypatch, world)
    outreach._set(p, last_email_id=None)
    outreach.step(p, "x"), outreach.step(q, "x")
    o = world.sent[1]["tracking_options"]
    assert o["opens"] and o["custom_domain"] == "track.co.eg" and world.sent[1]["html"] == "<div>hi there</div>" and world.sent[1]["plain_text"] == "hi there"
    ev = lambda **kw: outreach.on_webhook({"type": "tracking.open", "account_id": "M", "payload": {"ip": "1.1.1.1", "label": o["label"], **kw}}, tenant=world.tid)
    assert ev(potentially_bot=True, bot_reasons=["x"]) == 1 and control.opens(world.tid)["opened_people"] == 0
    assert ev() == ev() == 1 and outreach.on_webhook({"type": "tracking.open", "payload": {"label": "nope"}}) == 0
    r = control.opens(world.tid)
    assert (r["tracked_people"], r["opened_people"], r["open_rate"]) == (2, 1, 0.5)
    assert db.q("select opens, bot_opens from gtm.touches where track_id=%s", (o["label"],))[0] == {"opens": 2, "bot_opens": 1}


def test_only_a_share_of_people_is_tracked_and_it_is_stable(world, monkeypatch):
    _track(monkeypatch, world, 50)
    ids = add(world.tid, 200)
    on = [bool(outreach._track(one(i))) for i in ids]
    assert 60 < sum(on) < 140 and on == [bool(outreach._track(one(i))) for i in ids]
    control.settings(world.tid, limits={"track_opens_pct": 0})
    assert not any(outreach._track(one(i)) for i in ids[:20])


def test_tracking_domain_must_point_to_the_tracker(world, monkeypatch):
    got = _track(monkeypatch, world)
    got["Answer"] = [{"type": 5, "data": "evil.com."}]
    for bad in ("track.other.com", "nonsense", "http://169.254.169.254/"):
        with pytest.raises(ValueError):
            control.settings(world.tid, tracking_domain=bad)
    control.settings(world.tid, tracking_domain="")
    assert control.opens(world.tid)["tracking"].startswith("off")


def test_inbox_test_runs_and_a_bad_one_stops_the_mailbox(world, monkeypatch):
    p, = add(world.tid)
    outreach._set(p, name="Mona Adel", company="Nile Homes")
    outreach._touch(one(p), "email", "out", "Hi Mona, how does Nile Homes qualify leads? (attached: Nile.pdf)", "Re: Nile Homes", account="M")
    with pytest.raises(RuntimeError, match="MailReach API key"):
        mailbox.start_test(world.tid, {"id": "M", "address": "me@x.io", "provider": "google"})
    db.q("update gtm.users set mailreach_key_enc=%s", (unipile.encrypt("mk"),))
    seeds = [{"email": f"s{i}@seed.com", "received_in": None} for i in range(10)]
    state = {"public_id": "t1", "public_full_id": "mlrch-t1", "completed": False, "results": seeds}
    calls = []
    monkeypatch.setattr(mailbox, "_mailreach", lambda key, method, path, **kw: calls.append((key, method, path)) or state)
    b = {"id": "M", "address": "me@x.io", "provider": "google"}
    mailbox.start_test(world.tid, b)
    m = world.sent[-1]
    assert len(m["to"]) == 10 and "mlrch-t1" in m["plain_text"] and not any(x in str(m) for x in ("Mona", "Nile"))
    with pytest.raises(RuntimeError, match="already running"):
        mailbox.start_test(world.tid, b)
    assert control.mailbox_card(world.tid)["mailbox"]["inbox_test"]["running"]
    for i, s in enumerate(seeds):
        s["received_in"] = "INBOX" if i < 8 else "SPAM"
    state["completed"] = True
    m = control.mailbox_card(world.tid)["mailbox"]
    assert m["status"] == "Stop" and "80%" in m["problem"] and m["inbox_test"]["spam"] == 2
    control.resume_mailbox(world.tid, "user")
    assert box(world)["problem"] is None and mailbox.test_due(world.tid, {**box(world), "last_30_days": {"people": 1}})


def test_mailbox_endpoints_belong_to_their_owner(world, monkeypatch):
    from fastapi.testclient import TestClient
    app, _ = _app(monkeypatch)
    c = TestClient(app.app)
    uid = db.q("select id from gtm.users")[0]["id"]
    db.q("insert into gtm.sessions (token, user_id) values ('tok', %s)", (uid,))
    assert c.get(f"/api/tenants/{world.tid}/mailbox").status_code == 401
    c.cookies.set("session", "tok")
    assert c.get(f"/api/tenants/{world.other}/mailbox").status_code == 404 and c.post(f"/api/tenants/{world.other}/mailbox/resume").status_code == 404
    r = c.get(f"/api/tenants/{world.tid}/mailbox").json()
    assert r["mailbox"]["status"] == "Ready" and not r["mailreach"] and c.post(f"/api/tenants/{world.tid}/mailbox/test").status_code == 400
    monkeypatch.setattr(mailbox, "check_key", lambda k: None)
    r = c.put("/api/integrations/mailreach", json={"api_key": "SECRETKEY"})
    assert r.json()["mailreach"] and "SECRETKEY" not in r.text and mailbox.mailreach_key(world.tid) == "SECRETKEY"
    assert "error" in tools.call("save", {"table": "mailboxes", "op": "insert", "rows": [{"account_id": "x"}]})
