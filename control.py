"""What the chat agent (and the console) can see and do about a live campaign.
Numbers are always computed from the database here, and bulk actions pick their targets in SQL, so nothing depends on
how many rows a model can read or copy."""
import contextvars
import datetime as dt
import json
import re
import threading
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb

import db
import mailbox
import outreach
import unipile

INLINE = 3            # work this many right away so the reply can say what was sent; the 5-minute tick does the rest
MAX_CHARS = 24_000    # of rows returned to the model per query
MAX_CELL = 6_000
LIVE = ("new", "active", "engaged")


def audit(tid, actor: str, action: str, detail: dict | None = None):
    db.q("insert into gtm.audit_log (tenant_id, actor, action, detail) values (%s,%s,%s,%s)",
         (tid, actor, action, Jsonb(json.loads(json.dumps(detail or {}, default=str)))))


# ---------------------------------------------------------------- see

def query(tid, sql: str) -> dict:
    """Any question about this company's data, as one SELECT. Says so when rows or text had to be left out."""
    rows, total = db.run_select(tid, sql)
    out, size, cut = [], 0, False
    for r in rows:
        for k, v in r.items():
            s = v if isinstance(v, str) else json.dumps(v, default=str, ensure_ascii=False)
            if len(s) > MAX_CELL:
                r[k], cut = s[:MAX_CELL] + f"... [cut: {len(s)} characters in total]", True
        size += len(json.dumps(r, default=str, ensure_ascii=False))
        if out and size > MAX_CHARS:
            break
        out.append(r)
    res = {"total_rows": total, "rows_shown": len(out)}
    if len(out) < total:
        res["INCOMPLETE"] = f"only {len(out)} of {total} rows are shown: use count()/group by, fewer columns or a narrower where before stating totals"
    if cut:
        res["note"] = "long text was cut; select substring(col, start, length) for the rest"
    return {**res, "rows": out}


def opens(tid) -> dict:
    """Open rate, and replies with and without tracking among people first emailed since tracking began. Automated opens are excluded."""
    r = db.q("""with first as (select prospect_id, min(created_at) at, bool_or(track_id is not null) tracked, bool_or(opened_at is not null) opened
                               from gtm.touches where tenant_id=%(t)s and channel='email' and direction='out' group by 1),
                     f as (select *, exists (select 1 from gtm.touches i where i.prospect_id=first.prospect_id and i.direction='in' and i.channel='email') replied
                           from first where at >= (select min(created_at) from gtm.touches where tenant_id=%(t)s and track_id is not null))
                select (select count(*) from first where tracked) tracked_people, (select count(*) from first where opened) opened_people,
                       count(*) filter (where tracked) with_tracking, count(*) filter (where tracked and replied) with_tracking_replied,
                       count(*) filter (where not tracked) without_tracking, count(*) filter (where not tracked and replied) without_tracking_replied from f""", {"t": tid})[0]
    domain = db.q("select tracking_domain d from gtm.tenants where id=%s", (tid,))[0]["d"]
    return {"tracking": f"on for {outreach.limits(tid)['track_opens_pct']}% of people via {domain}" if domain else "off: needs a tracking domain", **r,
            "open_rate": round(r["opened_people"] / r["tracked_people"], 3) if r["tracked_people"] else None,
            "note": "a trend, not a fact: some mail apps load images by themselves, others block them"}


def mailbox_card(tid) -> dict:
    """What the mailbox card on the Outreach tab shows. Also picks up a finished inbox test."""
    box = outreach.health(tid).get("mailbox")
    if box:
        mailbox.poll_test(tid, box)
    return {"mailbox": outreach.mailbox_state(tid, outreach.window(tid)), "opens": opens(tid), "mailreach": bool(mailbox.mailreach_key(tid)),
            "checked": {r["v"]: r["n"] for r in db.q("select email_check->>'verdict' v, count(*) n from gtm.prospects where tenant_id=%s and email_check is not null group by 1", (tid,))}}


def snapshot(tid) -> dict:
    """The true state of the campaign right now."""
    t = db.q("select outreach_paused, paused_reason, booking_url, send_blocked, rule_gaps, alert_webhook_enc is not null hook from gtm.tenants where id=%s", (tid,))[0]
    w, L, h, now = outreach.window(tid), outreach.limits(tid), outreach.health(tid), outreach._now()
    tz = w["tz"] if w else outreach.TZ.key
    broken, hold, warnings = None, {}, []
    try:
        hold = outreach.held(tid)
    except outreach.RuleBroken as e:
        broken = str(e)
    p = db.q("""with t as (select prospect_id, count(*) filter (where direction='out' and channel='email') emails,
                                  count(*) filter (where direction='out') sent, count(*) filter (where direction='in') replies,
                                  bool_or(channel='event' and body like 'Email bounced%%') bounced
                           from gtm.touches where tenant_id=%(t)s group by 1)
                select count(*) total, count(*) filter (where p.status in ('new','active','engaged') and not p.paused) being_worked,
                       count(*) filter (where p.paused and p.status='new' and coalesce(t.sent,0)=0) uploaded_not_started,
                       count(*) filter (where p.paused and not (p.status='new' and coalesce(t.sent,0)=0)) paused_individually,
                       count(*) filter (where t.sent>0) contacted, count(*) filter (where t.emails>0) emailed,
                       count(*) filter (where t.replies>0) replied, count(*) filter (where t.bounced) bounced,
                       count(*) filter (where p.status in ('new','active','engaged') and not p.paused and p.next_action_at<=now() and not p.id = any(%(held)s)) due_now,
                       count(*) filter (where p.status in ('new','active','engaged') and p.id = any(%(held)s)) held_by_rules,
                       count(*) filter (where p.research_requested_at is not null) being_researched_again,
                       min(p.next_action_at) filter (where p.status in ('new','active','engaged') and not p.paused and not p.id = any(%(held)s)) next_check_in,
                       count(*) filter (where p.sync_error is not null) reply_check_failing,
                       count(*) filter (where p.flag_level='action') need_a_human
                from gtm.prospects p left join t on t.prospect_id=p.id where p.tenant_id=%(t)s""", {"t": tid, "held": list(hold)})[0]
    by_status = {r["status"]: r["n"] for r in db.q("select status, count(*) n from gtm.prospects where tenant_id=%s group by 1 order by 2 desc", (tid,))}
    s = db.q("""select count(*) filter (where channel='email') emails_total, count(*) filter (where channel='linkedin') linkedin_messages_total,
                       count(*) filter (where channel='linkedin_invite') linkedin_invites_total,
                       count(*) filter (where channel='email' and (created_at at time zone %(z)s)::date = (now() at time zone %(z)s)::date) emails_today,
                       min(created_at) first_sent, max(created_at) last_sent
                from gtm.touches where tenant_id=%(t)s and direction='out'""", {"t": tid, "z": tz})[0]
    days = db.q("""select (created_at at time zone %s)::date::text d, count(*) n from gtm.touches where tenant_id=%s and direction='out' and channel='email'
                   group by 1 order by 1 desc limit 10""", (tz, tid))
    fmt = lambda x: f"{x.astimezone(ZoneInfo(tz)):%a %d %b %Y %H:%M}" if x else None
    p["next_check_in"], s["first_sent"], s["last_sent"] = fmt(p["next_check_in"]), fmt(s["first_sent"]), fmt(s["last_sent"])
    blockers, m = [], outreach.mailbox_state(tid, w)
    if m and m["problem"]:
        text = f"the mailbox is stopped: {m['problem']}" + ("; fix the cause, then resume the mailbox" if m["can_resume"] else "; it starts again by itself once that is fixed")
        (blockers if h["linkedin"] != "ok" else warnings).append(text)
    if t["outreach_paused"]:
        blockers.append("the whole strategy is PAUSED")
        if t["paused_reason"]:
            blockers.append(f"it was {t['paused_reason']}; resuming overrides that rule until its condition clears")
    if broken:
        blockers.append(broken)
    if not h["can_send"]:
        blockers.append(h["problem"])
    if not outreach.is_open(w, now):
        blockers.append(f"outside sending hours until {fmt(outreach.next_open(w, now))} (replies are still answered)")
    if m and m["status"] == "Warming":
        warnings.append(f"the mailbox is warming up: at most {m['cap']} emails today ({m['sent_today']} sent), growing to {mailbox.FULL} a day over about 4 weeks of sending")
    if not blockers and h["problem"]:
        warnings.append(h["problem"])
    if p["emailed"] >= 20 and p["bounced"] / p["emailed"] > 0.05:
        warnings.append(f"{p['bounced']} of {p['emailed']} emailed people bounced ({p['bounced'] / p['emailed']:.0%}); above about 5% hurts the sending domain")
    if p["uploaded_not_started"]:
        warnings.append(f"{p['uploaded_not_started']} uploaded prospects have not been started")
    gaps = t["rule_gaps"] or []
    if gaps:
        warnings.append("In the instructions but not enforced: " + "; ".join(g["requirement"] for g in gaps))
    counts = {}
    live = {r["id"] for r in db.q("select id from gtm.prospects where id = any(%s) and status in ('new','active','engaged')", (list(hold),))}
    for name in (n for i, n in hold.items() if i in live):
        counts[name] = counts.get(name, 0) + 1
    rules = [{"kind": r["kind"], "name": r["name"], **({"holding": counts.get(r["name"], 0)} if r["kind"] == "hold" else {}),
              **({"fired": fmt(r["fired_at"])} if r["fired_at"] else {})} for r in outreach.rules(tid)]
    for r in outreach.rules(tid, "stop"):
        try:
            if not r["fired_at"] and db.card_value(tid, r["rule"]):
                warnings.append(f"the stop rule '{r['name']}' is already true: the campaign will pause itself at the next check")
        except Exception as e:
            blockers.append(f"the rule '{r['name']}' can't be checked, so nothing is sent until it is fixed ({str(e)[:150]})")
    if any(r["kind"] == "variant" for r in rules):
        by = {r["name"]: r for r in db.q("""select v.name, count(distinct p.id) people,
                     count(distinct p.id) filter (where exists (select 1 from gtm.touches t where t.prospect_id=p.id and t.direction='in')) replied,
                     count(distinct p.id) filter (where p.status='meeting') meetings
              from gtm.outreach_rules v join gtm.prospects p on p.variant_id=v.id where v.tenant_id=%s group by 1""", (tid,))}
        for r in rules:
            if r["kind"] == "variant":
                r.update({k: by.get(r["name"], {}).get(k, 0) for k in ("people", "replied", "meetings")})
    return {"as_of": fmt(now), "timezone": tz, "sending_now": not blockers and p["being_worked"] > 0, "blockers": blockers, "warnings": warnings,
            "prospects": {**p, "by_status": by_status}, "sent": {**s, "emails_per_day": {r["d"]: r["n"] for r in days}},
            "limits": {**L, "sending_hours": outreach.window_text(w)}, "rules": rules,
            "not_enforced": gaps if t["rule_gaps"] is not None or not outreach._instructions(tid) else "not checked yet: compare the instructions with limits and rules yourself",
            "alerts_go_to": "webhook" if t["hook"] else "owner's email, sent from the strategy's own mailbox (nothing arrives if that mailbox is down)", "accounts": {k: h[k] for k in ("email", "linkedin")},
            "booking_url": t["booking_url"],
            "mailbox": m and {k: m[k] for k in ("address", "status", "problem", "cap", "sent_today", "last_30_days", "inbox_test")}, "opens": opens(tid)}


# ---------------------------------------------------------------- do

ACTIONS = ("start", "pause", "resume", "research", "instruct", "work_now", "reschedule", "set_status", "set_objective", "set_email", "clear_flag")
STATUSES = ("active", "meeting", "not_interested", "do_not_contact", "completed")


def _skip(p, action, value) -> str | None:
    """Why `action` doesn't apply to this prospect, or None."""
    held = p["paused"] and p["status"] == "new" and not p["contacted"]
    if action == "clear_flag":
        return None if p["flag_level"] else "no flag"
    if p["status"] == "do_not_contact":
        return "do not contact (permanent)"
    if action == "research":
        return "already queued" if p["research_requested_at"] else None
    if action == "start":
        return None if held else "already started" if not p["paused"] else "paused after being contacted (use resume)"
    if action == "pause":
        return "already paused" if p["paused"] else None
    if action == "resume":
        return "never started (use start)" if held else None if p["paused"] else "not paused"
    if action in ("instruct", "work_now", "reschedule"):
        return "paused" if p["paused"] else None if p["status"] in LIVE else f"closed ({p['status']}; set_status active reopens)"
    if action == "set_status":
        if value == "active" and p["status"] == "bounced":
            return "bounced: needs a new address (set_email)"
        return "already " + value if p["status"] == value else None
    return None


def act(tid, action: str, where: str, value: str | None = None, preview: bool = False, confirmed: bool = False, actor: str = "agent") -> dict:
    """Do one thing to EVERY prospect matching `where`."""
    if action not in ACTIONS:
        raise ValueError(f"unknown action {action}; use one of {ACTIONS}")
    value = (value or "").strip()
    if action in ("instruct", "reschedule", "set_status", "set_objective", "set_email") and not value:
        raise ValueError(f"{action} needs a value")
    if action == "set_status" and value not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    at = None
    if action == "reschedule":
        at = outreach._ts(value)
        w = outreach.window(tid)
        at = at if at.tzinfo else at.replace(tzinfo=ZoneInfo(w["tz"]) if w else outreach.TZ)
    if not (where or "").strip():
        raise ValueError("where is required: a SQL condition on prospects, or 'all'")
    cond = "true" if where.strip().lower() == "all" else where
    ids = [r["id"] for r in db.run_select(tid, f"select p.id from prospects p where (\n{cond}\n)", 100_000)[0]]
    ps = db.q("select p.*, exists (select 1 from gtm.touches t where t.prospect_id=p.id and t.direction='out') contacted "
              "from gtm.prospects p where tenant_id=%s and id = any(%s) order by created_at, id", (tid, ids))
    if action == "set_email" and (len(ps) != 1 or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", value)):
        raise ValueError(f"set_email needs exactly one prospect and a valid address; matched {len(ps)}")
    todo, skipped = [], {}
    for p in ps:
        if why := _skip(p, action, value):
            skipped[why] = skipped.get(why, 0) + 1
        else:
            todo.append(p)
    out = {"action": action, "matched": len(ps), "changed": len(todo), "skipped": skipped,
           "examples": [f"{p['name'] or p['email']} ({p['company'] or '?'})" for p in todo[:5]]}
    if action == "set_status" and value == "do_not_contact" and len(todo) > 1 and not confirmed:
        return {**out, "changed": 0, "NOT_DONE": f"do_not_contact is permanent and would apply to {len(todo)} people. Tell the user that number and "
                                               "call again with confirmed=true only after they agree in a new message."}
    if preview or not todo:
        return {**out, "changed": 0, "would_change": len(todo), "note": "preview only, nothing was changed" if preview else "nothing to change"}
    tids = [p["id"] for p in todo]
    sets, params = {
        "start": ("paused=false, next_action_at=now()", ()), "pause": ("paused=true", ()),
        "resume": ("paused=false, next_action_at=greatest(next_action_at, now())", ()),
        "research": ("research_requested_at=now()", ()),
        "instruct": ("next_action_at=now()", ()), "work_now": ("next_action_at=now()", ()), "reschedule": ("next_action_at=%s", (at,)),
        "set_status": ("status=%s, reply_pending_at=null, next_action_at=null", (value,)) if value != "active" else
                      ("status='active', paused=false, next_action_at=now()", ()),
        "set_objective": ("objective=%s", (value,)), "clear_flag": ("flag_level=null, flag_reason=null", ()),
        "set_email": ("email=%s, last_email_id=null, email_subject=null, status=case when status='bounced' then 'active' else status end, "
                      "next_action_at=case when status='bounced' then now() else next_action_at end", (value.lower(),)),
    }[action]
    stmts = [(f"update gtm.prospects set {sets}, updated_at=now() where tenant_id=%s and id = any(%s)", (*params, tid, tids))]
    if action == "instruct":
        stmts.append(("insert into gtm.touches (tenant_id, prospect_id, channel, direction, body) select %s, unnest(%s::uuid[]), 'manager', 'event', %s", (tid, tids, value)))
    db.tx(stmts)
    audit(tid, actor, action, {"where": where, "value": value, "changed": len(todo), "skipped": skipped})
    if action in ("start", "resume", "instruct", "work_now", "set_email") or (action == "set_status" and value == "active"):
        out |= _work(tid, todo, value if action == "instruct" else None)
    if action == "research":
        out["timing"] = (f"queued; about {-(-len(todo) // outreach.RESEARCH_PER_TICK) * (outreach.TICK // dt.timedelta(minutes=1))} minutes. It sends nothing and also runs while paused. "
                         "The old research stays in use until then.")
    return {**out, "campaign_now": snapshot(tid)}


def _work(tid, ps, instruction) -> dict:
    """Get changed prospects worked: a few right now, a crowd by the engine at its normal pace."""
    if len(ps) <= INLINE:
        why = f"your manager just gave you new direction on this prospect: {instruction}" if instruction else "your manager asked you to look at this prospect now"
        return {"results": {p["name"] or p["email"]: outreach.step(p["id"], why) for p in ps}}
    snap = snapshot(tid)
    if snap["blockers"]:
        return {"timing": "Nothing goes out yet: " + "; ".join(snap["blockers"])}
    w = outreach.window(tid)
    rate = outreach.pace(tid, w, outreach._now()) * (dt.timedelta(hours=1) // outreach.TICK)
    threading.Thread(target=outreach.tick, daemon=True).start()
    return {"timing": f"{snap['prospects']['due_now']} are due now; the engine works about {rate} prospects an hour, so roughly "
                      f"{max(1, round(snap['prospects']['due_now'] / rate))} hour(s) of sending time. Daily caps still apply."}


# ---------------------------------------------------------------- the client's own rules

KINDS = {"hold": "SQL condition on prospects p; matching people get no messages while it is true (replies are still answered)",
         "stop": "one SELECT returning true or false; when it turns true the campaign pauses and the owner is alerted",
         "message": "a requirement in plain words; every draft is checked against it and is not sent if it breaks it",
         "variant": "a pitch to test, in plain words; new people are split evenly over the variants"}


def rule(tid, op: str, name: str, kind: str | None = None, rule: str | None = None, preview: bool = False, actor: str = "agent") -> dict:
    """Create, change, switch or delete one of the client's rules. A rule that can't be evaluated is never saved."""
    name, text = (name or "").strip(), (rule or "").strip()
    if op not in ("set", "enable", "disable", "delete") or not name:
        raise ValueError("op must be set, enable, disable or delete, and name is required")
    old = (db.q("select * from gtm.outreach_rules where tenant_id=%s and lower(name)=lower(%s)", (tid, name)) or [None])[0]
    if op != "set" and not old:
        raise ValueError(f"no rule called '{name}'. Rules: {[r['name'] for r in db.q('select name from gtm.outreach_rules where tenant_id=%s', (tid,))]}")
    out = {"rule": name, "op": op}
    if op in ("set", "enable"):
        kind, text = kind or (old and old["kind"]), text or (old and old["rule"]) or ""
        if kind not in KINDS or not text:
            raise ValueError(f"a rule needs a kind and its text. Kinds: {KINDS}")
        if old and old["kind"] != kind:
            raise ValueError(f"'{name}' is a {old['kind']} rule; delete it first or use another name")
        if kind == "hold":
            ids = outreach.matching(tid, text)
            who = db.q("select name, email, company from gtm.prospects where id = any(%s) and status in ('new','active','engaged')", (ids,))
            out |= {"holds_now": len(who), "examples": [f"{p['name'] or p['email']} ({p['company'] or '?'})" for p in who[:5]]}
        elif kind == "stop":
            rows, total = db.run_select(tid, text, 2)
            if total != 1 or len(rows[0]) != 1 or not isinstance(next(iter(rows[0].values())), (bool, type(None))):
                raise ValueError("a stop rule is one SELECT returning exactly one true/false value, e.g. select count(*) >= 100 from ...")
            out["true_right_now"] = bool(next(iter(rows[0].values())))
            if out["true_right_now"]:
                out["warning"] = (f"It is already true because of past results, so the campaign would pause itself right after a resume. If the user wants it "
                                  f"to count from now on, save it again counting only people with an outgoing touch with t.created_at > '{outreach._now():%Y-%m-%d %H:%M%z}' "
                                  "(and only replies after that). Tell the user which one is set.")
        if preview:
            return {**out, "note": "preview only, nothing was saved"}
        # changing or re-enabling a rule re-arms it
        db.q("insert into gtm.outreach_rules (tenant_id, kind, name, rule) values (%s,%s,%s,%s) on conflict (tenant_id, lower(name)) "
             "do update set rule=excluded.rule, enabled=true, fired_at=null, updated_at=now()", (tid, kind, name, text))
    elif op == "disable":
        db.q("update gtm.outreach_rules set enabled=false, updated_at=now() where id=%s", (old["id"],))
    else:
        db.q("delete from gtm.outreach_rules where id=%s", (old["id"],))
    audit(tid, actor, f"rule {op}", {"name": name, "kind": kind or old["kind"], "rule": text or None, "was": old and old["rule"]})
    return {**out, "saved": True, **check_gaps(tid), "campaign_now": snapshot(tid)}


GAPS = """You compare a client's outreach instructions with what the system enforces. The instructions are read by an AI writer that can
forget or misjudge them; only the ENFORCED part is guaranteed. List each requirement in the instructions that must hold every time and is either
- not_enforced: nothing in ENFORCED covers it, or
- contradicts: ENFORCED says something else (another number, day, time).
Only these kinds of requirement count: when messages may go out, spacing, how many per day or per person, who must not be contacted, when to
stop, exact things every message must or must never contain, and subject line or thread structure. Tone, angle, positioning, examples and
the content of each step are guidance: never list them. A stricter enforced value is not a contradiction. A range (3-4 days) is covered by a
minimum gap equal to its lower end. Messages always look like plain text. If open_tracking is off they have no HTML or images at all: that is covered. If it is on,
part of them are simple HTML with a hidden tracking image, which contradicts a demand for plain text only, no HTML, no images or no tracking (fix: limits.track_opens_pct 0). Spreading sends over the day is covered by sending hours. An email-only campaign is covered when only a
mailbox is connected. Nothing missing: empty list."""

GAPS_SCHEMA = {"type": "object", "properties": {"gaps": {"type": "array", "items": {"type": "object", "properties": {
    "requirement": {"type": "string", "description": "in a few words"}, "problem": {"type": "string", "enum": ["not_enforced", "contradicts"]},
    "fix": {"type": "string", "description": "the setting (sending_hours, limits.email, limits.min_gap_hours, limits.max_unanswered) or rule kind (hold, stop, message) and value that would enforce it"}},
    "required": ["requirement", "problem", "fix"]}}}, "required": ["gaps"]}


pending_check = contextvars.ContextVar("pending_check", default=None)  # a set during a chat turn: tenants to check once, at its end


def check_gaps(tid) -> dict:
    """Which written requirements are only words? Stored, so the dashboard and every later chat turn keep showing them."""
    if (later := pending_check.get()) is not None:
        later.add(tid)
        return {"not_enforced": "checked once, after your last change in this turn"}
    text = outreach._instructions(tid)
    try:
        if not text:
            gaps = []
        else:
            L, w, h = outreach.limits(tid), outreach.window(tid), outreach.health(tid)
            enforced = {"sending_hours": outreach.window_text(w) if w else "NONE SET (sends at any hour, any day)", **L,
                        "open_tracking": opens(tid)["tracking"], "min_gap_days": round(L["min_gap_hours"] / 24, 1), "connected_channels": [k for k in ("email", "linkedin") if h[k] != "no account picked"],
                        "rules": [{k: r[k] for k in ("kind", "name", "rule")} for r in outreach.rules(tid)]}
            gaps = outreach._llm(GAPS, f"ENFORCED:\n{json.dumps(enforced, default=str)}\n\nINSTRUCTIONS:\n{text}", GAPS_SCHEMA)["gaps"][:10]
    except Exception as e:  # the change itself is saved; say that this check didn't happen
        return {"not_enforced": f"could not be checked ({str(e)[:150]}); compare the instructions with limits and rules yourself"}
    db.q("update gtm.tenants set rule_gaps=%s where id=%s", (Jsonb(gaps), tid))
    return {"not_enforced": gaps}


def _webhook(url: str) -> str | None:
    url = url.strip()
    if url and not re.match(r"https://(hooks\.slack\.com/|discord(app)?\.com/api/webhooks/)\S+$", url):  # never an address the server could be tricked into calling
        raise ValueError("alert_webhook must be a Slack (https://hooks.slack.com/...) or Discord (https://discord.com/api/webhooks/...) webhook URL")
    return url or None


TRACK_TARGET = "track.lnk-fllw.com"


def _tracking_domain(v: str) -> str | None:
    """Only a hostname that already points at Unipile's tracker: a wrong one would make every tracked email fail."""
    v = re.sub(r"^https?://|/.*$", "", v.strip().lower())
    if not v:
        return None
    if not re.fullmatch(r"([a-z0-9-]+\.){2,}[a-z]{2,}", v):
        raise ValueError("the tracking domain must look like track.yourcompany.com")
    try:
        got = mailbox._http.get("https://dns.google/resolve", params={"name": v, "type": "CNAME"}).json().get("Answer") or []
    except Exception as e:
        raise ValueError(f"couldn't look up {v}; try again") from e
    if not any(a["data"].rstrip(".").lower() == TRACK_TARGET for a in got if a.get("type") == 5):
        raise ValueError(f"{v} doesn't point to {TRACK_TARGET} yet. Add a CNAME record for it, then verify and enable the domain in Unipile "
                         "(Configuration, Custom domains, Email tracking domains), then save it here. New DNS records can take a few hours.")
    return v


def resume_mailbox(tid, actor: str = "agent") -> dict:
    m = outreach.mailbox_state(tid, outreach.window(tid))
    if not m or not m["can_resume"]:
        raise ValueError("the mailbox isn't stopped" if not m or not m["problem"] else f"{m['problem']}: it starts again by itself once that is fixed")
    mailbox.resume(m["id"])
    audit(tid, actor, "mailbox resumed", {"mailbox": m["address"], "was": m["problem"]})
    db.q("update gtm.prospects set next_action_at=now() where tenant_id=%s and not paused and status in ('new','active','engaged') "
         "and next_action_at > now() and next_action_at < now() + interval '6 hours'", (tid,))  # people set aside while it was stopped
    return outreach.mailbox_state(tid, outreach.window(tid))


def _account(tid, kind: str, want: str) -> str | None:
    if not want:
        return None
    have = [a for a in outreach.health(tid, fresh=True)["available"] if a["kind"] == kind]
    hits = [a for a in have if want.lower() in (str(a["id"]).lower(), str(a["name"]).lower())]
    if len(hits) != 1:
        raise ValueError(f"no single connected {kind} account called '{want}'. Connected: {[a['name'] or a['id'] for a in have] or 'none'}. "
                         "The user connects accounts on the Integrations page.")
    return hits[0]["id"]


def _window(v) -> dict | None:
    if not v or v == "any":
        return None
    days = [outreach.DAYS.index(str(d)[:3].title()) for d in v.get("days") or outreach.DAYS[:5]]
    ZoneInfo(v["tz"])  # raises on an unknown timezone
    start, end = (dt.time.fromisoformat(v[k]).strftime("%H:%M") for k in ("start", "end"))
    if start >= end or not days:
        raise ValueError("start must be before end, with at least one day")
    return {"tz": v["tz"], "days": sorted(set(days)), "start": start, "end": end}


def settings(tid, actor: str = "agent", replan_now: bool = False, **kw) -> dict:
    """Change strategy-wide settings. Everything is checked before anything is saved."""
    kw = {k: v for k, v in kw.items() if v is not None}
    cur = db.q("select outreach_paused paused, booking_url, tracking_domain, outreach_instructions instructions, send_window, outreach_limits, "
               "unipile_email_account email_account, unipile_linkedin_account linkedin_account from gtm.tenants where id=%s", (tid,))[0]
    new = {}
    if "paused" in kw:
        new["paused"] = bool(kw.pop("paused"))
    if "booking_url" in kw:
        url = kw.pop("booking_url").strip()
        if url and not url.startswith(("https://", "http://")):
            raise ValueError("booking link must start with https://")
        new["booking_url"] = url or None
    if "tracking_domain" in kw:
        new["tracking_domain"] = _tracking_domain(kw.pop("tracking_domain"))
    wake_box = kw.pop("resume_mailbox", False)
    if "instructions" in kw:
        new["instructions"] = kw.pop("instructions").strip() or None
    if "edit_instructions" in kw:
        e, text = kw.pop("edit_instructions"), new.get("instructions", cur["instructions"]) or ""
        old = e.get("old_text") or ""
        if old and text.count(old) != 1:
            raise ValueError(f"old_text found {text.count(old)} times in the instructions; copy it exactly and make it unique")
        new["instructions"] = (text.replace(old, e.get("new_text") or "") if old else f"{text}\n{e.get('new_text') or ''}").strip() or None
    if "sending_hours" in kw:
        new["send_window"] = _window(kw.pop("sending_hours"))
    for kind in ("email", "linkedin"):
        if f"{kind}_account" in kw:
            new[f"{kind}_account"] = _account(tid, kind, kw.pop(f"{kind}_account").strip())
    if "alert_webhook" in kw:
        hook = _webhook(kw.pop("alert_webhook"))
    else:
        hook = False  # unchanged
    lim = kw.pop("limits", None)
    if kw:
        raise ValueError(f"unknown setting(s) {list(kw)}")
    if wake_box:
        resume_mailbox(tid, actor)
    if lim:  # validates every value before it writes
        before = outreach.limits(tid)
        after = outreach.set_outreach_limits(tid, **lim)
        audit(tid, actor, "limits", {"old": before, "new": after})
    cols = {"paused": "outreach_paused", "instructions": "outreach_instructions", "email_account": "unipile_email_account",
            "linkedin_account": "unipile_linkedin_account"}
    changed = {k: v for k, v in new.items() if v != cur[k]}
    stmts = [(f"update gtm.tenants set {cols.get(k, k)}=%s where id=%s", (Jsonb(v) if isinstance(v, dict) else v, tid)) for k, v in changed.items()]
    if "paused" in changed:  # a person decided: the automatic reason no longer applies
        stmts.append(("update gtm.tenants set paused_reason=null where id=%s", (tid,)))
    if hook is not False:
        stmts.append(("update gtm.tenants set alert_webhook_enc=%s where id=%s", (hook and unipile.encrypt(hook), tid)))
        audit(tid, actor, "alert webhook", {"set": bool(hook)})  # the URL is a secret: never logged
    if stmts:
        db.tx(stmts)
    if changed:
        audit(tid, actor, "settings", {k: {"old": cur[k], "new": v} for k, v in changed.items()})
    if {"email_account", "linkedin_account"} & set(changed):
        outreach.health(tid, fresh=True)
    names = sorted(changed) + (["limits"] if lim else []) + (["alert_webhook"] if hook is not False else []) + (["mailbox resumed"] if wake_box else [])
    gaps = check_gaps(tid) if {"instructions", "send_window", "limits", "tracking_domain"} & set(names) or changed.get("paused") is False else {}
    out = {"changed": names, **gaps, "campaign_now": snapshot(tid)}
    if hook:
        out["test_alert"] = outreach.alert(tid, f"test:{outreach._now().timestamp()}", "Alerts for this campaign will arrive here.")
    if "instructions" in changed:
        out["note"] = "every prospect agent reads the new instructions at its next check-in"
    if replan_now:
        out["replanned"] = act(tid, "work_now", "not paused and status in ('new','active','engaged')", actor=actor)
        out["replanned"].pop("campaign_now", None)
    return out
