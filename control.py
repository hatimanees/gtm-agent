"""What the chat agent (and the console) can see and do about a live campaign.
Numbers are always computed from the database here, and bulk actions pick their targets in SQL, so nothing depends on
how many rows a model can read or copy."""
import datetime as dt
import json
import re
import threading
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb

import db
import outreach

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


def snapshot(tid) -> dict:
    """The true state of the campaign right now."""
    t = db.q("select outreach_paused, booking_url, send_blocked from gtm.tenants where id=%s", (tid,))[0]
    w, L, h, now = outreach.window(tid), outreach.limits(tid), outreach.health(tid), outreach._now()
    tz = w["tz"] if w else outreach.TZ.key
    p = db.q("""with t as (select prospect_id, count(*) filter (where direction='out' and channel='email') emails,
                                  count(*) filter (where direction='out') sent, count(*) filter (where direction='in') replies,
                                  bool_or(channel='event' and body like 'Email bounced%%') bounced
                           from gtm.touches where tenant_id=%(t)s group by 1)
                select count(*) total, count(*) filter (where p.status in ('new','active','engaged') and not p.paused) being_worked,
                       count(*) filter (where p.paused and p.status='new' and coalesce(t.sent,0)=0) uploaded_not_started,
                       count(*) filter (where p.paused and not (p.status='new' and coalesce(t.sent,0)=0)) paused_individually,
                       count(*) filter (where t.sent>0) contacted, count(*) filter (where t.emails>0) emailed,
                       count(*) filter (where t.replies>0) replied, count(*) filter (where t.bounced) bounced,
                       count(*) filter (where p.status in ('new','active','engaged') and not p.paused and p.next_action_at<=now()) due_now,
                       min(p.next_action_at) filter (where p.status in ('new','active','engaged') and not p.paused) next_check_in,
                       count(*) filter (where p.sync_error is not null) reply_check_failing,
                       count(*) filter (where p.flag_level='action') need_a_human
                from gtm.prospects p left join t on t.prospect_id=p.id where p.tenant_id=%(t)s""", {"t": tid})[0]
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
    blockers = []
    if t["outreach_paused"]:
        blockers.append("the whole strategy is PAUSED")
    if not h["can_send"]:
        blockers.append(h["problem"])
    if not outreach.is_open(w, now):
        blockers.append(f"outside sending hours until {fmt(outreach.next_open(w, now))} (replies are still answered)")
    warnings = []
    if not blockers and h["problem"]:
        warnings.append(h["problem"])
    if p["emailed"] >= 20 and p["bounced"] / p["emailed"] > 0.05:
        warnings.append(f"{p['bounced']} of {p['emailed']} emailed people bounced ({p['bounced'] / p['emailed']:.0%}); above about 5% hurts the sending domain")
    if p["uploaded_not_started"]:
        warnings.append(f"{p['uploaded_not_started']} uploaded prospects have not been started")
    return {"as_of": fmt(now), "timezone": tz, "sending_now": not blockers and p["being_worked"] > 0, "blockers": blockers, "warnings": warnings,
            "prospects": {**p, "by_status": by_status}, "sent": {**s, "emails_per_day": {r["d"]: r["n"] for r in days}},
            "limits": {**L, "sending_hours": outreach.window_text(w)}, "accounts": {k: h[k] for k in ("email", "linkedin")},
            "booking_url": t["booking_url"]}


# ---------------------------------------------------------------- do

ACTIONS = ("start", "pause", "resume", "instruct", "work_now", "reschedule", "set_status", "set_objective", "set_email", "clear_flag")
STATUSES = ("active", "meeting", "not_interested", "do_not_contact", "completed")


def _skip(p, action, value) -> str | None:
    """Why `action` doesn't apply to this prospect, or None."""
    held = p["paused"] and p["status"] == "new" and not p["contacted"]
    if action == "clear_flag":
        return None if p["flag_level"] else "no flag"
    if p["status"] == "do_not_contact":
        return "do not contact (permanent)"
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
    rate = outreach.pace(tid, w, outreach._now()) * 12
    threading.Thread(target=outreach.tick, daemon=True).start()
    return {"timing": f"{snap['prospects']['due_now']} are due now; the engine works about {rate} prospects an hour, so roughly "
                      f"{max(1, round(snap['prospects']['due_now'] / rate))} hour(s) of sending time. Daily caps still apply."}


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
    cur = db.q("select outreach_paused paused, booking_url, outreach_instructions instructions, send_window, outreach_limits, "
               "unipile_email_account email_account, unipile_linkedin_account linkedin_account from gtm.tenants where id=%s", (tid,))[0]
    new = {}
    if "paused" in kw:
        new["paused"] = bool(kw.pop("paused"))
    if "booking_url" in kw:
        url = kw.pop("booking_url").strip()
        if url and not url.startswith(("https://", "http://")):
            raise ValueError("booking link must start with https://")
        new["booking_url"] = url or None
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
    lim = kw.pop("limits", None)
    if kw:
        raise ValueError(f"unknown setting(s) {list(kw)}")
    if lim:  # validates every value before it writes
        before = outreach.limits(tid)
        after = outreach.set_outreach_limits(tid, **lim)
        audit(tid, actor, "limits", {"old": before, "new": after})
    cols = {"paused": "outreach_paused", "instructions": "outreach_instructions", "email_account": "unipile_email_account",
            "linkedin_account": "unipile_linkedin_account"}
    changed = {k: v for k, v in new.items() if v != cur[k]}
    stmts = [(f"update gtm.tenants set {cols.get(k, k)}=%s where id=%s", (Jsonb(v) if isinstance(v, dict) else v, tid)) for k, v in changed.items()]
    if stmts:
        db.tx(stmts)
        audit(tid, actor, "settings", {k: {"old": cur[k], "new": v} for k, v in changed.items()})
    if {"email_account", "linkedin_account"} & set(changed):
        outreach.health(tid, fresh=True)
    out = {"changed": sorted(changed) + (["limits"] if lim else []), "campaign_now": snapshot(tid)}
    if "instructions" in changed:
        out["note"] = "every prospect agent reads the new instructions at its next check-in"
    if replan_now:
        out["replanned"] = act(tid, "work_now", "not paused and status in ('new','active','engaged')", actor=actor)
        out["replanned"].pop("campaign_now", None)
    return out
