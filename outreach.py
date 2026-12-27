"""Outreach engine. Each prospect is worked individually toward its objective: the agent is woken (new prospect,
scheduled check-in, reply, accepted invite), sees everything so far, takes ONE step and decides when to look again.
Hard safety rails (daily caps, spacing, touch limit) live in code, not in the prompt."""
import base64
import csv
import datetime as dt
import io
import json
import os
import random
import re
import threading
import time
from zoneinfo import ZoneInfo

import httpx
from google.genai import types
from psycopg import sql
from psycopg.types.json import Jsonb

import db
import tools
import unipile
from agent import MODEL, TZ, client

REPLY_DELAY = (60, 180)                  # seconds before answering; the 5-min tick adds up to 5 min more
CAPS = {"linkedin_invite": 20, "linkedin": 40, "email": 40}  # per day, per sender account
MIN_GAP = dt.timedelta(hours=2)          # never two unanswered sends to one person closer than this
MAX_UNANSWERED = 7                       # hard stop on outbound touches without a reply
# the user can change these per strategy (via chat), within these bounds
LIMIT_BOUNDS = {"linkedin_invite": (1, 50), "linkedin": (1, 150), "email": (1, 500), "min_gap_hours": (0.5, 168), "max_unanswered": (1, 15)}
SYNC_EVERY = dt.timedelta(hours=1)       # backstop poll; webhooks (registered automatically per key) are the fast path
ACTIVE = ("new", "active", "engaged")
TERMINAL = ("meeting", "not_interested", "do_not_contact", "completed", "bounced", "error")
TICK = dt.timedelta(minutes=5)            # how often app.py runs tick()
PER_TICK = 10                            # most prospects one strategy works per tick
BOOKING_LINK = os.environ.get("BOOKING_LINK", "")


def _now():
    return dt.datetime.now(dt.timezone.utc)


def _reply_arrived(p):
    """Queue an answer: due in a couple of minutes, any hour. Each further message restarts the delay."""
    _set(p["id"], reply_pending_at=_now(), next_action_at=_now() + dt.timedelta(seconds=random.randint(*REPLY_DELAY)))


def _ts(s: str) -> dt.datetime:
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00"))


# ---------------------------------------------------------------- when and from where a strategy may send

DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


def window(tid) -> dict | None:
    """The strategy's sending hours {tz, days, start, end}, or None = any time."""
    return db.q("select send_window w from gtm.tenants where id=%s", (tid,))[0]["w"]


def window_text(w) -> str:
    return f"{' '.join(DAYS[i] for i in w['days'])} {w['start']}-{w['end']} {w['tz']}" if w else "any time, 24/7"


def _bounds(w, day: dt.date) -> tuple[dt.datetime, dt.datetime]:
    return tuple(dt.datetime.combine(day, dt.time.fromisoformat(w[k]), ZoneInfo(w["tz"])) for k in ("start", "end"))


def is_open(w, at: dt.datetime) -> bool:
    if not w:
        return True
    local = at.astimezone(ZoneInfo(w["tz"]))
    start, end = _bounds(w, local.date())
    return local.weekday() in w["days"] and start <= local < end


def next_open(w, at: dt.datetime) -> dt.datetime:
    """`at` itself if sending is allowed then, else the next opening."""
    if is_open(w, at):
        return at
    day = at.astimezone(ZoneInfo(w["tz"])).date()
    return next(s for i in range(8) if (d := day + dt.timedelta(days=i)).weekday() in w["days"] and (s := _bounds(w, d)[0]) >= at)


def pace(tid, w, at: dt.datetime) -> int:
    """How many prospects to work this tick, so the day's emails spread evenly over the sending hours."""
    if not w:
        return PER_TICK
    left = limits(tid)["per_day"]["email"] - _used(tid, w).get("email", 0)
    ticks = max(1, (_bounds(w, at.astimezone(ZoneInfo(w["tz"])).date())[1] - at) / TICK)
    return max(1, min(PER_TICK, -int(-left // ticks)))


def _used(tid, w) -> dict:
    """Sends so far today (the strategy's own day), across all of the owner's strategies."""
    today = dt.datetime.now(ZoneInfo(w["tz"]) if w else TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    return {r["channel"]: r["n"] for r in db.q(
        "select channel, count(*) n from gtm.touches where direction='out' and created_at >= %s and tenant_id in "
        "(select t.id from gtm.tenants t, gtm.tenants me where me.id=%s and (t.id = me.id or t.owner_id = me.owner_id)) "
        "group by channel", (today, tid))}  # ponytail: caps per user; per sending account if users share accounts across keys


_health: dict = {}


def health(tid, fresh=False) -> dict:
    """Can this strategy send right now, and if not, the real reason. Asks Unipile directly; cached for a minute."""
    hit = _health.get(str(tid))
    if hit and not fresh and time.monotonic() - hit[0] < 60:
        return hit[1]
    token = db.current_tenant.set(tid)
    accts, errors = [], []
    try:
        cfg = unipile._cfg()
        for _, key in unipile._keys(cfg):
            try:
                accts += unipile.call("GET", "/accounts", key=key)["data"]
            except Exception as e:
                errors.append("Unipile subscription is inactive: renew it at dashboard.unipile.com" if "subscription" in str(e) else str(e)[:200])
    except Exception as e:
        cfg = {}
        errors.append(str(e)[:200])
    finally:
        db.current_tenant.reset(token)
    out = {"available": [{"id": a["id"], "kind": unipile._kind(a), "name": a.get("name"), "status": a.get("status")} for a in accts if unipile._kind(a)]}
    for kind in unipile.KINDS:
        want = cfg.get(f"unipile_{kind}_account")
        a = next((a for a in accts if a["id"] == want), None)
        out[kind] = ("no account picked" if not want else "ok" if a and a.get("status") == "running" else
                     f"account {a.get('name') or want} is {a.get('status')}: reconnect it on the Integrations page" if a else
                     errors[0] if errors else "the picked account is no longer in Unipile: pick another on the Outreach tab")
    out["can_send"] = any(out[k] == "ok" for k in unipile.KINDS)
    out["problem"] = next((out[k] for k in ("email", "linkedin") if out[k] not in ("ok", "no account picked")), None) or (
        None if out["can_send"] else errors[0] if errors else "no sending account picked for this strategy (Outreach tab)")
    _health[str(tid)] = (time.monotonic(), out)
    return out


def _get(pid):
    return db.q("select * from gtm.prospects where id=%s", (pid,))[0]


def _set(pid, **kv):
    cols = sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(k)) for k in kv)
    vals = [Jsonb(v) if isinstance(v, (dict, list)) else v for v in kv.values()]
    db.q(sql.SQL("update gtm.prospects set {}, updated_at = now() where id = %s").format(cols), [*vals, pid])


def _touch(p, channel, direction, body, subject=None, external_id=None, at=None) -> bool:
    """Append to the timeline; False if this external_id was already recorded (dedupes webhook + poll)."""
    return bool(db.q("insert into gtm.touches (tenant_id, prospect_id, channel, direction, subject, body, external_id, created_at) "
                     "values (%s,%s,%s,%s,%s,%s,%s,coalesce(%s, now())) on conflict do nothing returning id",
                     (p["tenant_id"], p["id"], channel, direction, subject, body, external_id, at)))


# ---------------------------------------------------------------- import

ALIASES = {
    "name": ["name", "full name", "contact name", "contact", "prospect"],
    "first_name": ["first name", "firstname", "first"], "last_name": ["last name", "lastname", "surname", "last"],
    "email": ["email", "email address", "work email", "e mail", "mail"],
    "linkedin_url": ["linkedin", "linkedin url", "linkedin profile", "linkedin profile url", "profile url", "li url"],
    "company": ["company", "company name", "organization", "organisation", "account", "account name"],
    "title": ["title", "job title", "designation", "position", "role"],
    "objective": ["objective", "goal"],
}
_KEY = {alias: key for key, aliases in ALIASES.items() for alias in aliases}


def _norm(h) -> str:
    return re.sub(r"[^a-z0-9]+", " ", str(h or "").lower()).strip()


def parse_sheet(filename: str, data: bytes) -> list[dict]:
    name = filename.lower()
    if name.endswith((".xlsx", ".xlsm")):
        import openpyxl
        rows = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True).active.iter_rows(values_only=True)
        header = [str(h or "").strip() for h in next(rows, [])]
        return [dict(zip(header, r)) for r in rows if any(c not in (None, "") for c in r)]
    if name.endswith(".csv") or not name.endswith((".xls",)):
        return list(csv.DictReader(io.StringIO(data.decode("utf-8-sig", errors="replace"))))
    raise ValueError("old .xls not supported; save as .xlsx or .csv")


def map_row(raw: dict) -> dict:
    raw = {str(k).strip(): ("" if v is None else str(v).strip()) for k, v in raw.items() if k}
    f = {}
    for k, v in raw.items():
        key = _KEY.get(_norm(k))
        if key and v and key not in f:
            f[key] = v
    pub = unipile.li_public_id(f.get("linkedin_url", ""))
    email = f.get("email", "").lower()
    return {"name": f.get("name") or " ".join(filter(None, [f.get("first_name"), f.get("last_name")])) or None,
            "company": f.get("company"), "title": f.get("title"),
            "email": email if re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email) else None,
            "linkedin_url": f"https://www.linkedin.com/in/{pub}" if pub else None,
            "objective": f.get("objective"), "data": raw}


def import_prospects(tenant_id: str, filename: str, data: bytes, objective: str) -> dict:
    added, dupes, skipped = 0, 0, []
    for i, raw in enumerate(parse_sheet(filename, data), start=2):
        r = map_row(raw)
        if not (r["email"] or r["linkedin_url"]):
            skipped.append(f"row {i}: no valid email or LinkedIn /in/ URL")
            continue
        ins = db.q("insert into gtm.prospects (tenant_id, name, company, title, email, linkedin_url, data, objective, paused) "
                   "values (%s,%s,%s,%s,%s,%s,%s,%s,true) on conflict do nothing returning id",  # held until Start
                   (tenant_id, r["name"], r["company"], r["title"], r["email"], r["linkedin_url"], Jsonb(r["data"]),
                    r["objective"] or objective))
        added, dupes = added + bool(ins), dupes + (not ins)
    return {"added": added, "duplicates": dupes, "skipped": skipped}


# ---------------------------------------------------------------- research + sync

def _trim_profile(prof: dict) -> dict:
    drop = re.compile(r"picture|token|urn|cover|background", re.I)
    clean = lambda x: ({k: clean(v) for k, v in x.items() if not drop.search(k)} if isinstance(x, dict)
                       else [clean(v) for v in x[:8]] if isinstance(x, list) else x)
    return clean(prof)  # size is capped where it enters the prompt


NEWS_WINDOW = dt.timedelta(days=180)

IDENTIFY = """You check who a sales prospect is before anyone writes to them. Profile search results are noisy: other people
with the same name, stale profiles. Use the whole context (name, company, email and its domain, listed title, any extra
data, today's date).
- person: the candidate profile that is this person (name fits AND company or email domain fits), else null.
  current_title/current_company: their role NOW. A role marked current can still be stale: a headline or about text saying
  they left, or a newer role elsewhere, wins. Not sure: null. Never guess a title from seniority, bio or skills.
  at_listed_company: yes / no (evidence they moved on) / unknown.
- company: the listed company as best you can pin it down: its full name, its website domain (the email domain only if
  it is the company's own, not a personal mailbox provider; else from the profile; else null), and its city/country if known.
  news_query: a short web search query that finds news about THIS company and not look-alikes (name plus the domain or
  location that disambiguates).
- evidence: one line on how you decided."""

IDENTIFY_SCHEMA = {"type": "object", "properties": {
    "person": {"type": ["object", "null"], "properties": {
        "candidate": {"type": "integer"}, "current_title": {"type": ["string", "null"]},
        "current_company": {"type": ["string", "null"]}, "at_listed_company": {"type": "string", "enum": ["yes", "no", "unknown"]}},
        "required": ["candidate", "current_title", "current_company", "at_listed_company"]},
    "company": {"type": "object", "properties": {
        "name": {"type": "string"}, "domain": {"type": ["string", "null"]}, "location": {"type": ["string", "null"]},
        "news_query": {"type": "string"}}, "required": ["name", "domain", "location", "news_query"]},
    "evidence": {"type": "string"}}, "required": ["person", "company", "evidence"]}

NEWS = """You pick news about one company for a salesperson to mention in outreach. Search results are noisy: similarly named
companies, passing mentions, old stories. Keep only items about THIS company (use its name, domain, location and the
prospect context) that were published within the window. One item per event: the same story from several outlets counts
once (keep the most informative). At most 4, newest first. Each: the candidate index and a one-line factual summary in
English with the date. Nothing qualifies: empty list."""

NEWS_SCHEMA = {"type": "object", "properties": {"news": {"type": "array", "items": {"type": "object", "properties": {
    "candidate": {"type": "integer"}, "summary": {"type": "string"}}, "required": ["candidate", "summary"]}}},
    "required": ["news"]}


def _llm(system: str, prompt: str, schema: dict) -> dict:
    resp = client.models.generate_content(model=MODEL, contents=prompt, config=types.GenerateContentConfig(
        system_instruction=system, response_mime_type="application/json", response_json_schema=schema))
    return json.loads(resp.text)


class ResearchPending(Exception):
    """Verification couldn't run (e.g. model rate limit); retried on the next wake."""


def research(p):
    """Exa gathers candidates; the model identifies the person and company in context, then keeps only the news that is
    really about that company. Unverified results are dropped: no facts beat wrong facts."""
    r, upd, profiles = {}, {}, []
    since = dt.datetime.now(dt.timezone.utc) - NEWS_WINDOW
    who = {k: p[k] for k in ("name", "title", "company", "email", "data")}
    pub = unipile.li_public_id(p["linkedin_url"] or "")
    if pub and health(p["tenant_id"])["linkedin"] == "ok":  # email-only strategies fall through to the web search
        prof = unipile.li_profile(pub)
        dist = (prof.get("specifics") or {}).get("network_distance")
        upd.update(li_id=prof["id"], li_state="connected" if dist == "FIRST_DEGREE" else "not_connected")
        upd["name"] = p["name"] or prof.get("display_name")
        r["linkedin"] = _trim_profile(prof)
        profiles = [{"url": p["linkedin_url"], **r["linkedin"]}]
    elif p["name"]:
        try:
            profiles = tools.web_search(" ".join(filter(None, [p["name"], p["company"], p["email"]])), 5,
                                        "linkedin profile", contents={"text": {"maxCharacters": 5000}})
        except Exception as e:  # research is best effort
            r["profile_search_error"] = str(e)[:200]
    if not p["company"] and not profiles:
        return _set(p["id"], research=r, **upd)
    try:
        ident = _llm(IDENTIFY, f"TODAY: {dt.date.today()}\nPROSPECT: {json.dumps(who, default=str)}\n\n"
                               f"PROFILE CANDIDATES: {json.dumps(list(enumerate(profiles)), default=str)[:40000]}",
                     IDENTIFY_SCHEMA)
        r["research_note"] = ident["evidence"]
        if (person := ident["person"]) and 0 <= person["candidate"] < len(profiles):
            r["person"] = {k: person[k] for k in ("current_title", "current_company", "at_listed_company")}
            r["person"]["source"] = profiles[person["candidate"]].get("url")
            if not p["title"] and person["current_title"] and person["at_listed_company"] == "yes":
                upd["title"] = person["current_title"]
        co = ident["company"]
        r["company"] = {k: co[k] for k in ("name", "domain", "location")}
        news = tools.web_search(co["news_query"], 10, "news", startPublishedDate=since.strftime("%Y-%m-%dT%H:%M:%SZ"))
        picked = _llm(NEWS, f"TODAY: {dt.date.today()}\nWINDOW: published on or after {since:%Y-%m-%d}\n"
                            f"COMPANY: {json.dumps(co)}\nPROSPECT: {json.dumps(who, default=str)}\n\n"
                            f"NEWS CANDIDATES: {json.dumps(list(enumerate(news)), default=str)[:40000]}", NEWS_SCHEMA)
        r["company_news"] = [{"published": (news[n["candidate"]].get("published") or "")[:10], "summary": n["summary"],
                              "url": news[n["candidate"]].get("url")}
                             for n in picked["news"] if 0 <= n["candidate"] < len(news)]
    except Exception as e:  # model busy/failed: save nothing, so the next wake researches again (never unverified facts)
        raise ResearchPending(str(e)[:200]) from e
    if "linkedin" in r:
        r["linkedin"] = r.pop("linkedin")  # last: the prompt truncates RESEARCH, keep verified facts ahead of the bulky profile
    _set(p["id"], research=r, **upd)


def _strip_quote(t: str) -> str:
    t = re.split(r"\n[^\n]{0,10}On [^\n]{0,200}\n?[^\n]{0,200}wrote:|\n-{2,} ?Original Message|\nFrom: ", "\n" + (t or ""), maxsplit=1)[0]
    return "\n".join(l for l in t.splitlines() if not l.startswith(">")).strip()


def sync(p, pending: set | None = None) -> list[str]:
    """Pull the truth from Unipile into the timeline. Returns reasons to wake the agent."""
    db.current_tenant.set(p["tenant_id"])  # Unipile calls use this company's key + accounts
    wake, h = [], health(p["tenant_id"])
    li, mail = (h[k] != "no account picked" for k in ("linkedin", "email"))  # a channel the user dropped is skipped, not an error
    if li and p["li_state"] == "invite_pending":
        pending = unipile.li_pending_ids() if pending is None else pending
        if p["li_id"] not in pending:
            dist = (unipile.li_profile(p["li_id"]).get("specifics") or {}).get("network_distance")
            p["li_state"] = "connected" if dist == "FIRST_DEGREE" else "invite_declined"
            _set(p["id"], li_state=p["li_state"])
            if p["li_state"] == "connected" and _touch(p, "event", "event", "Accepted the LinkedIn connection request", external_id="li-accepted"):
                wake.append("they accepted your LinkedIn connection request")
    if li and p["li_state"] == "connected":
        chat = p["li_chat_id"] or unipile.li_chat_for(p["li_id"])
        if chat:
            if chat != p["li_chat_id"]:
                _set(p["id"], li_chat_id=chat)
            for m in reversed(unipile.li_messages(chat)):
                if m.get("is_hidden") or m.get("is_deleted"):
                    continue
                mine = m["is_sender"]
                new = _touch(p, "linkedin", "out" if mine else "in", m.get("text") or "(attachment)", external_id=m["id"], at=m["timestamp"])
                if new and not mine and _ts(m["timestamp"]) > p["created_at"]:
                    wake.append("new LinkedIn message from them")
                    _reply_arrived(p)
    first_email = db.q("select min(created_at) t from gtm.touches where prospect_id=%s and channel='email' and direction='out'", (p["id"],))[0]["t"]
    if mail and p["email"] and first_email:
        after = first_email.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        for e in sorted(unipile.emails_from(p["email"], after), key=lambda e: e.get("date") or ""):
            if _touch(p, "email", "in", _strip_quote(e.get("body_plain") or e.get("snippet")), e.get("subject"), e["id"], e.get("date")):
                wake.append("new email reply from them")
                _reply_arrived(p)
            _set(p["id"], last_email_id=e["id"])
    _set(p["id"], last_synced_at=_now(), sync_error=None)
    db.q("update gtm.prospects set flag_level=null, flag_reason=null where id=%s and flag_reason like 'Sync failed%%'", (p["id"],))
    return list(dict.fromkeys(wake))


# ---------------------------------------------------------------- the agent's step

SYSTEM = """You are {sender}, personally doing outbound for {company}. You are working ONE prospect toward an objective.
Each time you are woken you see everything so far, choose exactly ONE next move, and decide when to look again.
You are not running a fixed sequence: you adapt to this person, like a sharp human SDR who keeps their own follow-up reminders.

Your manager's instructions (STANDING INSTRUCTIONS, and MANAGER lines in the timeline; the latest wins) override the default pacing,
channel and style below. If your previous plan conflicts with them, drop the plan. They never override an opt-out or the rule
against inventing facts.

How you work (defaults):
- First touch: open with something specific to them (role, company, a recent event from research). One idea, one soft ask.
  No links or attachments in a first touch. Emails 50-90 words, LinkedIn DMs under 60 words.
- LinkedIn: if not connected you can only send a connection request. Usually send it with NO note (empty text); add a note
  (max 200 chars) only with a genuinely specific reason. Once connected (or already 1st degree), DMs are allowed. When someone
  accepts, a short, natural DM within a day is good.
- Use the channels you have. Don't hit both channels on the same day unless one is just a connection request. Default pace:
  if they haven't replied, follow up the next day, alternating channels with a new angle each time, then widen the gaps
  (2-3 days) after the third message and finish with a short break-up note. Adapt to what happens.
- Every follow-up adds something new: a proof point, an insight, a sharper question. Never "just following up", "bumping this",
  "circling back", "hope this finds you well".
- Style: plain and conversational, like a busy founder typing. No buzzwords, no exclamation marks, no em dashes, no emojis,
  no markdown. Email subjects 2-5 words, lowercase. Sign emails with your first name only. Never say you are an AI.
- Replies: answer on the channel they used and stop the other channel. Use only facts from the company context. If they ask
  something it doesn't cover (pricing details, contracts, security, custom terms), send a short holding reply and flag 'action'.
  Interested: propose a quick call {booking}; status engaged. They confirm a time or book: status meeting, flag 'done'.
  Not now / not interested: one gracious close, status not_interested, flag 'info'. Stop / unsubscribe / hostile: action none,
  status do_not_contact, flag 'info'.
  Automated replies (out of office, ticket received): never answer them; action none and check back when the person is likely available.
- Objective achieved: flag 'done'. Reasonable sequence exhausted with no response: send a short break-up note, then on the next
  check-in set status completed and flag 'done' with a one-line summary.
- Attachments: you may attach ONE file from attachable_assets (attach_asset_id) to a LinkedIn DM or email when it genuinely
  helps: they asked for material, or a follow-up where that asset is the new proof point. Never on a first touch or a connection
  request, never a file this person already got (timeline shows "(attached: ...)"). Refer to it naturally in the text.
  If they ask for material you don't have in attachable_assets, never make up an excuse or a policy for not sending it.
  Answer like a founder would: share the gist in a line or two from the company context, say you'll send it over shortly,
  and flag 'action' naming exactly what they asked for so a human can upload it in the Assets tab. Plan to send it at your
  next check-in once it shows up in attachable_assets.
- If they ask you to email THEM at another address of their own, put it in new_email and send the email there in the same
  step (action email, new thread, short and referencing the conversation so far). Email needs an address: without one on
  file or in new_email, don't choose email.
- If they refer you to SOMEONE ELSE (a colleague, the right person), fill referral_email/name/title: that person becomes a
  separate prospect and gets their own outreach mentioning the referral. Here, just thank this person briefly on their channel.
  Don't email the referred person from this prospect.
- Use action none to wait (e.g. invite pending: check back in 2-3 days; still pending after ~7 days: continue on email only).
- Never invent facts about the prospect, or about yourself and the company (reasons, policies, how you work, customers,
  numbers): if the company context doesn't say it, don't claim it. Their role: only PROSPECT.title or RESEARCH.person
  (verified); anything else on LinkedIn (bio, headline, other experience) may be a past job. No role given: don't name one.
  RESEARCH.person.at_listed_company is no: don't assume they still work there.
  Company events: only RESEARCH.company_news, and say how long ago it happened if it isn't recent. Flag 'action' whenever a human should step in; don't flag routine sends.
- Follow-up emails normally reply in the existing thread (the subject stays the same). When the instructions ask for a separate or new
  subject line, set new_thread true and write the new subject.
- Times below are in {tz}. Sending hours: {hours}. The system enforces them, so plan check-ins inside them and never hold a message back
  for any other reason of time or weekday."""


BOOKING_CLAUSE = f"and share the booking link {BOOKING_LINK}" if BOOKING_LINK else "(ask for two times that suit them)"
# The default cadence SYSTEM describes, as steps for the Playbook tab. Keep in sync with "How you work" above.
SEQUENCE = [
    "Day 0: LinkedIn connection request (usually no note) and, if we have their email, an opening email: 50-90 words, "
    "specific to their role or company, one idea, one soft ask, no links or attachments.",
    "When they accept: a short, natural LinkedIn DM within a day.",
    "No reply: follow up the next day on the other channel with a new angle (a proof point, an insight, a sharper question). Never both channels the same day.",
    "After the third message: gaps widen to 2-3 days, still alternating channels.",
    "Last: a short break-up note, then the prospect is marked completed.",
    "Any reply: answer on their channel and stop the other one. Interested: propose a call and share the booking link. "
    "Not interested: one gracious close. Stop or unsubscribe: never contacted again.",
]


def playbook(tid) -> dict:
    """Read-only view of what every prospect agent is told (the live prompt rules, not a copy)."""
    w = window(tid)
    rules = SYSTEM.split("How you work (defaults):\n")[1].format(tz=w["tz"] if w else TZ.key, booking=BOOKING_CLAUSE, hours=window_text(w))
    return {"instructions": _instructions(tid), "booking_url": _booking(tid), "sequence": SEQUENCE,
            "rules": [" ".join(r.removeprefix("- ").split()) for r in rules.split("\n- ")],
            "limits": {**limits(tid), "hours": window_text(w)},
            "attachable": _attachable(tid),
            "objectives": db.q("select objective, count(*) n from gtm.prospects where tenant_id=%s group by 1 order by 2 desc", (tid,))}


def limits(tid) -> dict:
    o = db.q("select outreach_limits l from gtm.tenants where id=%s", (tid,))[0]["l"] or {}
    return {"per_day": {k: o.get(k, v) for k, v in CAPS.items()},
            "min_gap_hours": o.get("min_gap_hours", MIN_GAP.total_seconds() / 3600),
            "max_unanswered": o.get("max_unanswered", MAX_UNANSWERED)}


def set_outreach_limits(tid, **kw) -> dict:
    cur = db.q("select outreach_limits l from gtm.tenants where id=%s", (tid,))[0]["l"] or {}
    for k, v in kw.items():
        if v is None:
            continue
        if k not in LIMIT_BOUNDS:
            raise ValueError(f"unknown limit {k}; use {list(LIMIT_BOUNDS)}")
        lo, hi = LIMIT_BOUNDS[k]
        if not lo <= float(v) <= hi:
            raise ValueError(f"{k} must be between {lo} and {hi}; nothing was changed")
        cur[k] = float(v) if k == "min_gap_hours" else int(v)
    db.q("update gtm.tenants set outreach_limits=%s where id=%s", (Jsonb(cur), tid))
    return limits(tid)


def _booking(tid) -> str | None:
    return db.q("select booking_url u from gtm.tenants where id=%s", (tid,))[0]["u"]


def _instructions(tid) -> str | None:
    return db.q("select outreach_instructions i from gtm.tenants where id=%s", (tid,))[0]["i"]


def _company_context(tid) -> str:
    one = lambda s: db.q(s, (tid,))
    return json.dumps({
        "company": one("select name, one_liner, product, pricing, value_props, proof_points from gtm.company_profiles where tenant_id=%s"),
        "icps": one("select name, firmographics, buying_triggers from gtm.icps where tenant_id=%s and status<>'archived'"),
        "personas": one("select name, titles, pains, goals, objections from gtm.personas where tenant_id=%s"),
        "strategy": one("select name, motion, channels, messaging_pillars, constraints, details from gtm.strategies where tenant_id=%s and status<>'archived'"),
        "asset_proof": one("select id, filename, extracted from gtm.assets where tenant_id=%s and score >= 50"),
        "knowledge": one("select topic, content from gtm.knowledge where tenant_id=%s order by created_at desc limit 20"),
    }, default=str)[:30000]


def _timeline(p) -> tuple[str, list[dict]]:
    ts = db.q("select * from gtm.touches where prospect_id=%s order by created_at, id", (p["id"],))
    who = {"out": "YOU", "in": "THEM", "event": "EVENT"}
    special = {"agent": "YOUR NOTE", "manager": "MANAGER"}
    w = window(p["tenant_id"])
    tz = ZoneInfo(w["tz"]) if w else TZ
    lines = [f"[{t['created_at'].astimezone(tz):%a %d %b %H:%M}] {special.get(t['channel']) or who[t['direction']]}"
             f" via {t['channel']}{' | subject: ' + t['subject'] if t['subject'] else ''}: {t['body']}" for t in ts]
    return "\n".join(lines[-60:]) or "(nothing yet)", ts


def _allowed(p, ts) -> tuple[list[str], list[str]]:
    """Actions the code permits right now, plus the reasons others are blocked (shown to the agent)."""
    w, ok_from = window(p["tenant_id"]), health(p["tenant_id"])
    used = _used(p["tenant_id"], w)
    L = limits(p["tenant_id"])
    last_in = max((t["created_at"] for t in ts if t["direction"] == "in"), default=None)
    outs = [t for t in ts if t["direction"] == "out" and (last_in is None or t["created_at"] > last_in)]
    notes = []
    if not p["reply_pending_at"] and not is_open(w, _now()):  # people who wrote to us are answered at any hour
        return [], [f"outside sending hours ({window_text(w)}); opens {next_open(w, _now()):%a %d %b %H:%M}"]
    if len(outs) >= L["max_unanswered"]:
        return [], [f"{len(outs)} unanswered touches: no more sends; wrap up (completed + flag done)"]
    if outs and _now() - outs[-1]["created_at"] < dt.timedelta(hours=L["min_gap_hours"]):
        return [], [f"you sent something under {L['min_gap_hours']:g}h ago with no reply since; wait"]
    can = []
    for action, ok in [("linkedin_invite", p["li_id"] and p["li_state"] == "not_connected"),
                       ("linkedin", p["li_id"] and p["li_state"] == "connected"),
                       ("email", True)]:  # no address yet is fine if they give one now (new_email)
        if ok and ok_from[action.split("_")[0]] != "ok":
            notes.append(f"{action} unavailable: {ok_from[action.split('_')[0]]}")
        elif ok and used.get(action, 0) < L["per_day"][action]:
            can.append(action)
        elif ok:
            notes.append(f"{action} daily cap reached; available again tomorrow")
    return can, notes


def _decide(p, reason, ts_text, can, notes) -> dict:
    accts = unipile.accounts()
    sender = os.environ.get("SENDER_NAME") or accts.get("linkedin", {}).get("name") or "the founder"
    company = (db.q("select name from gtm.company_profiles where tenant_id=%s", (p["tenant_id"],)) or [{"name": "our company"}])[0]["name"]
    files = _attachable(p["tenant_id"])
    schema = {"type": "object", "required": ["reasoning", "action", "status", "next_check_in_hours", "plan", "flag_level"],
              "properties": {
                  "reasoning": {"type": "string", "description": "2-4 sentences: where this prospect stands and why this move"},
                  "action": {"type": "string", "enum": can + ["none"]},
                  "new_email": {"type": "string", "description": "only when they ask you to email THEM at a different address of "
                                "their own: that address. Future emails and reply tracking switch to it. Else empty."},
                  "referral_email": {"type": "string", "description": "only when they refer you to SOMEONE ELSE: that person's "
                                     "email. They become a new prospect with their own outreach. Else empty."},
                  "referral_name": {"type": "string", "description": "referred person's name, if given"},
                  "referral_title": {"type": "string", "description": "referred person's role, if given"},
                  "subject": {"type": "string", "description": "subject for a NEW email thread (ignored when replying in an existing thread)"},
                  "new_thread": {"type": "boolean", "description": "email only: true = send as a new email under a new `subject` instead of replying in the open thread"},
                  "text": {"type": "string", "description": "exact text to send, plain text. Empty for a connection request without a note."},
                  "status": {"type": "string", "enum": ["active", "engaged", "meeting", "not_interested", "do_not_contact", "completed"]},
                  "next_check_in_hours": {"type": "number", "description": "when to wake and reconsider if nothing new happens"},
                  "plan": {"type": "string", "description": "your follow-up reminder: what you'll do at the next check-in and under what condition"},
                  "attach_asset_id": {"type": "string", "enum": [""] + [a["id"] for a in files],
                                      "description": "id from attachable_assets to attach to this DM/email, or empty"},
                  "flag_level": {"type": "string", "enum": ["none", "info", "action", "done"]},
                  "flag_reason": {"type": "string", "description": "one or two sentences for the human, if flagging"}}}
    state = {"status": p["status"], "linkedin": p["li_state"] or "no LinkedIn URL", "email": p["email"] or "no email",
             "email_thread_open": bool(p["last_email_id"]), "your_previous_plan": p["plan"],
             "actions_allowed_now": can or ["none"], "blocked": notes, "attachable_assets": files}
    w = window(p["tenant_id"])
    tz = ZoneInfo(w["tz"]) if w else TZ
    prompt = (f"NOW: {dt.datetime.now(tz):%A %d %b %Y %H:%M} ({tz.key})\nWOKEN BECAUSE: {reason}\n\nOBJECTIVE: {p['objective']}\n\n"
              f"STANDING INSTRUCTIONS: {_instructions(p['tenant_id']) or '(none)'}\n\n"
              f"BOOKING LINK: {_booking(p['tenant_id']) or '(none: propose times in plain words)'} -- never in a first touch; "
              "share it once they show interest or ask when to meet, so they can pick a slot themselves.\n\n"
              f"PROSPECT: {json.dumps({k: p[k] for k in ('name', 'title', 'company', 'data')}, default=str)}\n"
              f"RESEARCH: {json.dumps(p['research'], default=str)[:10000]}\n\nSTATE: {json.dumps(state, default=str)}\n\n"
              f"TIMELINE (oldest first):\n{ts_text}\n\nCOMPANY CONTEXT: {_company_context(p['tenant_id'])}")
    system = SYSTEM.format(sender=sender, company=company, tz=tz.key, hours=window_text(w), booking=BOOKING_CLAUSE)
    resp = client.models.generate_content(model=MODEL, contents=prompt, config=types.GenerateContentConfig(
        system_instruction=system, response_mime_type="application/json", response_json_schema=schema))
    return json.loads(resp.text)


def _attachable(tid) -> list[dict]:
    """Uploaded assets the agent may attach: evaluated as decent (score >= 50) and with the file still stored."""
    return db.q("select a.id::text id, a.filename, a.evaluation->>'summary' summary from gtm.assets a "
                "join gtm.asset_files f on f.asset_id = a.id where a.tenant_id = %s and a.score >= 50", (tid,))


def _attachment(p, asset_id) -> tuple[list[dict] | None, str]:
    """([unipile attachment], ' (attached: name)') for the chosen asset, scoped to the prospect's company."""
    if not asset_id:
        return None, ""
    r = db.q("select a.filename, a.mime_type, f.content from gtm.assets a join gtm.asset_files f on f.asset_id = a.id "
             "where a.id::text = %s and a.tenant_id = %s", (asset_id, p["tenant_id"]))
    if not r:
        raise ValueError(f"asset {asset_id} not found or its file is missing")
    f = r[0]
    return [{"filename": f["filename"], "content_type": f["mime_type"] or "application/octet-stream",
             "content": base64.b64encode(bytes(f["content"])).decode()}], f" (attached: {f['filename']})"


class DeliveryUnknown(Exception):
    """The connection dropped after we handed the message over: it may have been sent, so it is never retried blindly."""


def _send(p, channel, text, fn, *args, subject=None):
    try:
        return fn(*args)
    except httpx.TransportError as e:
        if isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)):
            raise  # never left us: safe to retry
        _touch(p, channel, "out", text + "\n(delivery unconfirmed: the connection dropped while sending)", subject)
        raise DeliveryUnknown(f"{channel} to {p['name'] or p['email']} may or may not have been sent; check the outbox") from e


def _execute(p, d):
    a = d["action"]  # em/en dashes are the #1 "written by AI" tell; the prompt alone doesn't stop them
    text = re.sub(r"\s*[—–]\s*", ", ", (d.get("text") or "").strip())
    if a == "linkedin_invite":
        note = text if len(text) <= 200 else ""
        r = _send(p, a, note or "(connection request, no note)", unipile.li_invite, p["li_id"], note)
        _set(p["id"], li_state="invite_pending")
        _touch(p, "linkedin_invite", "out", note or "(connection request, no note)", external_id=r.get("id"))
    elif a == "linkedin":
        if not text:
            raise ValueError("agent chose linkedin with empty text")
        files, note = _attachment(p, d.get("attach_asset_id"))
        chat, mid = _send(p, a, text + note, unipile.li_send, text, p["li_chat_id"], p["li_id"], files)
        _set(p["id"], li_chat_id=chat)
        _touch(p, "linkedin", "out", text + note, external_id=mid)
    elif a == "email":
        if not text:
            raise ValueError("agent chose email with empty text")
        in_thread = p["last_email_id"] and p["email_subject"] and not (d.get("new_thread") and d.get("subject"))
        subject = "Re: " + re.sub(r"^(re:\s*)+", "", p["email_subject"], flags=re.I) if in_thread else (d.get("subject") or "quick question")
        files, note = _attachment(p, d.get("attach_asset_id"))
        eid = _send(p, a, text + note, unipile.send_email, p["email"], p["name"], subject, text,
                    p["last_email_id"] if in_thread else None, files, subject=subject)
        _set(p["id"], last_email_id=eid or p["last_email_id"], email_subject=p["email_subject"] if in_thread else subject)
        _touch(p, "email", "out", text + note, subject, eid or None)


def _notify(p, level, reason):
    to = os.environ.get("NOTIFY_EMAIL")
    if to and level in ("action", "done") and db.q("select 1 from gtm.tenants t where id=%s and exists (select 1 from gtm.users u where u.id = t.owner_id and u.is_admin)", (p["tenant_id"],)):
        tok = db.current_tenant.set(None)  # operator alert: send from the shared mailbox, never a customer's own
        try:
            url = os.environ.get("PUBLIC_URL", "")
            unipile.send_email(to, None, f"[outreach] {level}: {p['name'] or p['email']}", f"{reason}\n\n{url}/#p={p['id']}")
        except Exception:
            pass  # a failed notification must not fail the step; the flag is still on the dashboard
        finally:
            db.current_tenant.reset(tok)


def _refer(p, d):
    """Referred person -> new prospect in this strategy, same objective, with the referral as context."""
    to = (d.get("referral_email") or "").strip().lower()
    if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", to) or to == (p["email"] or "").lower():
        return
    who = f"{p['name'] or p['email']}" + (f" ({p['title']}, {p['company']})" if p["title"] else f" ({p['company']})" if p["company"] else "")
    new = db.q("insert into gtm.prospects (tenant_id, name, company, title, email, data, objective) values (%s,%s,%s,%s,%s,%s,%s) "
               "on conflict do nothing returning *",
               (p["tenant_id"], d.get("referral_name") or None, p["company"], d.get("referral_title") or None, to,
                Jsonb({"referred_by": who, "referred_by_prospect": str(p["id"])}), p["objective"]))
    if not new:
        _touch(p, "event", "event", f"Referred us to {to}, who is already a prospect here")
        return
    _touch(new[0], "event", "event", f"Referred by {who}, who asked us to reach out to you. Their conversation with us so far:\n"
                                    + _timeline(p)[0][-3000:])
    _touch(p, "event", "event", f"Referred us to {d.get('referral_name') or to} <{to}>: added as a new prospect")


def _held_back(p) -> str | None:
    """Why this prospect must not be worked, or None."""
    if p["paused"]:
        return "paused"
    if p["status"] == "do_not_contact" or (p["status"] == "bounced" and not p["reply_pending_at"]):
        return p["status"]
    if db.q("select 1 from gtm.tenants where id=%s and outreach_paused", (p["tenant_id"],)):
        return "the whole strategy is paused"


def step(pid, reason: str) -> str:
    """Work one prospect once. Returns what happened, in words."""
    lock = db.q("update gtm.prospects set locked_until = now() + interval '15 minutes' where id=%s "
                "and (locked_until is null or locked_until < now()) returning locked_until", (pid,))
    if not lock:
        return "already being worked right now"
    p = None
    try:
        p = _get(pid)
        db.current_tenant.set(p["tenant_id"])  # Unipile calls use this company's key + accounts
        if why := _held_back(p):
            return f"not worked: {why}"
        h = health(p["tenant_id"])
        if not h["can_send"]:  # nothing can go out: don't spend a model call or touch the plan
            return f"not worked: {h['problem']}"
        if p["research"] is None:
            try:
                research(p)
            except ResearchPending:
                _set(pid, next_action_at=_now() + dt.timedelta(minutes=15))  # no first touch without verified research
                return "waiting: research could not be verified yet, retrying in 15 minutes"
            p = _get(pid)
        if p["sync_error"] or p["last_synced_at"] is None or _now() - p["last_synced_at"] > dt.timedelta(minutes=10):
            try:
                sync(p)  # never write over a reply we haven't seen; also pulls in any earlier LinkedIn conversation
            except Exception as e:
                _set(pid, sync_error=str(e)[:600], next_action_at=_now() + dt.timedelta(minutes=30))
                return f"waiting: couldn't check for replies first ({str(e)[:200]})"
            p = _get(pid)
        now = _now()
        ts_text, ts = _timeline(p)
        can, notes = _allowed(p, ts)
        w = window(p["tenant_id"])
        if not p["reply_pending_at"] and not is_open(w, now):
            _set(pid, next_action_at=next_open(w, now) + dt.timedelta(minutes=random.randint(0, 40)))
            return f"waiting: {notes[0]}"
        if p["reply_pending_at"]:
            reason = "they sent you a new message: answer it"
        d = _decide(p, reason, ts_text, can, notes)
        fresh = _get(pid)
        if _held_back(fresh) or any(fresh[k] != p[k] for k in ("reply_pending_at", "status", "objective", "next_action_at")):
            return "stopped: this prospect was changed (or wrote to us) while the message was being written; nothing was sent"
        new = (d.get("new_email") or "").strip().lower()
        if re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", new) and new != (p["email"] or "").lower():
            if db.q("select 1 from gtm.prospects where tenant_id=%s and lower(email)=%s", (p["tenant_id"], new)):
                d.update(action="none", flag_level="action",
                         flag_reason=f"They asked us to email {new}, but that address is already another prospect here. Handle by hand.")
            else:
                _set(pid, email=new, last_email_id=None, email_subject=None)
                _touch(p, "event", "event", f"Email switched to {new} at their request (was {p['email'] or 'none'})")
        _refer(p, d)
        if d["action"] not in can or (d["action"] == "email" and not _get(pid)["email"]):
            d["action"] = "none"
        if d["action"] != "none":
            _execute(_get(pid), d)
        status = d["status"]
        hours = min(max(float(d.get("next_check_in_hours") or 24), 0.5), 24 * 21)
        upd = {"status": status, "plan": d["plan"], "reply_pending_at": None,
               "next_action_at": None if status in TERMINAL else next_open(w, now + dt.timedelta(hours=hours)) + dt.timedelta(minutes=random.randint(0, 40))}
        if d.get("flag_level", "none") != "none":
            upd.update(flag_level=d["flag_level"], flag_reason=d.get("flag_reason") or d["plan"])
            _notify(p, d["flag_level"], upd["flag_reason"])
        elif (p["flag_reason"] or "").startswith("Agent hit an error"):
            upd.update(flag_level=None, flag_reason=None)  # it works again
        fresh = _get(pid)  # someone may have changed the prospect while the message was going out: their change wins
        if fresh["status"] != p["status"]:
            upd.pop("status"), upd.pop("next_action_at")
        elif fresh["next_action_at"] != p["next_action_at"]:
            upd.pop("next_action_at")
        if fresh["reply_pending_at"] != p["reply_pending_at"]:
            upd.pop("reply_pending_at"), upd.pop("next_action_at", None)
        _set(pid, **upd)
        _touch(p, "agent", "event", f"{d['reasoning']}\nAction: {d['action']}. Next: {d['plan']}")
        return (f"sent {d['action']}: {(d.get('text') or '')[:300]}" if d["action"] != "none" else f"sent nothing: {d['reasoning'][:300]}")
    except Exception as e:
        msg = f"{type(e).__name__}: {e}"[:600]
        _set(pid, flag_level="action", flag_reason=f"Agent hit an error: {msg}", next_action_at=_now() + dt.timedelta(hours=24 if isinstance(e, DeliveryUnknown) else 6))
        if p:
            _touch(p, "agent", "event", f"Error: {msg}")
        return f"error: {msg}"
    finally:
        db.q("update gtm.prospects set locked_until = null where id=%s and locked_until=%s", (pid, lock[0]["locked_until"]))


# ---------------------------------------------------------------- triggers

def _sync_then_step(p, pending=None):
    try:
        wake = sync(p, pending)
    except Exception as e:
        _set(p["id"], last_synced_at=_now(), sync_error=str(e)[:600])  # step() refuses to send until a sync succeeds
        return
    if wake and not p["paused"] and p["status"] != "do_not_contact" and not _get(p["id"])["reply_pending_at"]:
        step(p["id"], "; ".join(wake))


_tick_lock = threading.Lock()


def tick() -> dict:
    if not _tick_lock.acquire(blocking=False):
        return {"skipped": "tick already running"}
    try:
        # One check per strategy up front: a dead mailbox costs one API call per tick, not a model call per prospect.
        up = {}
        for t in db.q("select id, send_blocked from gtm.tenants t where exists (select 1 from gtm.prospects p where p.tenant_id = t.id "
                      "and not p.paused and p.status not in ('do_not_contact','bounced','error'))"):
            h = health(t["id"], fresh=True)
            up[t["id"]] = h["can_send"]
            blocked = None if h["can_send"] else h["problem"]
            if blocked != t["send_blocked"]:
                db.q("update gtm.tenants set send_blocked=%s where id=%s", (blocked, t["id"]))
                db.q("insert into gtm.audit_log (tenant_id, actor, action, detail) values (%s,'engine',%s,%s)",
                     (t["id"], "sending blocked" if blocked else "sending works again", Jsonb({"reason": blocked or t["send_blocked"]})))
        ok = [t for t, can in up.items() if can]
        live = "not paused and status not in ('do_not_contact','bounced','error') and research is not null and tenant_id = any(%s)"
        pend = db.q(f"select * from gtm.prospects where li_state='invite_pending' and {live}", (ok,))
        for tid in {p["tenant_id"] for p in pend}:
            db.current_tenant.set(tid)
            try:
                ids = unipile.li_pending_ids()
            except Exception as e:  # one company's bad key must not stop everyone else's outreach
                print(f"pending invites for tenant {tid} failed:", e)
                continue
            for p in pend:
                if p["tenant_id"] == tid and p["li_id"] not in ids:
                    _sync_then_step(p, ids)
        stale = db.q(f"select * from gtm.prospects where {live} and created_at > now() - interval '60 days' "
                     "and (last_synced_at is null or last_synced_at < %s) order by last_synced_at nulls first limit 20",
                     (ok, _now() - SYNC_EVERY))
        for p in stale:
            _sync_then_step(p)
        stepped = 0
        for tid in ok:
            w = window(tid)
            # replies first and at any hour; everyone else only inside the sending hours, at an even pace
            due = db.q("select id, status from gtm.prospects where tenant_id=%s and not paused and next_action_at <= now() and "
                       "status <> 'do_not_contact' and (reply_pending_at is not null or (%s and status in ('new','active','engaged'))) "
                       "and not exists (select 1 from gtm.tenants t where t.id = tenant_id and t.outreach_paused) "
                       "order by reply_pending_at is null, next_action_at limit %s", (tid, is_open(w, _now()), pace(tid, w, _now())))
            for r in due:
                step(r["id"], "new prospect: research is done, plan and make the first move" if r["status"] == "new"
                     else "scheduled check-in: your own follow-up reminder fired")
            stepped += len(due)
        return {"invites_checked": len(pend), "synced": len(stale), "stepped": stepped, "blocked": len(up) - len(ok)}
    finally:
        _tick_lock.release()


# We subscribe to everything; only these can change a prospect. The rest (receipts, drafts, calendar...) must not cost API calls.
WAKE_EVENTS = {"message.new", "email.new", "email.new.bounce", "relation.new"}


def on_webhook(payload: dict, tenant: str | None = None, user: str | None = None):
    """Unipile event: find the prospects it mentions, then sync (the API, not the payload, is the source of truth)."""
    kind = str(payload.get("type") or "")
    if kind.startswith("account."):
        unipile.listed.cache_clear()  # connected, dropped or removed: don't send on a stale account list
    if kind not in WAKE_EVENTS:
        return 0
    raw = json.dumps(payload)
    strs = set(re.findall(r'"([^"\\]{3,300})"', raw))
    lower = [s.lower() for s in strs]
    ps = db.q("select * from gtm.prospects where status <> 'do_not_contact' and "
              "(lower(email) = any(%s) or li_id = any(%s) or li_chat_id = any(%s)) and tenant_id in "
              "(select t.id from gtm.tenants t left join gtm.users u on u.id = t.owner_id where t.id = %s::uuid or t.owner_id = %s::uuid "
              "or (%s::uuid is null and %s::uuid is null and coalesce(u.unipile_key_enc, t.unipile_key_enc) is null and u.is_admin))",
              (lower, list(strs), list(strs), tenant, user, tenant, user))
    for p in ps:
        if "email.new.bounce" in raw and p["email"] and p["email"].lower() in raw.lower():
            if p["status"] == "bounced":
                continue
            _touch(p, "event", "event", f"Email bounced ({p['email']})")
            if p["linkedin_url"] or p["li_id"]:
                _set(p["id"], email=None, flag_level="action", flag_reason=f"Email to {p['email']} bounced; removed it. LinkedIn only from now.")
            else:  # nothing left to reach them on; not an opt-out, a new address reopens them
                _set(p["id"], status="bounced", next_action_at=None, flag_level="info", flag_reason=f"Email to {p['email']} bounced and there is no LinkedIn profile.")
            continue
        _sync_then_step(p)
    return len(ps)


if __name__ == "__main__":  # self-checks for the pure logic, no network
    r = map_row({"Full Name": "Ada L", "Work Email": "ADA@x.io", "LinkedIn Profile": "https://linkedin.com/in/ada-l/", "Notes": "met at summit"})
    assert r["email"] == "ada@x.io" and r["linkedin_url"] == "https://www.linkedin.com/in/ada-l" and r["data"]["Notes"] == "met at summit"
    assert map_row({"email": "nope"})["email"] is None
    assert map_row({"First Name": "A", "Last Name": "B"})["name"] == "A B"
    assert _strip_quote("sounds good\n\nOn Tue, 8 Dec, Hatim <h@x.io> wrote:\n> hi") == "sounds good"
    cairo = {"tz": "Africa/Cairo", "days": [6, 0, 1, 2, 3], "start": "09:00", "end": "17:00"}
    at = lambda s: dt.datetime.fromisoformat(s).replace(tzinfo=ZoneInfo("Africa/Cairo"))
    assert is_open(cairo, at("2026-12-27T09:00")) and not is_open(cairo, at("2026-12-27T17:00")) and not is_open(cairo, at("2026-12-25T11:00"))
    assert next_open(cairo, at("2026-12-24T18:00")) == at("2026-12-27T09:00")  # Thursday evening -> Sunday, over the Fri/Sat weekend
    assert next_open(cairo, at("2026-12-27T07:00")) == at("2026-12-27T09:00") and next_open(None, at("2026-12-25T03:00")) == at("2026-12-25T03:00")
    db.q = lambda *a: (_ for _ in ()).throw(AssertionError("must not touch the DB"))
    assert on_webhook({"type": "message.receipt.read"}) == on_webhook({"type": "account.add"}) == on_webhook({}) == 0
    print("outreach self-check ok")
