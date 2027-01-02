"""Tools the agent can call. Each entry: JSON schema for the model + the Python function."""
import json
import os

import httpx

import db

MAX_RESULT_CHARS = 30_000
_http = httpx.Client(timeout=60)


def _exa(path, body):
    r = _http.post(f"https://api.exa.ai/{path}", headers={"x-api-key": os.environ["EXA_AI_API_KEY"]}, json=body)
    r.raise_for_status()
    return r.json()


def web_search(query: str, num_results: int = 8, category: str | None = None, **exa_params):
    body = {"query": query, "numResults": min(num_results, 20), "type": "auto",
            "contents": {"text": {"maxCharacters": 1500}}, **exa_params}
    if category:
        body["category"] = category
    return [{"title": r.get("title"), "url": r.get("url"), "published": r.get("publishedDate"), "text": r.get("text")}
            for r in _exa("search", body)["results"]]


def read_webpages(urls: list[str], subpages: int = 0, subpage_hint: str | None = None):
    body = {"urls": urls[:10], "text": {"maxCharacters": 8000}, "livecrawl": "fallback"}
    if subpages:
        body["subpages"] = min(subpages, 15)
        if subpage_hint:
            body["subpageTarget"] = subpage_hint
    out, res = [], _exa("contents", body)
    for r in res["results"]:
        out.append({"url": r.get("url"), "title": r.get("title"), "text": r.get("text")})
        out += [{"url": s.get("url"), "title": s.get("title"), "text": s.get("text")} for s in r.get("subpages") or []]
    each = max(1000, 27_000 // max(1, len(out)))  # every page gets a share of what the model can be shown
    for p in out:
        if len(p["text"] or "") > each:
            p["text"] = p["text"][:each] + "... [cut; read this URL alone for more]"
    got = {p["url"] for p in out}
    failed = [s.get("id") for s in res.get("statuses") or [] if s.get("status") == "error" and s.get("id") not in got]
    return {"pages": out, **({"could_not_read": failed} if failed else {})}


def apollo_enrich_company(domain: str):
    r = _http.get("https://api.apollo.io/api/v1/organizations/enrich", params={"domain": domain},
                  headers={"x-api-key": os.environ["APOLLO_API_KEY"]})
    r.raise_for_status()
    org = r.json().get("organization") or {}
    keep = ["name", "website_url", "linkedin_url", "industry", "keywords", "estimated_num_employees",
            "annual_revenue_printed", "total_funding_printed", "latest_funding_stage", "founded_year",
            "city", "state", "country", "short_description", "technology_names", "current_technologies"]
    return {k: org.get(k) for k in keep if org.get(k)}


# Lazy imports: control -> outreach -> agent -> this module, so importing it at the top would be circular.
def query(sql: str):
    import control
    return control.query(db.current_tenant.get(), sql)


def outreach_action(action: str, where: str, value: str | None = None, preview: bool = False, confirmed: bool = False):
    import control
    return control.act(db.current_tenant.get(), action, where, value, preview, confirmed)


def outreach_rule(op: str, name: str, kind: str | None = None, rule: str | None = None, preview: bool = False):
    import control
    return control.rule(db.current_tenant.get(), op, name, kind, rule, preview)


def campaign_settings(**kw):
    import control
    return control.settings(db.current_tenant.get(), **kw)


def save(table: str, op: str, rows: list[dict] | None = None, id: str | None = None, values: dict | None = None,
         column: str | None = None, old_text: str | None = None, new_text: str | None = None):
    if table == "assets" and op != "delete":
        raise ValueError("assets are scored by the upload evaluation and can't be edited")
    if table == "dashboard_cards":  # a card that errors, or isn't one value, is never saved
        for r in [*(rows or []), values or {}]:
            if "sql" in r:
                got, total = db.run_select(db.current_tenant.get(), r["sql"], 2)
                if total != 1 or len(got[0]) != 1:
                    raise ValueError(f"a card shows ONE value, but this returns {total} row(s) with {len(got[0]) if got else 0} column(s)")
    if op == "insert":
        out = db.insert(table, rows or [])
    elif op == "update":
        out = db.update(table, id, values or {})
    elif op == "edit":
        return db.edit_text(table, id, column, old_text or "", new_text or "")
    elif op == "delete":
        return {"deleted": db.delete(table, id)}
    else:
        raise ValueError("op must be insert, update, edit or delete")
    import control
    if table == "dashboard_cards":
        control.audit(db.current_tenant.get(), "agent", f"card {op}", {"title": out[0]["title"]})
        return {"saved": out[0]["title"], "id": out[0]["id"], "current_value": db.card_value(db.current_tenant.get(), out[0]["sql"])}
    return {"saved": [{"id": r["id"], **({"name": r["name"]} if r.get("name") else {})} for r in out]}


OBJ = {"type": "object", "additionalProperties": True}
STR, BOOL, INT = {"type": "string"}, {"type": "boolean"}, {"type": "integer"}


def _obj(required: list[str], **props) -> dict:
    return {"type": "object", "properties": props, "required": required}


TOOLS = {
    "query": (query,
        "Answer any question about this company's data with ONE PostgreSQL SELECT over the tables in the schema (joins, CTEs, group by, "
        "date_trunc all work; already filtered to this company; plain table names, no ';'). Aggregate in SQL rather than reading rows. "
        "If the result says INCOMPLETE you have not seen everything.", _obj(["sql"], sql=STR)),
    "outreach": (outreach_action,
        "Do one thing to EVERY prospect matching `where`, however many. Returns matched / changed / skipped with reasons, what was sent or "
        "when it will be, and the campaign state afterwards. It may send REAL messages. Actions: start (uploaded, never-started prospects) | "
        "pause | resume | research (look them up again; sends nothing) | instruct (value = what that prospect's agent should do or change; it acts on it now) | work_now | "
        "reschedule (value = ISO time) | set_status (value = active reopens, meeting, not_interested, completed, do_not_contact = permanent) | "
        "set_objective (value) | set_email (value; one prospect; reopens a bounced one) | clear_flag.",
        _obj(["action", "where"], action={"type": "string", "enum": ["start", "pause", "resume", "research", "instruct", "work_now", "reschedule",
                                                                     "set_status", "set_objective", "set_email", "clear_flag"]},
             where={"type": "string", "description": "'all', or a SQL condition on prospects, e.g. status='active' and company ilike '%acme%', or "
                                                     "(select count(*) from touches t where t.prospect_id=p.id and t.direction='out')>=3"},
             value=STR, preview={"type": "boolean", "description": "only count who would be affected"},
             confirmed={"type": "boolean", "description": "the user agreed, after being told the number"})),
    "outreach_rule": (outreach_rule,
        "The client's own rules, checked by the system before every send. op set creates or replaces the rule with that name. Kinds: "
        "hold = SQL condition on prospects p; those people get nothing while it is true. "
        "stop = one SELECT returning true/false; when true the campaign pauses and the owner is alerted. "
        "message = plain words; each draft is checked and not sent if it breaks it (approved facts and names, required or banned text, signature, subject or thread per step). "
        "variant = a pitch to test; new people are split evenly and results show per variant. Examples: "
        "left the company: p.research->'person'->>'at_listed_company'='no'. Same person listed twice, keep one (emails are already unique, so compare the researched profile, never the email): exists (select 1 from prospects q where "
        "q.id<p.id and q.status<>'bounced' and coalesce(q.research->'person'->>'at_listed_company','')<>'no' and q.research->'person'->>'source'=p.research->'person'->>'source'). Bounces: select count(*) filter (where status='bounced') "
        "> 0.05*count(*) and count(*)>=20 from prospects p where exists (select 1 from touches t where t.prospect_id=p.id and t.direction='out'). "
        "No replies: select count(distinct prospect_id) filter (where direction='out')>=100 and count(*) filter (where direction='in')=0 from touches.",
        _obj(["op", "name"], op={"type": "string", "enum": ["set", "enable", "disable", "delete"]}, name=STR,
             kind={"type": "string", "enum": ["hold", "stop", "message", "variant"]}, rule=STR, preview=BOOL)),
    "campaign_settings": (campaign_settings,
        "Change strategy-wide outreach settings; pass only what changes. Returns what changed, which written requirements are still not enforced, "
        "and the campaign state afterwards.",
        _obj([], paused={"type": "boolean", "description": "pause or resume the whole strategy"},
             sending_hours={"type": "object", "description": "enforced by the system: nobody gets a message outside them, and sends spread evenly inside them",
                            "properties": {"tz": {"type": "string", "description": "IANA, e.g. Africa/Cairo"}, "days": {"type": "array", "items": STR, "description": "Mon..Sun"},
                                           "start": {"type": "string", "description": "HH:MM"}, "end": STR}},
             limits={"type": "object", "description": "email 1-500/day, linkedin (messages) 1-150/day, linkedin_invite 1-50/day, min_gap_hours 0.5-720 (between messages to one person; 3 days = 72), "
                                                      "max_unanswered 1-15 (messages per person without a reply). Daily caps count across all of this user's strategies; a warming mailbox allows fewer. "
                                                      "track_opens_pct 0-100: share of people whose emails carry open tracking. allow_unverified 1: also email addresses nobody can confirm (risks bounces).",
                     "properties": {"email": INT, "linkedin": INT, "linkedin_invite": INT, "min_gap_hours": {"type": "number"}, "max_unanswered": INT, "track_opens_pct": INT, "allow_unverified": INT}},
             instructions={"type": "string", "description": "standing instructions for every prospect agent, FULL text; only to write them from scratch"},
             edit_instructions=_obj(["old_text", "new_text"], old_text={"type": "string", "description": "exact snippet to replace; empty = append new_text"}, new_text=STR),
             replan_now={"type": "boolean", "description": "wake everyone now to re-plan (may send); otherwise changes apply at each next check-in"},
             email_account={"type": "string", "description": "connected mailbox name to send from; '' = none"},
             linkedin_account=STR, booking_url=STR, tracking_domain={"type": "string", "description": "own domain for open tracking; '' = off"},
             resume_mailbox={"type": "boolean", "description": "restart a mailbox stopped for bounces or spam, from the lowest daily amount; only after the user confirms the cause is fixed"}, alert_webhook={"type": "string", "description": "Slack or Discord webhook URL for alerts; '' = none"})),
    "save": (save,
        "Write the strategy tables, assets (delete only) and dashboard_cards. op insert: rows. op update: id + values. op edit: id + column + "
        "old_text (exact, unique) + new_text; use it for any partial change to existing text or JSON. op delete: id, only when the user asked. "
        "A dashboard card is {title, sql, explanation}: sql returns exactly one value, explanation is one plain sentence saying what is counted.",
        _obj(["table", "op"], table=STR, op={"type": "string", "enum": ["insert", "update", "edit", "delete"]},
             rows={"type": "array", "items": OBJ}, id=STR, values=OBJ, column=STR, old_text=STR, new_text=STR)),
    "web_search": (web_search, "Web search. Returns title, url, date and a text excerpt per result. category: company, news, research paper, pdf, "
                               "github, personal site, linkedin profile, financial report.",
                   _obj(["query"], query=STR, num_results=INT, category=STR)),
    "read_webpages": (read_webpages, "Full text of up to 10 URLs. subpages>0 also crawls linked pages of the same site (max 15); subpage_hint steers which.",
                      _obj(["urls"], urls={"type": "array", "items": STR}, subpages=INT, subpage_hint=STR)),
    "apollo_enrich_company": (apollo_enrich_company, "Firmographics for a company domain (industry, headcount, revenue, funding, tech stack).",
                              _obj(["domain"], domain=STR)),
}


def call(name: str, args: dict) -> str:
    """Run a tool; always return a string (errors included) so the agent can self-correct."""
    try:
        result = TOOLS[name][0](**args)
        text = json.dumps(result, default=str, ensure_ascii=False)
    except Exception as e:  # tool errors go back to the model, not up the stack
        text = json.dumps({"error": f"{type(e).__name__}: {e}"[:2000]})
    if len(text) > MAX_RESULT_CHARS:
        return f"[INCOMPLETE: first {MAX_RESULT_CHARS} of {len(text)} characters]\n" + text[:MAX_RESULT_CHARS]
    return text
