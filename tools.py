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
    out = []
    for r in _exa("contents", body)["results"]:
        out.append({"url": r.get("url"), "title": r.get("title"), "text": r.get("text")})
        out += [{"url": s.get("url"), "title": s.get("title"), "text": s.get("text")} for s in r.get("subpages") or []]
    return out


def apollo_enrich_company(domain: str):
    r = _http.get("https://api.apollo.io/api/v1/organizations/enrich", params={"domain": domain},
                  headers={"x-api-key": os.environ["APOLLO_API_KEY"]})
    r.raise_for_status()
    org = r.json().get("organization") or {}
    keep = ["name", "website_url", "linkedin_url", "industry", "keywords", "estimated_num_employees",
            "annual_revenue_printed", "total_funding_printed", "latest_funding_stage", "founded_year",
            "city", "state", "country", "short_description", "technology_names", "current_technologies"]
    return {k: org.get(k) for k in keep if org.get(k)}


# Lazy imports: outreach imports this module (and agent), so importing it at the top would be circular.
def list_outreach():
    import outreach
    return outreach.list_outreach(db.current_tenant.get())


def update_outreach(**kw):
    import outreach
    return outreach.update_outreach(db.current_tenant.get(), **kw)


def set_outreach_instructions(instructions: str):
    import outreach
    return outreach.set_outreach_instructions(db.current_tenant.get(), instructions)


def edit_outreach_instructions(old_text: str, new_text: str):
    import outreach
    return outreach.edit_outreach_instructions(db.current_tenant.get(), old_text, new_text)


def set_outreach_limits(**kw):
    import outreach
    return outreach.set_outreach_limits(db.current_tenant.get(), **kw)


def add_dashboard_card(title: str, sql: str, explanation: str):
    t = db.current_tenant.get()
    value = db.card_value(t, sql)  # test-run first: a card that errors is never saved
    db.q("insert into gtm.dashboard_cards (tenant_id, title, sql, explanation) values (%s, %s, %s, %s)", (t, title, sql, explanation))
    return {"saved": title, "current_value": value}


def list_dashboard_cards():
    return db.q("select id, title, sql, explanation from gtm.dashboard_cards where tenant_id=%s order by created_at",
                (db.current_tenant.get(),))


def remove_dashboard_card(card_id: str):
    return db.q("delete from gtm.dashboard_cards where id=%s and tenant_id=%s returning title", (card_id, db.current_tenant.get()))


OBJ = {"type": "object", "additionalProperties": True}
TOOLS = {
    "db_select": (db.select, "Read rows of the current tenant from a table. Filters are column=value equality.",
                  {"type": "object", "properties": {"table": {"type": "string"}, "filters": OBJ,
                                                    "limit": {"type": "integer"}}, "required": ["table"]}),
    "db_insert": (db.insert, "Insert one or more rows for the current tenant. Returns inserted rows with ids.",
                  {"type": "object", "properties": {"table": {"type": "string"},
                                                    "rows": {"type": "array", "items": OBJ}},
                   "required": ["table", "rows"]}),
    "db_update": (db.update, "Update columns of one row (by id) of the current tenant. To change PART of an existing long text or "
                             "JSON field (strategy, ICP, persona, knowledge...), use edit_text instead of rewriting the whole value.",
                  {"type": "object", "properties": {"table": {"type": "string"}, "id": {"type": "string"},
                                                    "values": OBJ}, "required": ["table", "id", "values"]}),
    "edit_text": (db.edit_text, "Edit in place: replace one exact snippet (old_text, copied from db_select) with new_text inside a "
                                "text or JSON column of one row. Everything else in that field stays as is. Prefer this over db_update "
                                "for any change to existing content.",
                  {"type": "object", "properties": {"table": {"type": "string"}, "id": {"type": "string"}, "column": {"type": "string"},
                                                    "old_text": {"type": "string"}, "new_text": {"type": "string"}},
                   "required": ["table", "id", "column", "old_text", "new_text"]}),
    "db_delete": (db.delete, "Delete one row (by id) of the current tenant.",
                  {"type": "object", "properties": {"table": {"type": "string"}, "id": {"type": "string"}},
                   "required": ["table", "id"]}),
    "web_search": (web_search, "Neural web search (Exa). Returns title, url, date and a text excerpt per result. "
                               "category may be: company, news, research paper, pdf, github, personal site, linkedin profile, financial report.",
                   {"type": "object", "properties": {"query": {"type": "string"}, "num_results": {"type": "integer"},
                                                     "category": {"type": "string"}}, "required": ["query"]}),
    "read_webpages": (read_webpages, "Fetch full text of up to 10 URLs. Set subpages>0 to also crawl linked pages "
                                     "of the same site (e.g. 10 to cover pricing/customers/about); subpage_hint steers which (e.g. 'pricing case studies').",
                      {"type": "object", "properties": {"urls": {"type": "array", "items": {"type": "string"}},
                                                        "subpages": {"type": "integer"},
                                                        "subpage_hint": {"type": "string"}}, "required": ["urls"]}),
    "apollo_enrich_company": (apollo_enrich_company, "Firmographics for a company domain from Apollo (industry, headcount, revenue, funding, tech stack).",
                              {"type": "object", "properties": {"domain": {"type": "string"}}, "required": ["domain"]}),
    "list_outreach": (list_outreach, "Live outreach state: the standing instructions plus every prospect's id, status, objective, plan, "
                                     "next check-in, flag, sent/reply counts and last touch.", {"type": "object", "properties": {}}),
    "set_outreach_instructions": (set_outreach_instructions,
        "Replace the company-wide standing instructions (cadence, tone, channels, offer, do/don't) that every prospect agent obeys, "
        "for current and future prospects. Pass the FULL text. Only for writing them from scratch: to change, add or remove part "
        "of existing instructions use edit_outreach_instructions. Wakes all live prospects so they "
        "re-plan, and possibly send, under the new instructions right away.",
        {"type": "object", "properties": {"instructions": {"type": "string"}}, "required": ["instructions"]}),
    "edit_outreach_instructions": (edit_outreach_instructions,
        "Edit the standing instructions in place: replace old_text (copied exactly from list_outreach) with new_text; the rest stays. "
        "Empty old_text appends new_text; empty new_text deletes old_text. Wakes all live prospects to re-plan under the result.",
        {"type": "object", "properties": {"old_text": {"type": "string"}, "new_text": {"type": "string"}}, "required": ["old_text", "new_text"]}),
    "set_outreach_limits": (set_outreach_limits,
        "Change this strategy's hard outreach limits, ONLY when the user asks. Pass just the ones to change. Bounds: linkedin_invite "
        "1-50/day, linkedin 1-150/day, email 1-500/day, min_gap_hours 0.5-168, max_unanswered 1-15. Daily caps count across all of "
        "this user's strategies. Returns the limits now in force. Warn the user that high LinkedIn volumes risk account restrictions.",
        {"type": "object", "properties": {
            "linkedin_invite": {"type": "integer", "description": "connection requests per day"},
            "linkedin": {"type": "integer", "description": "LinkedIn messages per day"},
            "email": {"type": "integer", "description": "emails per day"},
            "min_gap_hours": {"type": "number", "description": "min hours between two unanswered messages to one person"},
            "max_unanswered": {"type": "integer", "description": "max unanswered messages per person before stopping"}}}),
    "update_outreach": (update_outreach,
        "Change specific live prospects. `instruction` tells that prospect's agent what to do or change (e.g. 'follow up today on LinkedIn, "
        "mention the pilot'); it wakes now, writes the message itself and may send a REAL message. Returns the resulting state.",
        {"type": "object", "properties": {
            "prospect_ids": {"type": "array", "items": {"type": "string"}, "description": "ids from list_outreach"},
            "instruction": {"type": "string"},
            "objective": {"type": "string", "description": "new objective"},
            "paused": {"type": "boolean"},
            "status": {"type": "string", "enum": ["active", "meeting", "not_interested", "do_not_contact", "completed"],
                       "description": "active reopens a closed prospect; do_not_contact is permanent"},
            "next_check_in": {"type": "string", "description": "ISO 8601 with timezone; only to reschedule without acting now"},
            "clear_flag": {"type": "boolean"}}, "required": ["prospect_ids"]}),
    "add_dashboard_card": (add_dashboard_card,
        "Add a metric card to this company's Outreach dashboard. `sql` is ONE PostgreSQL SELECT returning one value (first column "
        "of first row; format it in SQL, e.g. round(...)||'%'). Only tables `prospects` and `touches` exist (same columns as "
        "gtm.prospects / gtm.touches, already filtered to this company); write them without a schema prefix. Status meanings: "
        "new/active = being worked, engaged = replied, meeting = meeting booked, completed/not_interested/do_not_contact = closed. "
        "touches.direction: out = we sent, in = they wrote, event = system event. `explanation`: one plain-English sentence a "
        "non-technical person understands, saying exactly what is counted. The SQL is test-run; fix and retry on error.",
        {"type": "object", "properties": {"title": {"type": "string"}, "sql": {"type": "string"}, "explanation": {"type": "string"}},
         "required": ["title", "sql", "explanation"]}),
    "list_dashboard_cards": (list_dashboard_cards, "This company's custom dashboard cards (id, title, sql, explanation).",
                             {"type": "object", "properties": {}}),
    "remove_dashboard_card": (remove_dashboard_card, "Remove a custom dashboard card by id (to change one: remove, then add).",
                              {"type": "object", "properties": {"card_id": {"type": "string"}}, "required": ["card_id"]}),
}


def call(name: str, args: dict) -> str:
    """Run a tool; always return a string (errors included) so the agent can self-correct."""
    try:
        result = TOOLS[name][0](**args)
        text = json.dumps(result, default=str, ensure_ascii=False)
    except Exception as e:  # tool errors go back to the model, not up the stack
        text = json.dumps({"error": f"{type(e).__name__}: {e}"})
    return text[:MAX_RESULT_CHARS]
