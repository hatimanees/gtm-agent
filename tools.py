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


def web_search(query: str, num_results: int = 8, category: str | None = None):
    body = {"query": query, "numResults": min(num_results, 20), "type": "auto",
            "contents": {"text": {"maxCharacters": 1500}}}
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


OBJ = {"type": "object", "additionalProperties": True}
TOOLS = {
    "db_select": (db.select, "Read rows of the current tenant from a table. Filters are column=value equality.",
                  {"type": "object", "properties": {"table": {"type": "string"}, "filters": OBJ,
                                                    "limit": {"type": "integer"}}, "required": ["table"]}),
    "db_insert": (db.insert, "Insert one or more rows for the current tenant. Returns inserted rows with ids.",
                  {"type": "object", "properties": {"table": {"type": "string"},
                                                    "rows": {"type": "array", "items": OBJ}},
                   "required": ["table", "rows"]}),
    "db_update": (db.update, "Update columns of one row (by id) of the current tenant.",
                  {"type": "object", "properties": {"table": {"type": "string"}, "id": {"type": "string"},
                                                    "values": OBJ}, "required": ["table", "id", "values"]}),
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
}


def call(name: str, args: dict) -> str:
    """Run a tool; always return a string (errors included) so the agent can self-correct."""
    try:
        result = TOOLS[name][0](**args)
        text = json.dumps(result, default=str, ensure_ascii=False)
    except Exception as e:  # tool errors go back to the model, not up the stack
        text = json.dumps({"error": f"{type(e).__name__}: {e}"})
    return text[:MAX_RESULT_CHARS]
