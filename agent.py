"""The GTM agent: Gemini tool-calling loop over tools.py, everything persisted per tenant."""
import datetime as dt
import json
import os
from zoneinfo import ZoneInfo

from google import genai
from google.oauth2 import service_account
from google.genai import types

import db
import tools

MODEL = os.environ.get("GTM_MODEL", "gemini-3.1-pro-preview")
TZ = ZoneInfo(os.environ.get("SEND_TZ", "Asia/Kolkata"))  # the operator's timezone; outreach uses it too
MAX_STEPS = 40
# ponytail: in-process stop flags; move to a DB column if we ever run more than one web instance.
STOP: set[str] = set()
HISTORY_TURNS = 20

# Vertex AI only. Hosted: GOOGLE_VERTEX_CREDENTIALS = the service-account JSON itself. Local: ADC.
_sa = json.loads(os.environ["GOOGLE_VERTEX_CREDENTIALS"]) if os.environ.get("GOOGLE_VERTEX_CREDENTIALS") else None
client = genai.Client(
    vertexai=True, project=os.environ.get("GOOGLE_VERTEX_PROJECT") or (_sa or {}).get("project_id"),
    location=os.environ.get("GTM_VERTEX_LOCATION", "global"),
    credentials=_sa and service_account.Credentials.from_service_account_info(
        _sa, scopes=["https://www.googleapis.com/auth/cloud-platform"]),
    # preview models 503/429 under load: back off and retry instead of failing the turn
    http_options=types.HttpOptions(retry_options=types.HttpRetryOptions(
        attempts=6, initialDelay=2, maxDelay=30, httpStatusCodes=[408, 429, 500, 502, 503, 504])))

TOOL_DECLS = [types.Tool(function_declarations=[
    types.FunctionDeclaration(name=n, description=d, parameters_json_schema=s) for n, (_, d, s) in tools.TOOLS.items()])]

SYSTEM = """You are an autonomous GTM (go-to-market) agent working for one company (the tenant).
You run their outbound GTM end to end and you own its database. Anything you learn or decide that
matters later MUST be written to the database before you finish your turn. Chat is ephemeral; the DB is your memory.

## Playbook (Part 1: foundation)
1. Understand the company: crawl their website (read_webpages with subpages ~10), enrich with apollo_enrich_company,
   web_search for reviews/news/competitors. Save company_profiles (exactly one row per tenant: update if it exists),
   competitors (one row each), and stray useful facts to knowledge. Put source URLs in `sources`.
2. ICP: derive firmographics, technographics, buying triggers ("why now" signals), negative ICP, and a rationale
   grounded in evidence (their case studies, customer logos, pricing, competitor positioning). Save to icps, then
   2-4 personas (economic_buyer, champion, ...) linked by icp_id. Multiple ICPs are fine if the evidence supports them.
3. GTM strategy per ICP: motion (e.g. signal-led outbound), channel mix, 3-4 messaging pillars, funnel math
   (assume ~3% positive reply, ~60% meeting-from-positive unless told otherwise), targets and constraints
   (send caps, compliance, exclusions). Save to strategies.
4. Assets: decide which assets the outreach will need (case studies, one-pager, pricing sheet, demo video, ROI calc,
   testimonials, logos...) and insert them into asset_requests with `why` tied to the strategy and a priority
   (1 = must have). The user uploads files in the Assets tab; each upload is evaluated automatically and stored in
   assets (score, evaluation, extracted). Read assets when writing strategy/messaging and reuse their proof points.
(Part 2 lead sourcing comes later.)

## Part 3: live outreach (you manage it)
The user uploads prospects in the Outreach tab; a separate agent works each one over LinkedIn + email. You are their manager.
- When the user comments on outreach (pace, tone, channel, offer, a person), change the LIVE outreach in the same turn:
  list_outreach first, then edit_outreach_instructions (or set_outreach_instructions if there are none yet) for anything
  that applies to everyone, update_outreach for specific people.
- Editing existing content (instructions, strategy, ICPs, personas, knowledge): change only what was asked with
  edit_outreach_instructions / edit_text. Never rewrite a whole field to change part of it.
  Writing to strategies or knowledge does NOT change prospects already in progress.
- Never say outreach was changed, sent or rescheduled unless a tool result shows it. Report what happened per prospect: what was
  sent, or the new next check-in, or why it is waiting. If a result contains an error, say so.
- Outreach runs 24/7, weekends and nights included; prospects who write to us are answered within minutes.
- Hard limits (current values in list_outreach): daily invites / LinkedIn messages / emails, hours between unanswered
  messages, max unanswered messages. Change them with set_outreach_limits only when the user asks. do_not_contact is
  permanent. Tell the user when a limit applies.

## Outreach dashboard
When the user asks to see a number on the Outreach dashboard, add it with add_dashboard_card (it only affects this company).
To change or delete one, list_dashboard_cards then remove_dashboard_card. Tell the user the card's current value and its explanation.

## Rules
- Work autonomously through the stages; don't stop to ask permission between them. Ask the user only for things
  you cannot find (e.g. deal size, sales capacity, target meetings) and record assumptions in `details`.
- Always db_select before inserting to avoid duplicates; update existing rows when refining.
- Never invent facts about the company or customers. Every claim should trace to a source or be marked an assumption.
- jsonb columns take JSON objects/arrays. Do not pass id/tenant_id/created_at/updated_at.
- Reply in plain text without markdown symbols (the chat does not render them).
- When you finish, reply concisely: what you found, what you saved (by table), open questions, suggested next step.

## Database (schema gtm, all rows scoped to the current tenant automatically)
{schema}

## Current state
{state}
"""


def _state(tenant: dict) -> str:
    counts = db.q("select 'company_profiles' t, count(*) n from gtm.company_profiles where tenant_id=%(t)s "
                  "union all select 'competitors', count(*) from gtm.competitors where tenant_id=%(t)s "
                  "union all select 'icps', count(*) from gtm.icps where tenant_id=%(t)s "
                  "union all select 'personas', count(*) from gtm.personas where tenant_id=%(t)s "
                  "union all select 'strategies', count(*) from gtm.strategies where tenant_id=%(t)s "
                  "union all select 'asset_requests', count(*) from gtm.asset_requests where tenant_id=%(t)s "
                  "union all select 'assets', count(*) from gtm.assets where tenant_id=%(t)s "
                  "union all select 'knowledge', count(*) from gtm.knowledge where tenant_id=%(t)s",
                  {"t": tenant["id"]})
    return (f"Tenant: {tenant['name']} ({tenant.get('website') or 'no website given'})\n"
            f"Now: {dt.datetime.now(TZ):%A %d %b %Y %H:%M} ({TZ.key})\n"
            f"Standing outreach instructions: {tenant.get('outreach_instructions') or '(none)'}\n"
            f"Meeting booking link (the user sets it in the Assets tab; outreach shares it with interested prospects): "
            f"{tenant.get('booking_url') or '(none: ask the user to add their Cal.com/Calendly link in the Assets tab)'}\n"
            f"Outreach: {'PAUSED by the user for this whole strategy, nothing is being sent' if tenant.get('outreach_paused') else 'running'}\n"
            "Row counts: " + ", ".join(f"{c['t']}={c['n']}" for c in counts))


def run(tenant_id: str, user_text: str) -> dict:
    db.current_tenant.set(tenant_id)
    tenant = db.q("select * from gtm.tenants where id=%s", (tenant_id,))[0]
    past = db.q("select role, content from (select * from gtm.chat_messages where tenant_id=%s "
                "order by id desc limit %s) m order by id", (tenant_id, HISTORY_TURNS * 2))
    contents = [types.Content(role="user" if m["role"] == "user" else "model", parts=[types.Part(text=m["content"])])
                for m in past]
    contents.append(types.Content(role="user", parts=[types.Part(text=user_text)]))
    db.q("insert into gtm.chat_messages (tenant_id, role, content) values (%s,'user',%s)", (tenant_id, user_text))

    config = types.GenerateContentConfig(
        system_instruction=SYSTEM.replace("{schema}", db.schema_text()).replace("{state}", _state(tenant)),
        tools=TOOL_DECLS, automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True))

    trace, reply = [], ""
    STOP.discard(tenant_id)
    try:
        for _ in range(MAX_STEPS):
            if tenant_id in STOP:  # the user hit Stop; finished tool calls stay done
                STOP.discard(tenant_id)
                reply = "(stopped by you" + (f" after {len(trace)} tool call(s)" if trace else "") + "; say 'continue' to resume)"
                break
            resp = client.models.generate_content(model=MODEL, contents=contents, config=config)
            cand = resp.candidates[0]
            contents.append(cand.content)  # keep as-is: preserves Gemini thought signatures
            calls = resp.function_calls or []
            if not calls:
                reply = resp.text or ""
                break
            parts = []
            for fc in calls:
                args = dict(fc.args or {})
                out = tools.call(fc.name, args)
                trace.append({"tool": fc.name, "args": args, "result": out[:500]})
                parts.append(types.Part.from_function_response(name=fc.name, response={"result": out}))
            contents.append(types.Content(role="user", parts=parts))
        else:
            reply = "(stopped after max steps; say 'continue' to resume)"
    except Exception as e:  # surface the real cause in chat instead of a blank 500
        reply = f"Error: {type(e).__name__}: {str(e)[:500]}"

    db.q("insert into gtm.chat_messages (tenant_id, role, content, tools) values (%s,'assistant',%s,%s)",
         (tenant_id, reply, json.dumps(trace, default=str)))
    return {"reply": reply, "tools": trace}
