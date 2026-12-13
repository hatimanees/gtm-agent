"""Server: chat, assets, data and outreach per tenant.  Local: python app.py   Hosted: uvicorn app:app"""
import base64
import os
import secrets
import threading
import time
from pathlib import Path

import httpx
from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel

import agent
import assets
import db
import outreach
import unipile

app = FastAPI()
db.migrate()

DATA_TABLES = ["company_profiles", "competitors", "icps", "personas", "strategies",
               "asset_requests", "assets", "knowledge"]
PASSWORD = os.environ.get("APP_PASSWORD")      # basic auth for the dashboard + API (any username)
TICK_TOKEN = os.environ.get("TICK_TOKEN", "")  # shared secret for cron + webhook URLs
OPEN_PATHS = ("/healthz", "/api/tick", "/api/webhooks/")
TENANT_COLS = "id, name, website, created_at"   # never select * : tenants holds the encrypted Unipile key


@app.middleware("http")
async def auth(request: Request, call_next):
    path = request.url.path
    if path.startswith(OPEN_PATHS[1:]):
        if not TICK_TOKEN or not secrets.compare_digest(request.query_params.get("token", ""), TICK_TOKEN):
            return Response("bad token", 401)
    elif PASSWORD and path != "/healthz":
        try:
            given = base64.b64decode(request.headers.get("authorization", "").removeprefix("Basic ")).decode().split(":", 1)[1]
        except Exception:
            given = ""
        if not secrets.compare_digest(given, PASSWORD):
            return Response("login required", 401, {"WWW-Authenticate": 'Basic realm="gtm-agent"'})
    return await call_next(request)


class NewTenant(BaseModel):
    name: str
    website: str | None = None


class Chat(BaseModel):
    message: str


def _tenant(tid: str):
    if not db.q("select 1 from gtm.tenants where id=%s", (tid,)):
        raise HTTPException(404, "tenant not found")
    db.current_tenant.set(tid)


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.get("/api/tenants")
def list_tenants():
    return db.q(f"select {TENANT_COLS} from gtm.tenants order by created_at desc")


@app.post("/api/tenants")
def create_tenant(t: NewTenant):
    return db.q(f"insert into gtm.tenants (name, website) values (%s, %s) returning {TENANT_COLS}", (t.name, t.website))[0]


@app.get("/api/tenants/{tid}/chat")
def history(tid: str):
    _tenant(tid)
    return db.q("select role, content, tools, created_at from gtm.chat_messages where tenant_id=%s order by id", (tid,))


@app.post("/api/tenants/{tid}/chat")
def chat(tid: str, body: Chat):  # sync def -> runs in threadpool, long agent runs don't block the server
    _tenant(tid)
    return agent.run(tid, body.message)


@app.get("/api/tenants/{tid}/data")
def data(tid: str):
    _tenant(tid)
    return {t: db.select(t, limit=200) for t in DATA_TABLES}


@app.post("/api/tenants/{tid}/assets")
async def upload(tid: str, file: UploadFile = File(...), request_id: str | None = Form(None)):
    _tenant(tid)
    data = await file.read()
    try:
        return await run_in_threadpool(assets.evaluate_and_store, tid, file.filename, file.content_type or "application/octet-stream",
                                         data, request_id or None)
    except ValueError as e:
        raise HTTPException(400, str(e))


# ---------------------------------------------------------------- outreach

class UnipileSettings(BaseModel):
    api_key: str | None = None           # "" = remove, back to the shared key
    linkedin_account: str | None = None  # "" = first running account
    email_account: str | None = None


def _unipile_settings(tid: str) -> dict:
    """settings() plus the webhook URL to paste into this key's Unipile dashboard (own key -> tenant-scoped URL)."""
    s, url = unipile.settings(), os.environ.get("PUBLIC_URL")
    s["webhook_url"] = f"{url}/api/webhooks/unipile?token={TICK_TOKEN}" + (f"&tenant={tid}" if s["own_key"] else "")         if url and TICK_TOKEN else None
    return s


@app.get("/api/tenants/{tid}/unipile")
def get_unipile(tid: str):
    _tenant(tid)
    return _unipile_settings(tid)


@app.put("/api/tenants/{tid}/unipile")
def set_unipile(tid: str, body: UnipileSettings):
    _tenant(tid)
    upd, warning = {}, None
    if body.api_key is not None:
        key = body.api_key.strip()
        if key:
            try:
                unipile.running.__wrapped__(key)  # validate against Unipile before storing
            except Exception as e:
                raise HTTPException(400, f"Unipile rejected that key: {e}")
            try:
                upd["unipile_key_enc"] = unipile.encrypt(key)
            except RuntimeError as e:
                raise HTTPException(500, str(e))
        else:
            upd["unipile_key_enc"] = None
        upd.update(unipile_linkedin_account=None, unipile_email_account=None)  # old picks belong to the old key
    for kind in unipile.KINDS:
        v = getattr(body, f"{kind}_account")
        if v is not None:
            upd[f"unipile_{kind}_account"] = v or None
    if upd:
        db.q(f"update gtm.tenants set {', '.join(f'{c} = %s' for c in upd)} where id = %s", [*upd.values(), tid])
    url = os.environ.get("PUBLIC_URL")
    if upd.get("unipile_key_enc"):
        if url and TICK_TOKEN:
            try:
                unipile.ensure_webhook(f"{url}/api/webhooks/unipile?token={TICK_TOKEN}&tenant={tid}")
            except Exception as e:
                warning = f"Key saved, but webhook registration failed ({e}); replies will be picked up by the hourly sync instead."
        else:
            warning = "Key saved. PUBLIC_URL/TICK_TOKEN aren't set, so no webhook: replies are picked up by the hourly sync."
    return {**_unipile_settings(tid), "warning": warning}


@app.post("/api/tenants/{tid}/prospects")
async def upload_prospects(tid: str, bg: BackgroundTasks, file: UploadFile = File(...), objective: str = Form(...)):
    _tenant(tid)
    data = await file.read()
    if len(data) > 5 * 1024 * 1024:
        raise HTTPException(400, "file too large (max 5 MB)")
    try:
        res = outreach.import_prospects(tid, file.filename or "upload.csv", data, objective.strip())
    except Exception as e:
        raise HTTPException(400, f"could not read sheet: {e}")
    bg.add_task(outreach.tick)  # start working the new prospects right away
    return res


@app.get("/api/tenants/{tid}/prospects")
def list_prospects(tid: str):
    _tenant(tid)
    return db.q("""select p.id, p.name, p.company, p.title, p.email, p.linkedin_url, p.status, p.paused, p.plan,
                          p.next_action_at, p.reply_pending_at, p.flag_level, p.flag_reason, p.li_state, p.objective, p.updated_at,
                          (select count(*) from gtm.touches t where t.prospect_id=p.id and t.direction='out') sent,
                          (select count(*) from gtm.touches t where t.prospect_id=p.id and t.direction='in') replies,
                          (select max(created_at) from gtm.touches t where t.prospect_id=p.id and t.direction<>'event') last_touch
                   from gtm.prospects p where p.tenant_id=%s order by (p.flag_level is null), p.updated_at desc""", (tid,))


@app.get("/api/tenants/{tid}/cards")
def cards(tid: str):
    _tenant(tid)
    out = []
    for c in db.q("select id, title, sql, explanation from gtm.dashboard_cards where tenant_id=%s order by created_at", (tid,)):
        try:
            c["value"] = db.card_value(tid, c.pop("sql"))
        except Exception as e:  # one broken card must not blank the dashboard
            c["value"], c["error"] = None, str(e)[:200]
        out.append(c)
    return out


@app.get("/api/prospects/{pid}")
def prospect(pid: str):
    p = db.q("select * from gtm.prospects where id=%s", (pid,))
    if not p:
        raise HTTPException(404)
    return {"prospect": p[0], "touches": db.q("select * from gtm.touches where prospect_id=%s order by created_at, id", (pid,))}


class Op(BaseModel):
    op: str  # pause | resume | run | resolve


@app.post("/api/prospects/{pid}/op")
def prospect_op(pid: str, body: Op, bg: BackgroundTasks):
    sets = {"pause": "paused = true", "resume": "paused = false, next_action_at = least(next_action_at, now())",
            "resolve": "flag_level = null, flag_reason = null", "run": "next_action_at = now()"}
    if body.op not in sets:
        raise HTTPException(400, "unknown op")
    db.q(f"update gtm.prospects set {sets[body.op]}, updated_at = now() where id=%s", (pid,))
    if body.op == "run":
        bg.add_task(outreach.step, pid, "the human asked you to look at this prospect now")
    return {"ok": True}


@app.api_route("/api/tick", methods=["GET", "POST"])
def tick(bg: BackgroundTasks):
    bg.add_task(outreach.tick)  # return immediately; cron callers don't wait on LLM calls
    return {"queued": True}


@app.post("/api/webhooks/unipile")
async def unipile_webhook(request: Request, bg: BackgroundTasks, tenant: str | None = None):
    bg.add_task(outreach.on_webhook, await request.json(), tenant)
    return {"ok": True}


def _scheduler():
    """Every 5 min: run the tick and ping our own public URL so the free instance doesn't idle to sleep."""
    url = os.environ.get("PUBLIC_URL")
    if url and TICK_TOKEN:
        try:
            print("webhook:", unipile.ensure_webhook(f"{url}/api/webhooks/unipile?token={TICK_TOKEN}"))
        except Exception as e:
            print("webhook registration failed:", e)
    while True:
        try:
            print("tick:", outreach.tick())
            if url:
                httpx.get(f"{url}/healthz", timeout=30)
        except Exception as e:
            print("tick failed:", e)
        time.sleep(300)


if os.environ.get("RUN_SCHEDULER") == "1":
    threading.Thread(target=_scheduler, daemon=True).start()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)
