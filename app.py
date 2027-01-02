"""Server: chat, assets, data and outreach per tenant.  Local: python app.py   Hosted: uvicorn app:app"""
import contextvars
import hashlib
import hmac
import os
import secrets
import threading
import time
from pathlib import Path
from uuid import UUID

import httpx
from fastapi import BackgroundTasks, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel

import agent
import assets
import control
import db
import mailbox
import outreach
import unipile

app = FastAPI()
_db_ready = threading.Event()


def _start_db():
    """Load the site even when the database is down, and keep trying to reach it."""
    while True:
        try:
            db.migrate()
            return _db_ready.set()
        except db.Unavailable as e:
            print("database not reachable at startup, retrying in a minute:", str(e)[:200])
        if threading.current_thread() is threading.main_thread():
            return threading.Thread(target=_start_db, daemon=True).start()
        time.sleep(60)


_start_db()

DATA_TABLES = ["company_profiles", "competitors", "icps", "personas", "strategies",
               "asset_requests", "assets", "knowledge"]
ADMIN_CODE = os.environ.get("APP_PASSWORD")    # optional at sign-up: makes the account admin (shared Unipile key, legacy companies)
TICK_TOKEN = os.environ.get("TICK_TOKEN", "")  # shared secret for cron + webhook URLs
OPEN_PATHS = ("/healthz", "/api/tick", "/api/webhooks/")
PUBLIC = {"/", "/healthz", "/api/auth/signup", "/api/auth/login", "/api/auth/logout"}
SESSION_DAYS = 30
TENANT_COLS = "id, name, website, created_at, outreach_paused, booking_url"   # never select * : tenants holds the encrypted Unipile key


current_user: contextvars.ContextVar[str] = contextvars.ContextVar("current_user")


def _hash(pw: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    return salt.hex() + ":" + hashlib.scrypt(pw.encode(), salt=salt, n=2**14, r=8, p=1).hex()


def _check(pw: str, stored: str) -> bool:
    salt, _ = stored.split(":", 1)
    return hmac.compare_digest(_hash(pw, bytes.fromhex(salt)), stored)


def _session_user(token: str) -> str | None:
    r = db.q("select user_id from gtm.sessions where token=%s and created_at > now() - make_interval(days => %s)",
             (token, SESSION_DAYS)) if token else []
    return str(r[0]["user_id"]) if r else None


@app.middleware("http")
async def db_down(request: Request, call_next):
    try:
        return await auth(request, call_next)
    except db.Unavailable as e:
        print("database unavailable:", str(e)[:200])
        return JSONResponse({"detail": "The database is unavailable right now. Nothing is lost; please try again in a few minutes."}, 503)


async def auth(request: Request, call_next):
    path = request.url.path
    if path.startswith(OPEN_PATHS[1:]):
        if not TICK_TOKEN or not secrets.compare_digest(request.query_params.get("token", ""), TICK_TOKEN):
            return Response("bad token", 401)
    elif path not in PUBLIC:
        uid = await run_in_threadpool(_session_user, request.cookies.get("session", ""))
        if not uid:
            return JSONResponse({"detail": "sign in required"}, 401)
        current_user.set(uid)
    return await call_next(request)


# ---------------------------------------------------------------- accounts

class Creds(BaseModel):
    email: str
    password: str
    access_code: str | None = None


def _start_session(uid: str, request: Request) -> Response:
    token = secrets.token_urlsafe(32)
    db.q("insert into gtm.sessions (token, user_id) values (%s, %s)", (token, uid))
    r = JSONResponse({"ok": True})
    r.set_cookie("session", token, max_age=SESSION_DAYS * 86400, httponly=True, samesite="lax",
                 secure=request.headers.get("x-forwarded-proto", request.url.scheme) == "https")
    return r


@app.post("/api/auth/signup")
def signup(c: Creds, request: Request):
    email = c.email.strip().lower()
    admin = bool(ADMIN_CODE and c.access_code and secrets.compare_digest(c.access_code, ADMIN_CODE))
    if c.access_code and not admin:
        raise HTTPException(403, "Wrong access code (leave it empty if you don't have one)")
    if "@" not in email or len(c.password) < 8:
        raise HTTPException(400, "Use a valid email and a password of at least 8 characters")
    u = db.q("insert into gtm.users (email, pw_hash, is_admin) values (%s, %s, %s) on conflict (email) do nothing returning id",
             (email, _hash(c.password), admin))
    if not u:
        raise HTTPException(409, "An account with that email already exists")
    uid = str(u[0]["id"])
    if admin:  # companies made before accounts existed go to the admin
        db.q("update gtm.tenants set owner_id=%s where owner_id is null", (uid,))
    return _start_session(uid, request)


@app.post("/api/auth/login")
def login(c: Creds, request: Request):
    u = db.q("select id, pw_hash from gtm.users where email=%s", (c.email.strip().lower(),))
    if not u or not _check(c.password, u[0]["pw_hash"]):
        raise HTTPException(401, "Wrong email or password")
    return _start_session(str(u[0]["id"]), request)


@app.post("/api/auth/logout")
def logout(request: Request):
    db.q("delete from gtm.sessions where token=%s", (request.cookies.get("session", ""),))
    r = JSONResponse({"ok": True})
    r.delete_cookie("session")
    return r


@app.get("/api/me")
def me():
    return db.q("select email, is_admin from gtm.users where id=%s", (current_user.get(),))[0]


class NewTenant(BaseModel):
    name: str
    website: str | None = None


class Chat(BaseModel):
    message: str
    chat_id: UUID | None = None  # made by the browser; a new id starts a new chat, none = the latest chat


def _tenant(tid: str):
    if not db.q("select 1 from gtm.tenants where id=%s and owner_id=%s", (tid, current_user.get())):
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
    return db.q(f"select {TENANT_COLS} from gtm.tenants where owner_id=%s order by created_at desc", (current_user.get(),))


@app.post("/api/tenants")
def create_tenant(t: NewTenant):
    return db.q(f"insert into gtm.tenants (name, website, owner_id) values (%s, %s, %s) returning {TENANT_COLS}",
                (t.name, t.website, current_user.get()))[0]


@app.get("/api/tenants/{tid}/chats")
def chats(tid: str):
    _tenant(tid)
    return db.q("""select c.id, coalesce(c.title, left(f.content, 80)) title, c.summary, c.updated_at,
                          (select count(*) from gtm.chat_messages m where m.chat_id=c.id) messages
                   from gtm.chats c join lateral (select content from gtm.chat_messages m where m.chat_id=c.id order by id limit 1) f on true
                   where c.tenant_id=%s order by c.updated_at desc""", (tid,))


@app.get("/api/tenants/{tid}/chat")
def history(tid: str, chat_id: UUID | None = None):
    _tenant(tid)
    return db.q("""select role, content, tools, created_at from gtm.chat_messages where tenant_id=%s and chat_id =
                   coalesce(%s, (select id from gtm.chats where tenant_id=%s order by updated_at desc limit 1)) order by id""", (tid, chat_id, tid))


@app.post("/api/tenants/{tid}/chat")
def chat(tid: str, body: Chat):  # sync def -> runs in threadpool, long agent runs don't block the server
    _tenant(tid)
    try:
        return agent.run(tid, body.message, body.chat_id and str(body.chat_id))
    except LookupError as e:
        raise HTTPException(404, str(e))


@app.post("/api/tenants/{tid}/chat/stop")
def chat_stop(tid: str):
    _tenant(tid)
    agent.STOP.add(tid)
    return {"ok": True}


class Settings(BaseModel):
    outreach_paused: bool | None = None  # saved as control.settings' `paused`
    booking_url: str | None = None  # "" clears it
    tracking_domain: str | None = None  # "" turns open tracking off


@app.patch("/api/tenants/{tid}")
def tenant_settings(tid: str, body: Settings):
    _tenant(tid)
    try:
        control.settings(tid, actor="user", paused=body.outreach_paused, booking_url=body.booking_url, tracking_domain=body.tracking_domain)
    except ValueError as e:
        raise HTTPException(400, str(e))
    return db.q(f"select {TENANT_COLS} from gtm.tenants where id=%s", (tid,))[0]


@app.get("/api/tenants/{tid}/data")
def data(tid: str):
    _tenant(tid)
    return {t: db.select(t, limit=200) for t in DATA_TABLES}


@app.get("/api/tenants/{tid}/playbook")
def playbook(tid: str):
    _tenant(tid)
    return outreach.playbook(tid)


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
    linkedin_account: str | None = None  # "" = none: that channel is off for this strategy
    email_account: str | None = None


class NewKey(BaseModel):
    api_key: str
    label: str | None = None


def _hook_url(uid) -> str | None:
    url = os.environ.get("PUBLIC_URL")
    return f"{url}/api/webhooks/unipile?token={TICK_TOKEN}&user={uid}" if url and TICK_TOKEN else None


def _integration(uid) -> dict:
    return {**unipile.settings(unipile.user_cfg(uid)),
            "mailreach": bool(db.q("select 1 from gtm.users where id=%s and mailreach_key_enc is not null", (uid,)))}


class MailreachKey(BaseModel):
    api_key: str  # "" removes it


@app.put("/api/integrations/mailreach")
def set_mailreach(body: MailreachKey):
    key = body.api_key.strip()
    if key:
        try:
            mailbox.check_key(key)
        except Exception as e:
            raise HTTPException(400, f"MailReach rejected that key: {str(e)[:200]}")
    db.q("update gtm.users set mailreach_key_enc=%s where id=%s", (unipile.encrypt(key) if key else None, current_user.get()))
    return _integration(current_user.get())


def _own_key(kid: str) -> dict:
    rows = db.q("select * from gtm.unipile_keys where id=%s and user_id=%s", (kid, current_user.get()))
    if not rows:
        raise HTTPException(404, "no such Unipile key")
    return rows[0]


def _register_webhook(row: dict) -> str | None:
    """Register replies webhook under this key; remember (and return) why it failed, if it did."""
    uid, err = row["user_id"], None
    try:
        if not _hook_url(uid):
            raise RuntimeError("PUBLIC_URL/TICK_TOKEN aren't set")
        unipile.ensure_webhook(_hook_url(uid), unipile.decrypt(row["key_enc"]))
    except Exception as e:
        err = str(e)[:400]
        if "service API key" in err or "insufficient_permissions" in err:
            err = ("This is an Account API key, which Unipile doesn't allow to set up live events. In Unipile open API Keys, "
                   "Service Keys, create one and paste it here: it replaces this key and everything else is automatic. "
                   "Until then replies are picked up by the hourly sync.")
    db.q("update gtm.unipile_keys set webhook_error=%s where id=%s", (err, row["id"]))
    return err


@app.get("/api/integrations")
def get_integrations():
    uid = current_user.get()
    for row in db.q("select * from gtm.unipile_keys where user_id=%s and webhook_error is not null", (uid,)):
        _register_webhook(row)  # self-heals, e.g. once a lapsed Unipile subscription is active again
    return _integration(uid)


@app.post("/api/integrations/keys")
def add_key(body: NewKey):
    uid, key = current_user.get(), body.api_key.strip()
    if not key:
        raise HTTPException(400, "paste a Unipile API key")
    try:
        accts = unipile.listed.__wrapped__(key)  # validate against Unipile before storing
    except Exception as e:
        raise HTTPException(400, f"Unipile rejected that key: {e}")
    try:
        enc = unipile.encrypt(key)
    except RuntimeError as e:
        raise HTTPException(500, str(e))
    label = (body.label or "").strip() or next((a.get("name") for a in accts if a.get("name")), None)
    old = _superseded(uid, key, {a["id"] for a in accts})
    row = (db.q("update gtm.unipile_keys set key_enc=%s where id=%s returning *", (enc, old)) if old else
           db.q("insert into gtm.unipile_keys (user_id, key_enc, label) values (%s,%s,%s) returning *", (uid, enc, label)))[0]
    _register_webhook(row)
    return _integration(uid)


def _superseded(uid, key: str, ids: set) -> str | None:
    """The user's existing key that this one replaces: the same key again, or one whose accounts it fully covers
    (e.g. a Service Key for the workspace whose Account key they added first)."""
    for r in db.q("select id, key_enc from gtm.unipile_keys where user_id=%s order by created_at", (uid,)):
        try:
            k = unipile.decrypt(r["key_enc"])
            theirs = {a["id"] for a in unipile.listed.__wrapped__(k)}
        except Exception:  # unreadable or revoked key: can't tell, leave it alone
            continue
        # keys read <id>.app_<workspace>.<secret>; with no accounts yet, the workspace is what ties two keys together
        same_app = "." in key and k.split(".")[1:2] == key.split(".")[1:2]
        if k == key or (theirs <= ids and (theirs or same_app)):
            return r["id"]
    return None


@app.delete("/api/integrations/keys/{kid}")
def remove_key(kid: str):
    row = _own_key(kid)
    try:
        key = unipile.decrypt(row["key_enc"])
        gone = [a["id"] for a in unipile.listed.__wrapped__(key)]
    except Exception:
        key, gone = None, []
    try:
        if key and _hook_url(row["user_id"]):
            unipile.drop_webhook(_hook_url(row["user_id"]), key)  # stop Unipile posting to us
    except Exception as e:  # best effort: an Account key can't, and never created one
        print("webhook removal failed:", str(e)[:200])
    for kind in unipile.KINDS:  # strategies stop using this key's accounts
        db.q(f"update gtm.tenants set unipile_{kind}_account=null where owner_id=%s and unipile_{kind}_account = any(%s)", (row["user_id"], gone))
    db.q("delete from gtm.unipile_keys where id=%s", (kid,))
    return _integration(row["user_id"])


@app.post("/api/integrations/keys/{kid}/webhook")
def retry_webhook(kid: str):
    row = _own_key(kid)
    _register_webhook(row)
    return _integration(row["user_id"])


def _listed(key: str) -> tuple:
    try:
        return unipile.listed(key)
    except Exception:  # one broken key must not block the others
        return ()


class Connect(BaseModel):
    kind: str
    key_id: str | None = None
    account_id: str | None = None  # reconnect this account instead of adding one


@app.post("/api/integrations/connect")
def connect_account(body: Connect, request: Request):
    if body.kind not in unipile.KINDS:
        raise HTTPException(400, "kind must be linkedin or email")
    try:
        pairs = unipile._keys(unipile.user_cfg(current_user.get()))
        if body.account_id:  # only an account behind one of this user's own keys
            key = next((k for _, k in pairs if any(a["id"] == body.account_id for a in _listed(k))), None)
            if not key:
                raise RuntimeError("no such account")
        else:
            key = next((k for r, k in pairs if str(r["id"]) == body.key_id), pairs[0][1])
        base = os.environ.get("PUBLIC_URL") or str(request.base_url).rstrip("/")
        return {"url": unipile.connect_link(key, body.kind, f"{base}/#integrations", body.account_id)}
    except Exception as e:
        raise HTTPException(400, str(e)[:300])


@app.get("/api/tenants/{tid}/unipile")
def get_unipile(tid: str):
    _tenant(tid)
    return unipile.settings()


@app.put("/api/tenants/{tid}/unipile")
def set_unipile(tid: str, body: UnipileSettings):
    _tenant(tid)
    upd = {f"unipile_{k}_account": getattr(body, f"{k}_account") or None
           for k in unipile.KINDS if getattr(body, f"{k}_account") is not None}
    if upd:
        db.q(f"update gtm.tenants set {', '.join(f'{c} = %s' for c in upd)} where id = %s", [*upd.values(), tid])
    return unipile.settings()


@app.post("/api/tenants/{tid}/prospects")
async def upload_prospects(tid: str, file: UploadFile = File(...), objective: str = Form(...)):
    _tenant(tid)
    data = await file.read()
    if len(data) > 5 * 1024 * 1024:
        raise HTTPException(400, "file too large (max 5 MB)")
    try:
        res = await run_in_threadpool(outreach.import_prospects, tid, file.filename or "upload.csv", data, objective.strip())
    except Exception as e:
        raise HTTPException(400, f"could not read sheet: {e}")
    return res  # added paused; POST .../prospects/start releases them


@app.post("/api/tenants/{tid}/prospects/start")
def start_prospects(tid: str):
    _tenant(tid)
    r = control.act(tid, "start", "all", actor="user")
    return {"started": r["changed"], "blockers": r.get("campaign_now", {}).get("blockers", []), "timing": r.get("timing")}


@app.get("/api/tenants/{tid}/status")
def campaign_status(tid: str):
    _tenant(tid)
    return control.snapshot(tid)


@app.get("/api/tenants/{tid}/mailbox")
def mailbox_status(tid: str):
    _tenant(tid)
    return control.mailbox_card(tid)


@app.post("/api/tenants/{tid}/mailbox/{op}")
def mailbox_op(tid: str, op: str):
    _tenant(tid)
    try:
        if op == "resume":
            control.resume_mailbox(tid, actor="user")
        elif op == "test":
            box = outreach.health(tid, fresh=True).get("mailbox")
            if not box:
                raise ValueError("no working email account is picked for this strategy")
            mailbox.start_test(tid, box)
            control.audit(tid, "user", "inbox test started", {"mailbox": box["address"]})
        else:
            raise ValueError("unknown op")
    except (ValueError, RuntimeError) as e:
        raise HTTPException(400, str(e)[:300])
    return control.mailbox_card(tid)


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


def _own_prospect(pid: str):
    if not db.q("select 1 from gtm.prospects p join gtm.tenants t on t.id=p.tenant_id where p.id=%s and t.owner_id=%s",
                (pid, current_user.get())):
        raise HTTPException(404)


@app.get("/api/prospects/{pid}")
def prospect(pid: str):
    _own_prospect(pid)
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
    _own_prospect(pid)
    if body.op not in sets:
        raise HTTPException(400, "unknown op")
    p = db.q(f"update gtm.prospects set {sets[body.op]}, updated_at = now() where id=%s returning tenant_id, name, email", (pid,))[0]
    control.audit(p["tenant_id"], "user", body.op, {"prospect": p["name"] or p["email"]})
    if body.op == "run":
        bg.add_task(outreach.step, pid, "the human asked you to look at this prospect now")
    return {"ok": True}


@app.api_route("/api/tick", methods=["GET", "POST"])
def tick(bg: BackgroundTasks):
    db.q("select 1")  # unreachable = 503, which fails the GitHub job, and GitHub emails us
    bg.add_task(outreach.tick)  # return immediately; cron callers don't wait on LLM calls
    return {"queued": True}


@app.post("/api/webhooks/unipile")
async def unipile_webhook(request: Request, bg: BackgroundTasks, tenant: str | None = None, user: str | None = None):
    bg.add_task(outreach.on_webhook, await request.json(), tenant, user)
    return {"ok": True}


def _scheduler():
    """Run the tick every outreach.TICK, and shortly after a reply comes in."""
    _db_ready.wait()
    url = os.environ.get("PUBLIC_URL")
    if url and TICK_TOKEN:
        try:
            print("webhook:", unipile.ensure_webhook(f"{url}/api/webhooks/unipile?token={TICK_TOKEN}"))
        except Exception as e:
            print("webhook registration failed:", e)
        try:
            for row in db.q("select * from gtm.unipile_keys"):  # endpoints made by older versions get today's events too
                print("webhook for key", row["id"], _register_webhook(row) or "ok")
        except Exception as e:  # must not stop the tick loop below
            print("webhook refresh failed:", e)
    while True:
        try:
            r = outreach.tick()
            print("tick:", r)
            if "skipped" in r:
                outreach.WAKE.set()  # another tick holds the lock and may already be past a reply we were woken for
        except Exception as e:
            print("tick failed:", e)
        if outreach.WAKE.wait(outreach.TICK.total_seconds()):
            outreach.WAKE.clear()  # before the delay: a reply that lands during it gets its own tick
            time.sleep(outreach.REPLY_DELAY[1] + 5)


def _keep_awake():
    """Ping our own public URL so the free Render instance doesn't idle to sleep (15 min). Never touches the database."""
    url = os.environ.get("PUBLIC_URL")
    while url:
        time.sleep(600)
        try:
            httpx.get(f"{url}/healthz", timeout=30)
        except Exception as e:
            print("keep-awake ping failed:", e)


if os.environ.get("RUN_SCHEDULER") == "1":
    threading.Thread(target=_scheduler, daemon=True).start()
    threading.Thread(target=_keep_awake, daemon=True).start()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)
