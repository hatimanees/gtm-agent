"""Thin Unipile v2 client (LinkedIn + email). Spec: https://api.unipile.com/v2/openapi.json
Each user connects one or more Unipile API keys on the Integrations page (Fernet-encrypted in gtm.unipile_keys); each
strategy (tenant) picks which of the accounts behind them it sends from. Only admins' strategies may fall back to the shared UNIPILE_API_KEY."""
import base64
import datetime as dt
import functools
import hashlib
import html
import os
import re
from urllib.parse import unquote

import httpx
from cryptography.fernet import Fernet

import db

BASE = "https://api.unipile.com/v2"
KINDS = ("linkedin", "email")
# Every event type in the v2 spec: our endpoint subscribes to all of them; outreach.on_webhook picks what to act on.
EVENTS = """account.status.disconnected account.status.running account.status.errored account.status.degraded account.status.partial
account.locked account.unlocked account.add account.reconnect account.remove
account.initial_sync.running account.initial_sync.failed account.initial_sync.completed
message.new message.update message.delete message.receipt.read message.receipt.delivery message.reaction.new message.reaction.delete
chat.delete chat.update email.new email.new.bounce email.update email.delete email.draft.new email.draft.delete
email.folder.create email.folder.update email.folder.delete calendar.create calendar.update calendar.delete
calendar.event.new calendar.event.update calendar.event.delete tracking.open tracking.click relation.new follower.new blocked.new""".split()
_http = httpx.Client(timeout=60)


def _fernet() -> Fernet:
    secret = os.environ.get("SECRET_KEY")
    if not secret:
        raise RuntimeError("SECRET_KEY env var is required to store per-company Unipile keys")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(secret.encode()).digest()))


def encrypt(key: str) -> str:
    return _fernet().encrypt(key.encode()).decode()


def decrypt(enc: str) -> str:
    return _fernet().decrypt(enc.encode()).decode()


_KEYS = ("array(select json_build_object('id', k.id, 'enc', k.key_enc, 'label', k.label, 'webhook_error', k.webhook_error) "
         "from gtm.unipile_keys k where k.user_id = {uid} order by k.created_at)")


def _cfg() -> dict:
    """Current tenant's Unipile settings: its owner's keys (plus a legacy per-strategy key) and its chosen accounts.
    {} = no tenant (shared key)."""
    # ponytail: one DB read per Unipile call; cache per tick if that ever shows up in latency.
    tid = db.current_tenant.get(None)
    rows = db.q(f"select {_KEYS.format(uid='t.owner_id')} keys, t.unipile_key_enc legacy, t.unipile_linkedin_account, "
                "t.unipile_email_account, coalesce(u.is_admin, false) shared_ok "
                "from gtm.tenants t left join gtm.users u on u.id = t.owner_id where t.id=%s", (tid,)) if tid else []
    if not rows:
        return {}
    r = rows[0]
    r["keys"] = list(r["keys"] or []) + ([{"id": None, "enc": r.pop("legacy")}] if r.get("legacy") else [])
    return r


def user_cfg(uid) -> dict:
    """A user's own integrations (the Integrations page): their keys, or the shared one if they're an admin."""
    rows = db.q(f"select {_KEYS.format(uid='u.id')} keys, is_admin shared_ok from gtm.users u where id=%s", (uid,))
    return rows[0] if rows else {"keys": [], "shared_ok": False}


def _keys(cfg: dict) -> list[tuple]:
    """[(key row, api key)]. Admins with no key of their own fall back to the shared one."""
    ks = [(k, decrypt(k["enc"])) for k in cfg.get("keys") or []]
    if ks:
        return ks
    if cfg and not cfg.get("shared_ok"):  # open sign-up: only admins may send from the shared accounts
        raise RuntimeError("Unipile isn't connected. Add your Unipile API key on the Integrations page.")
    return [({"id": "shared"}, os.environ["UNIPILE_API_KEY"])]


def _key(cfg: dict) -> str:
    return _keys(cfg)[0][1]


def call(method: str, path: str, key: str | None = None, **kw):
    r = _http.request(method, BASE + path, headers={"X-API-KEY": key or _key(_cfg()),
                                                    "accept": "application/json"}, **kw)
    if r.status_code == 403 and "inactive_subscription" in r.text:
        raise RuntimeError("This Unipile workspace has no active subscription. Activate it at dashboard.unipile.com, then reload.")
    if r.status_code >= 400:
        raise RuntimeError(f"unipile {method} {path} -> {r.status_code}: {r.text[:400]}")
    return r.json() if r.content else {}


def _kind(a: dict) -> str | None:
    return "linkedin" if a["provider"] == "linkedin" else "email" if a["provider"] in ("google", "outlook", "imap") else None


@functools.lru_cache(maxsize=64)
def listed(key: str) -> tuple:
    """Every account behind one API key, whatever its status (cached; settings() and account.* webhooks refresh)."""
    # ponytail: first 100 only; paginate with offset once a workspace holds more.
    return tuple(call("GET", "/accounts", key=key, params={"limit": 100})["data"])


def running(key: str) -> tuple:
    return tuple(a for a in listed(key) if a.get("status") == "running")


def _all(cfg: dict) -> list[dict]:
    """Running accounts across all of the cfg's keys, each tagged with the key it lives under. A broken key is skipped."""
    out = []
    for row, key in _keys(cfg):
        try:
            out += [{**a, "_key": key, "_key_id": row["id"]} for a in running(key)]
        except Exception:
            pass
    return out


def _pick(accts, cfg: dict) -> dict:
    """The strategy's chosen account per kind. Nothing is used by default: no choice (or a chosen account that stopped
    running) means that channel is missing, so sends fail loudly and get flagged."""
    out = {}
    for kind in KINDS:
        a = next((a for a in accts if _kind(a) == kind and a["id"] == cfg.get(f"unipile_{kind}_account")), None)
        if a:
            out[kind] = a
    return out


def accounts() -> dict:
    """{'linkedin': account, 'email': account} the current tenant sends from (each carries its own '_key')."""
    cfg = _cfg()
    return _pick(_all(cfg), cfg)


def settings(cfg: dict | None = None) -> dict:
    """What the dashboard shows (current strategy, or a user_cfg()). Never returns a key itself, only its last 4 chars."""
    cfg = _cfg() if cfg is None else cfg
    out = {"own_key": bool(cfg.get("keys")), "shared": not cfg.get("keys") and bool(cfg.get("shared_ok")),
           "keys": [], "accounts": [], "error": None, **{f"{k}_account": cfg.get(f"unipile_{k}_account") for k in KINDS}}
    try:
        pairs = _keys(cfg)
    except Exception as e:
        out["error"] = str(e)[:300]
        return out
    listed.cache_clear()
    for row, key in pairs:
        k = {"id": row["id"], "label": row.get("label"), "hint": "..." + key[-4:], "webhook_error": row.get("webhook_error"), "error": None}
        try:
            k["accounts"] = [{"id": a["id"], "kind": _kind(a), "provider": a["provider"], "name": a.get("name"), "status": a.get("status")}
                             for a in listed(key) if _kind(a)]
        except Exception as e:
            k["accounts"], k["error"] = [], str(e)[:300]
        out["accounts"] += k["accounts"]
        out["keys"].append(k)
    if all(k["error"] for k in out["keys"]):
        out["error"] = out["keys"][0]["error"]
    return out


def _on(kind: str) -> tuple[str, str]:
    """(api key, account id) this strategy uses for a channel."""
    a = accounts().get(kind)
    if not a:
        raise RuntimeError(f"no {kind} account selected for this strategy (pick one on its Outreach tab), or it stopped running in Unipile")
    return a["_key"], a["id"]


def acc(kind: str) -> str:
    return _on(kind)[1]


def _as(kind: str, method: str, path: str, **kw):
    """Call Unipile as the strategy's chosen account for a channel, under whichever key that account lives."""
    key, aid = _on(kind)
    return call(method, f"/{aid}{path}", key=key, **kw)


def connect_link(key: str, kind: str, redirect: str, account_id: str | None = None) -> str:
    """Unipile's hosted sign-in, so a user adds (or, with account_id, reconnects) an account without opening Unipile's dashboard."""
    exp = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    providers = ["linkedin"] if kind == "linkedin" else ["google", "outlook", "imap"]
    target = {"account_id": account_id} if account_id else {"providers": providers}  # the API takes one or the other
    return call("POST", "/auth/link", key=key, json={"expires_on": exp, "redirect_uri": redirect, **target})["link"]


def li_public_id(url: str) -> str | None:
    m = re.search(r"linkedin\.com/in/([^/?#]+)", url or "")
    return unquote(m.group(1)) if m else None


def li_profile(user: str) -> dict:
    return _as("linkedin", "GET", f"/users/{user}", params={"with_sections": "linkedin_experience_preview"})


def li_invite(user_id: str, note: str = ""):
    body = {"user_id": user_id, **({"message": note} if note else {})}
    return _as("linkedin", "POST", "/users/me/relation-requests", json=body)


def li_pending_ids() -> set[str]:
    """Provider ids of people we've invited who haven't accepted yet (one call covers every prospect)."""
    # ponytail: first 100 only; paginate with cursor once more than 100 invites are pending at once.
    data = _as("linkedin", "GET", "/users/me/relation-requests", params={"type": "sent", "limit": 100})["data"]
    return {r["user"]["id"] for r in data if r.get("user")}


def li_send(text: str, chat_id: str | None, user_id: str, attachments: list[dict] | None = None) -> tuple[str, str | None]:
    """Send a LinkedIn DM (attachments: [{filename, content_type, content(base64)}]); returns (chat_id, message_id)."""
    body = {"text": text, **({"attachments": attachments} if attachments else {})}
    if chat_id:
        r = _as("linkedin", "POST", f"/chats/{chat_id}/messages/send", json=body)
    else:
        r = _as("linkedin", "POST", "/inboxes/CLASSIC_PRIMARY/chats/send", json={**body, "users_ids": user_id})
        chat_id = r["chat_id"]
    mid = r.get("message_id")
    return chat_id, (mid[0] if isinstance(mid, list) else mid)


def li_chat_for(user_id: str) -> str | None:
    found = _as("linkedin", "GET", f"/users/{user_id}/chat").get("data") or []
    return found[0]["chat_id"] if found else None


def li_messages(chat_id: str, limit: int = 30) -> list[dict]:
    return _as("linkedin", "GET", f"/chats/{chat_id}/messages", params={"limit": limit})["data"]


def to_html(text: str) -> str:
    """The same plain-looking email as HTML, which open tracking needs."""
    linked = re.sub(r"https?://[^\s<]+[^\s<.,;:!?)\]]", lambda m: f'<a href="{m[0]}">{m[0]}</a>', html.escape(text))
    return "<div>" + linked.replace("\n", "<br>") + "</div>"


def send_email(to: str | list[str], name: str | None, subject: str, text: str, reply_to_id: str | None = None,
               attachments: list[dict] | None = None, track: tuple[str, str] | None = None) -> str:
    """track = (label that comes back with each open, our own tracking domain)."""
    body = {"to": [{"email": a, **({"display_name": name} if name else {})} for a in ([to] if isinstance(to, str) else to)],
            "subject": subject, "plain_text": text, **({"attachments": attachments} if attachments else {})}
    if track:
        body |= {"html": to_html(text), "tracking_options": {"opens": True, "label": track[0], "custom_domain": track[1]}}
    if reply_to_id:
        body["reply_to_provider_id"] = reply_to_id
    return _as("email", "POST", "/emails/send", json=body).get("id")


def email_exists(eid: str) -> bool:
    """Is this message in the mailbox we send from now? Only a definite "not found" is a no; other errors are raised."""
    try:
        _as("email", "GET", f"/emails/{eid}")
        return True
    except RuntimeError as e:
        if "resource_not_found" in str(e):
            return False
        raise


def emails_from(addr: str, after: str, limit: int = 10) -> list[dict]:
    return _as("email", "GET", "/emails", params={"from": addr, "after": after, "limit": limit})["data"]


def ensure_webhook(url: str, key: str | None = None):
    """Make sure our endpoint exists under this key, is enabled and gets every event. Needs a Service (or scoped) key."""
    w = _endpoint(url, key)
    if not w:
        call("POST", "/webhooks/endpoints/", key=key, json={"url": url, "trigger_events": EVENTS, "description": "gtm-agent outreach"})
        return "created"
    if set(EVENTS) <= set(w.get("trigger_events") or []) and w.get("enabled", True):
        return "exists"
    call("PATCH", f"/webhooks/endpoints/{w['id']}", key=key, json={"trigger_events": EVENTS, "enabled": True})
    return "updated"


def _endpoint(url: str, key: str | None) -> dict | None:
    existing = call("GET", "/webhooks/endpoints/", key=key, params={"limit": 100}).get("data") or []
    return next((w for w in existing if w.get("url") == url), None)


def drop_webhook(url: str, key: str):
    w = _endpoint(url, key)
    if w:
        call("DELETE", f"/webhooks/endpoints/{w['id']}", key=key)


if __name__ == "__main__":
    os.environ.setdefault("SECRET_KEY", "self-check")
    enc = encrypt("sk_live_abc")
    assert enc != "sk_live_abc" and _key({"keys": [{"id": "k", "enc": enc}]}) == "sk_live_abc"
    li1, li2, gm = ({"id": "L1", "provider": "linkedin"}, {"id": "L2", "provider": "linkedin"}, {"id": "G", "provider": "google"})
    assert _pick([li1, li2, gm], {}) == {}  # nothing is used until the strategy picks it
    assert _pick([li1, li2, gm], {"unipile_email_account": "G"}) == {"email": gm}
    assert _pick([li1, li2, gm], {"unipile_linkedin_account": "L2"})["linkedin"] == li2
    assert "linkedin" not in _pick([li1, gm], {"unipile_linkedin_account": "gone"})  # never falls back to someone else's account
    sent, w, real = [], {"id": "we_1", "url": "u", "enabled": True, "trigger_events": ["message.new"]}, call
    found = []
    call = lambda m, p, key=None, **kw: {"data": found} if m == "GET" else sent.append((m, p, kw.get("json"))) or {}
    assert ensure_webhook("u") == "created" and sent[-1][2]["trigger_events"] == EVENTS
    found = [w]
    assert ensure_webhook("u") == "updated" and sent[-1][:2] == ("PATCH", "/webhooks/endpoints/we_1")  # old 4-event endpoints upgrade
    found = [{**w, "trigger_events": EVENTS}]
    assert ensure_webhook("u") == "exists" and len(sent) == 2
    call = real
    assert li_public_id("https://www.linkedin.com/in/mohd-saayem/") == "mohd-saayem"
    assert li_public_id("linkedin.com/in/j%C3%B6rg?trk=x") == "jörg"
    assert li_public_id("https://example.com") is None
    assert to_html("a <b> & c\nsee https://x.io/p?a=1&b=2.") == '<div>a &lt;b&gt; &amp; c<br>see <a href="https://x.io/p?a=1&amp;b=2">https://x.io/p?a=1&amp;b=2</a>.</div>'
    print("unipile self-check ok")
