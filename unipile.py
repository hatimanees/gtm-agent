"""Thin Unipile v2 client (LinkedIn + email). Spec: https://api.unipile.com/v2/openapi.json
Each tenant may bring its own Unipile API key (stored Fernet-encrypted in gtm.tenants); calls resolve the key and
sender accounts from db.current_tenant, falling back to the shared UNIPILE_API_KEY."""
import base64
import functools
import hashlib
import os
import re
from urllib.parse import unquote

import httpx
from cryptography.fernet import Fernet

import db

BASE = "https://api.unipile.com/v2"
KINDS = ("linkedin", "email")
_http = httpx.Client(timeout=60)


def _fernet() -> Fernet:
    secret = os.environ.get("SECRET_KEY")
    if not secret:
        raise RuntimeError("SECRET_KEY env var is required to store per-company Unipile keys")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(secret.encode()).digest()))


def encrypt(key: str) -> str:
    return _fernet().encrypt(key.encode()).decode()


def _cfg() -> dict:
    """Current tenant's Unipile settings ({} = no tenant / shared key, first running accounts)."""
    # ponytail: one DB read per Unipile call; cache per tick if that ever shows up in latency.
    tid = db.current_tenant.get(None)
    rows = db.q("select unipile_key_enc, unipile_linkedin_account, unipile_email_account, "
                "exists (select 1 from gtm.users u where u.id = t.owner_id and u.is_admin) shared_ok from gtm.tenants t where id=%s",
                (tid,)) if tid else []
    return rows[0] if rows else {}


def _key(cfg: dict) -> str:
    enc = cfg.get("unipile_key_enc")
    if enc:
        return _fernet().decrypt(enc.encode()).decode()
    if cfg and not cfg.get("shared_ok"):  # open sign-up: only admins' companies may send from the shared accounts
        raise RuntimeError("No Unipile key yet. Paste your Unipile API key on the Outreach tab to connect LinkedIn and email.")
    return os.environ["UNIPILE_API_KEY"]


def call(method: str, path: str, key: str | None = None, **kw):
    r = _http.request(method, BASE + path, headers={"X-API-KEY": key or _key(_cfg()),
                                                    "accept": "application/json"}, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"unipile {method} {path} -> {r.status_code}: {r.text[:400]}")
    return r.json() if r.content else {}


def _kind(a: dict) -> str | None:
    return "linkedin" if a["provider"] == "linkedin" else "email" if a["provider"] in ("google", "outlook", "imap") else None


@functools.lru_cache(maxsize=64)
def running(key: str) -> tuple:
    """Connected, running accounts behind one API key (cached; settings() refreshes)."""
    return tuple(a for a in call("GET", "/accounts", key=key)["data"] if a.get("status") == "running")


def _pick(accts, cfg: dict) -> dict:
    """The tenant's chosen account per kind; else the first running one. A chosen account that stopped running is
    NOT silently swapped for another: it's missing, so sends fail loudly and get flagged."""
    out = {}
    for kind in KINDS:
        mine = [a for a in accts if _kind(a) == kind]
        chosen = cfg.get(f"unipile_{kind}_account")
        a = next((a for a in mine if a["id"] == chosen), None) if chosen else (mine[0] if mine else None)
        if a:
            out[kind] = a
    return out


def accounts() -> dict:
    """{'linkedin': account, 'email': account} the current tenant sends from."""
    cfg = _cfg()
    return _pick(running(_key(cfg)), cfg)


def settings() -> dict:
    """What the dashboard shows. Never returns the key itself, only its last 4 chars."""
    cfg = _cfg()
    out = {"own_key": bool(cfg.get("unipile_key_enc")), "key_hint": None, "accounts": [], "error": None,
           **{f"{k}_account": cfg.get(f"unipile_{k}_account") for k in KINDS}}
    try:
        key = _key(cfg)
        out["key_hint"] = "..." + key[-4:] if out["own_key"] else None
        running.cache_clear()
        out["accounts"] = [{"id": a["id"], "kind": _kind(a), "provider": a["provider"], "name": a.get("name")}
                           for a in running(key) if _kind(a)]
    except Exception as e:
        out["error"] = str(e)[:300]
    return out


def acc(kind: str) -> str:
    a = accounts().get(kind)
    if not a:
        raise RuntimeError(f"no running {kind} account connected in Unipile")
    return a["id"]


def li_public_id(url: str) -> str | None:
    m = re.search(r"linkedin\.com/in/([^/?#]+)", url or "")
    return unquote(m.group(1)) if m else None


def li_profile(user: str) -> dict:
    return call("GET", f"/{acc('linkedin')}/users/{user}", params={"with_sections": "linkedin_experience_preview"})


def li_invite(user_id: str, note: str = ""):
    body = {"user_id": user_id, **({"message": note} if note else {})}
    return call("POST", f"/{acc('linkedin')}/users/me/relation-requests", json=body)


def li_pending_ids() -> set[str]:
    """Provider ids of people we've invited who haven't accepted yet (one call covers every prospect)."""
    # ponytail: first 100 only; paginate with cursor once more than 100 invites are pending at once.
    data = call("GET", f"/{acc('linkedin')}/users/me/relation-requests", params={"type": "sent", "limit": 100})["data"]
    return {r["user"]["id"] for r in data if r.get("user")}


def li_send(text: str, chat_id: str | None, user_id: str, attachments: list[dict] | None = None) -> tuple[str, str | None]:
    """Send a LinkedIn DM (attachments: [{filename, content_type, content(base64)}]); returns (chat_id, message_id)."""
    body = {"text": text, **({"attachments": attachments} if attachments else {})}
    if chat_id:
        r = call("POST", f"/{acc('linkedin')}/chats/{chat_id}/messages/send", json=body)
    else:
        r = call("POST", f"/{acc('linkedin')}/inboxes/CLASSIC_PRIMARY/chats/send", json={**body, "users_ids": user_id})
        chat_id = r["chat_id"]
    mid = r.get("message_id")
    return chat_id, (mid[0] if isinstance(mid, list) else mid)


def li_chat_for(user_id: str) -> str | None:
    found = call("GET", f"/{acc('linkedin')}/users/{user_id}/chat").get("data") or []
    return found[0]["chat_id"] if found else None


def li_messages(chat_id: str, limit: int = 30) -> list[dict]:
    return call("GET", f"/{acc('linkedin')}/chats/{chat_id}/messages", params={"limit": limit})["data"]


def send_email(to: str, name: str | None, subject: str, text: str, reply_to_id: str | None = None,
               attachments: list[dict] | None = None) -> str:
    body = {"to": [{"email": to, **({"display_name": name} if name else {})}], "subject": subject, "plain_text": text,
            **({"attachments": attachments} if attachments else {})}
    if reply_to_id:
        body["reply_to_provider_id"] = reply_to_id
    return call("POST", f"/{acc('email')}/emails/send", json=body).get("id")


def emails_from(addr: str, after: str, limit: int = 10) -> list[dict]:
    return call("GET", f"/{acc('email')}/emails", params={"from": addr, "after": after, "limit": limit})["data"]


def ensure_webhook(url: str):
    """Register (once) the webhook that wakes the agent on replies, acceptances and bounces."""
    events = ["message.new", "email.new", "email.new.bounce", "relation.new"]
    existing = call("GET", "/webhooks/endpoints/").get("data") or []
    if any(w.get("url") == url for w in existing):
        return "exists"
    call("POST", "/webhooks/endpoints/", json={"url": url, "trigger_events": events, "description": "gtm-agent outreach"})
    return "created"


if __name__ == "__main__":
    os.environ.setdefault("SECRET_KEY", "self-check")
    enc = encrypt("sk_live_abc")
    assert enc != "sk_live_abc" and _key({"unipile_key_enc": enc}) == "sk_live_abc"
    li1, li2, gm = ({"id": "L1", "provider": "linkedin"}, {"id": "L2", "provider": "linkedin"}, {"id": "G", "provider": "google"})
    assert _pick([li1, li2, gm], {}) == {"linkedin": li1, "email": gm}
    assert _pick([li1, li2, gm], {"unipile_linkedin_account": "L2"})["linkedin"] == li2
    assert "linkedin" not in _pick([li1, gm], {"unipile_linkedin_account": "gone"})  # never falls back to someone else's account
    assert li_public_id("https://www.linkedin.com/in/mohd-saayem/") == "mohd-saayem"
    assert li_public_id("linkedin.com/in/j%C3%B6rg?trk=x") == "jörg"
    assert li_public_id("https://example.com") is None
    print("unipile self-check ok")
