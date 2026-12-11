"""Thin Unipile v2 client (LinkedIn + email). Spec: https://api.unipile.com/v2/openapi.json"""
import functools
import os
import re
from urllib.parse import unquote

import httpx

BASE = "https://api.unipile.com/v2"
_http = httpx.Client(timeout=60)


def call(method: str, path: str, **kw):
    r = _http.request(method, BASE + path, headers={"X-API-KEY": os.environ["UNIPILE_API_KEY"],
                                                    "accept": "application/json"}, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"unipile {method} {path} -> {r.status_code}: {r.text[:400]}")
    return r.json() if r.content else {}


@functools.cache
def accounts() -> dict:
    """{'linkedin': account, 'email': account} from the connected, running accounts."""
    out = {}
    for a in call("GET", "/accounts")["data"]:
        if a.get("status") != "running":
            continue
        kind = "linkedin" if a["provider"] == "linkedin" else "email" if a["provider"] in ("google", "outlook", "imap") else None
        if kind and kind not in out:
            out[kind] = a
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


def li_send(text: str, chat_id: str | None, user_id: str) -> tuple[str, str | None]:
    """Send a LinkedIn DM; returns (chat_id, message_id)."""
    if chat_id:
        r = call("POST", f"/{acc('linkedin')}/chats/{chat_id}/messages/send", json={"text": text})
    else:
        r = call("POST", f"/{acc('linkedin')}/inboxes/CLASSIC_PRIMARY/chats/send", json={"text": text, "users_ids": user_id})
        chat_id = r["chat_id"]
    mid = r.get("message_id")
    return chat_id, (mid[0] if isinstance(mid, list) else mid)


def li_chat_for(user_id: str) -> str | None:
    found = call("GET", f"/{acc('linkedin')}/users/{user_id}/chat").get("data") or []
    return found[0]["chat_id"] if found else None


def li_messages(chat_id: str, limit: int = 30) -> list[dict]:
    return call("GET", f"/{acc('linkedin')}/chats/{chat_id}/messages", params={"limit": limit})["data"]


def send_email(to: str, name: str | None, subject: str, text: str, reply_to_id: str | None = None) -> str:
    body = {"to": [{"email": to, **({"display_name": name} if name else {})}], "subject": subject, "plain_text": text}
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
    assert li_public_id("https://www.linkedin.com/in/mohd-saayem/") == "mohd-saayem"
    assert li_public_id("linkedin.com/in/j%C3%B6rg?trk=x") == "jörg"
    assert li_public_id("https://example.com") is None
    print("unipile self-check ok")
