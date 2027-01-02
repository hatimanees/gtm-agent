"""Mailbox health: address checks before sending, the slow ramp, and when a mailbox must stop.
Status is always computed from what really happened (touches), so nothing can drift: Stop (a problem), Warming (ramp), Ready."""
import datetime as dt
import os
import re
import socket
import time

import httpx
from psycopg.types.json import Jsonb

import db
import unipile

FULL = 40                 # emails a day for a fully warmed mailbox; add mailboxes to grow
RAMP_DAY = 5              # a day counts towards the ramp once this many emails went out
MAX_BOUNCE = 0.02         # of the people emailed in the last 30 days...
MIN_BOUNCES = 2           # ...but one bounce alone never stops a mailbox
MIN_INBOX = 0.90          # of an inbox test
RECHECK = dt.timedelta(days=90)   # an address check goes stale: people change jobs
TEST_EVERY = dt.timedelta(days=7)
_http = httpx.Client(timeout=30)


def _now():
    return dt.datetime.now(dt.timezone.utc)


def ramp_cap(days: int) -> int:
    """Emails allowed today after `days` earlier sending days: 5-9 in week 1, 10-18 in week 2, 20-38 in weeks 3-4, then 40."""
    return 5 + days if days < 5 else 2 * days if days < 20 else FULL


# ---------------------------------------------------------------- does this address exist?

class CheckFailed(Exception):
    """The checker couldn't be reached or has no credits. Nothing is sent to an unchecked address."""


def _apollo(method, path, **kw):
    try:
        return _http.request(method, f"https://api.apollo.io/api/v1/{path}", headers={"x-api-key": os.environ.get("APOLLO_API_KEY", "")}, **kw)
    except httpx.HTTPError as e:
        raise CheckFailed(f"address checker unreachable ({type(e).__name__})") from e


def _verdict(row: dict) -> tuple[str, str]:
    """(ok | bad | risky, the validator's own word). risky = it can't tell, e.g. a domain that accepts mail for any name."""
    if row.get("error"):
        raise CheckFailed(f"address check refused: {row['error'].get('code') or row['error']}")
    raw = ((row.get("data_sources") or {}).get("success_step") or {}).get("raw_vendor_status") or "unknown"
    return "ok" if row.get("validation_status") == "validated" else "bad" if raw == "invalid" else "risky", raw


def check_address(email: str) -> tuple[str, str]:
    """Ask Apollo's validator about one address (1 credit)."""
    # ponytail: one address per request, right before its first email, so credits are only spent on people about to be written to.
    r = _apollo("POST", "enrich", json={"action": "email_verifier", "action_type": "tool", "poll_only": True, "input_attributes": [{"email": email}]})
    if r.status_code == 422:
        return "bad", "malformed"
    if r.status_code >= 400:
        raise CheckFailed(f"address checker answered {r.status_code}: {r.text[:200]}")
    rid = r.json()["request_id"]
    for _ in range(12):
        time.sleep(2)
        r = _apollo("GET", f"webhook_result/{rid}")
        if r.status_code == 200:
            rows = (r.json().get("webhook_result") or {}).get("results") or []
            if not rows:
                raise CheckFailed("address checker returned no result")
            return _verdict(rows[0])
        if r.status_code != 404:  # 404 = still running
            raise CheckFailed(f"address checker answered {r.status_code}: {r.text[:200]}")
    raise CheckFailed("address checker took too long")


def known(p) -> str | None:
    """The verdict we already have for this prospect's current address."""
    c = p["email_check"] or {}
    if p["email"] and c.get("address") == p["email"].lower() and _now() - dt.datetime.fromisoformat(c["at"]) < RECHECK:
        return c["verdict"]


def verify(p) -> str:
    """ok | bad | risky for the prospect's address, checked once and remembered."""
    if got := known(p):
        return got
    verdict, raw = check_address(p["email"])
    if verdict == "risky" and p["last_email_id"] and db.q(
            "select 1 from gtm.touches where prospect_id=%s and channel='email' and direction='out' and created_at < now() - interval '3 days' "
            "and not exists (select 1 from gtm.touches b where b.prospect_id=%s and b.body like 'Email bounced%%') limit 1", (p["id"], p["id"])):
        verdict, raw = "ok", f"{raw}, but an earlier email did not bounce"
    db.q("update gtm.prospects set email_check=%s where id=%s",
         (Jsonb({"address": p["email"].lower(), "verdict": verdict, "raw": raw, "at": _now().isoformat()}), p["id"]))
    return verdict


# ---------------------------------------------------------------- domain setup

def _txt(name: str) -> list[str] | None:
    """TXT records, [] if there are none, None if the lookup failed."""
    try:
        d = _http.get("https://dns.google/resolve", params={"name": name, "type": "TXT"}, timeout=10).json()
        return [a["data"].replace('" "', "").strip('"') for a in d.get("Answer") or [] if a.get("type") == 16] if d["Status"] in (0, 3) else None
    except Exception:
        return None


def _has(name: str, start: str) -> bool | None:
    got = _txt(name)
    return None if got is None else any(t.lower().startswith(start) for t in got)


def _blocklisted(domain: str) -> bool | None:
    """On Spamhaus' domain blocklist? None = can't tell: it ignores many shared DNS servers, which would look like "clean"."""
    def listed(d):
        try:
            return socket.gethostbyname(f"{d}.dbl.spamhaus.org").startswith("127.0.1.")
        except OSError:
            return False
    return listed(domain) if listed("dbltest.com") else None


def check_domain(domain: str, provider: str) -> dict:
    parts = domain.split(".")
    dmarc = False
    for i in range(len(parts) - 1):  # DMARC may sit on the parent domain
        got = _has("_dmarc." + ".".join(parts[i:]), "v=dmarc1")
        dmarc = got if got or got is None else dmarc
        if dmarc is not False:
            break
    selector = {"google": "google", "outlook": "selector1"}.get(provider)
    dkim = _txt(f"{selector}._domainkey.{domain}") if selector else None
    return {"domain": domain, "spf": _has(domain, "v=spf1"), "dmarc": dmarc, "dkim": bool(dkim) or None,  # other selectors exist: absence proves nothing
            "blocklisted": _blocklisted(domain), "at": _now().isoformat()}


# ---------------------------------------------------------------- health of one mailbox

def _row(box: dict) -> dict:
    """The mailbox's stored row, with the domain looked up once a day (hourly while a lookup fails)."""
    r = (db.q("select * from gtm.mailboxes where account_id=%s", (box["id"],)) or
         db.q("insert into gtm.mailboxes (account_id) values (%s) on conflict (account_id) do update set account_id=excluded.account_id returning *", (box["id"],)))[0]
    d, domain = r["dns"], (box["address"] or "").rpartition("@")[2].lower()
    if domain and not (d and d["domain"] == domain and _now() - dt.datetime.fromisoformat(d["at"]) <
                       dt.timedelta(hours=1 if None in (d["spf"], d["dmarc"]) else 24)):
        r["dns"] = check_domain(domain, box["provider"])
        db.q("update gtm.mailboxes set dns=%s where account_id=%s", (Jsonb(r["dns"]), box["id"]))
    return r


def state(box: dict, tz: str) -> dict:
    """{status, problem, cap, sent_today, left, ...}. Counting restarts when a person resumes a stopped mailbox (`since`)."""
    r = _row(box)
    s = db.q("""with mine as (select prospect_id, track_id, opened_at, created_at, (created_at at time zone %(tz)s)::date d from gtm.touches
                              where account=%(a)s and channel='email' and direction='out' and created_at > now() - interval '35 days'),
                     who as (select prospect_id, min(created_at) first, bool_or(track_id is not null) tracked, bool_or(opened_at is not null) opened
                             from mine where created_at >= greatest(%(since)s, now() - interval '30 days') group by 1)
                select (select count(*) from mine where d = (now() at time zone %(tz)s)::date) today,
                       (select count(*) from (select d from mine where created_at >= %(since)s and d < (now() at time zone %(tz)s)::date
                                              group by d having count(*) >= %(n)s) x) days,
                       count(*) people, count(*) filter (where tracked) tracked, count(*) filter (where opened) opened,
                       count(*) filter (where exists (select 1 from gtm.touches b where b.prospect_id=who.prospect_id and b.channel='event'
                                                      and b.body like 'Email bounced%%' and b.created_at >= who.first)) bounced,
                       count(*) filter (where exists (select 1 from gtm.touches b where b.prospect_id=who.prospect_id and b.direction='in'
                                                      and b.channel='email' and b.created_at >= who.first)) replied
                from who""", {"tz": tz, "a": box["id"], "since": r["since"], "n": RAMP_DAY})[0]
    dns, test = r["dns"] or {}, _result(r["test"])
    kind, problem = (("spf", "no SPF record on the sending domain") if dns.get("spf") is False else
               ("dmarc", "no DMARC record on the sending domain") if dns.get("dmarc") is False else
               ("blocklist", "the sending domain is on the Spamhaus blocklist") if dns.get("blocklisted") else
               ("bounces", f"{s['bounced']} of {s['people']} people bounced ({s['bounced'] / s['people']:.0%}, the limit is {MAX_BOUNCE:.0%})")
               if s["bounced"] >= MIN_BOUNCES and s["bounced"] > MAX_BOUNCE * s["people"] else
               ("spam", f"only {test['inbox_rate']:.0%} of the last inbox test arrived outside spam (the limit is {MIN_INBOX:.0%})")
               if test and test.get("inbox_rate") is not None and test["inbox_rate"] < MIN_INBOX else (None, None))
    cap = ramp_cap(s["days"])
    return {"id": box["id"], "address": box["address"], "status": "Stop" if problem else "Ready" if cap >= FULL else "Warming", "problem": problem,
            "problem_kind": kind, "can_resume": kind in ("bounces", "spam"), "cap": cap, "sent_today": s["today"], "left": max(0, cap - s["today"]),
            "sending_days": s["days"], "last_30_days": {k: s[k] for k in ("people", "bounced", "replied", "tracked", "opened")}, "dns": r["dns"], "inbox_test": test,
            "told": r["problem"]}


def resume(account_id: str):
    """A person fixed the cause: count bounces and the ramp from zero again. Domain problems clear by themselves once fixed."""
    db.q("update gtm.mailboxes set since=now(), test=null, problem=null where account_id=%s", (account_id,))


# ---------------------------------------------------------------- inbox or spam? (MailReach: we email their test inboxes, they say where it landed)

def _mailreach(key: str, method: str, path: str, **kw) -> dict:
    r = _http.request(method, f"https://api.mailreach.co/api/v1/{path}", headers={"X-Api-Key": f"Bearer {key}"}, **kw)
    if r.status_code >= 400:
        raise RuntimeError(f"MailReach answered {r.status_code}: {r.text[:200]}")
    return r.json()


def check_key(key: str):
    _mailreach(key, "GET", "spam_tests")


def _result(t: dict | None) -> dict | None:
    """What a test means: where the copies landed. Missing copies count against the mailbox once the test is complete."""
    if not t or not t.get("completed"):
        return t and {k: t.get(k) for k in ("started_at", "error")} | {"running": not t.get("error")}
    at = [str(x).upper() if x else "MISSING" for x in t["landed"]]
    n = {"spam": sum("SPAM" in x or "JUNK" in x for x in at), "missing": at.count("MISSING"), "inbox": sum("INBOX" in x for x in at)}
    n["other_tabs"] = len(at) - sum(n.values())
    return {"started_at": t["started_at"], "running": False, "copies": len(at), **n,
            "inbox_rate": (n["inbox"] + n["other_tabs"]) / len(at) if len(at) >= 5 else None}


def mailreach_key(tid) -> str | None:
    r = db.q("select u.mailreach_key_enc k from gtm.tenants t join gtm.users u on u.id=t.owner_id where t.id=%s", (tid,))
    return unipile.decrypt(r[0]["k"]) if r and r[0]["k"] else None


def sample(tid) -> tuple[str, str]:
    """(subject, text) of our latest email, without the recipient's name and company: it goes to a third party."""
    r = db.q("select t.subject, t.body, p.name, p.company from gtm.touches t join gtm.prospects p on p.id=t.prospect_id "
             "where t.tenant_id=%s and t.channel='email' and t.direction='out' order by t.id desc limit 1", (tid,))
    if not r:
        return "quick question", "Hi there,\n\nI had a question about how your team handles new enquiries today. Would you be open to a short chat next week?\n\nThanks"
    out = [re.sub(r"^(re:\s*)+", "", r[0]["subject"] or "quick question", flags=re.I), re.sub(r"\n?\s*\((attached:|delivery unconfirmed)[^)]*\)\s*$", "", r[0]["body"])]
    for word, put in [(r[0]["company"], "your company"), (r[0]["name"], "there"), *((w, "there") for w in (r[0]["name"] or "").split() if len(w) > 1)]:
        if word:
            out = [re.sub(rf"(?<!\w){re.escape(word)}(?!\w)", put, s, flags=re.I) for s in out]
    return out[0], out[1]


def start_test(tid, box: dict):
    """Email the same kind of message to MailReach's test inboxes (one test credit). Results come in 3-5 minutes: see poll_test."""
    key = mailreach_key(tid)
    if not key:
        raise RuntimeError("Add your MailReach API key on the Integrations page first.")
    old = (_row(box)["test"]) or {}
    if old and not old.get("completed") and not old.get("error") and _now() - dt.datetime.fromisoformat(old["started_at"]) < dt.timedelta(minutes=15):
        raise RuntimeError("An inbox test is already running.")
    save = lambda t: db.q("update gtm.mailboxes set test=%s where account_id=%s", (Jsonb(t), box["id"]))
    t = {"started_at": _now().isoformat(), "completed": False}
    try:
        got = _mailreach(key, "POST", "spam_tests", json={"seedlist": 1})
        save(t | {"id": got["public_id"]})
        subject, text = sample(tid)
        unipile.send_email([x["email"] for x in got["results"]], None, subject, f"{text}\n\n{got['public_full_id']}")
    except Exception as e:
        save(t | {"error": str(e)[:300]})
        raise


def poll_test(tid, box: dict):
    """Fetch a running test's result. A test that isn't complete after a day is dropped as failed, never as a bad result."""
    t = _row(box)["test"]
    if not t or t.get("completed") or t.get("error") or not (key := mailreach_key(tid)):
        return
    try:
        got = _mailreach(key, "GET", f"spam_tests/{t['id']}")
    except Exception as e:
        return print("inbox test poll failed:", str(e)[:200])
    if got.get("completed"):
        t |= {"completed": True, "landed": [x.get("received_in") for x in got["results"]]}
    elif _now() - dt.datetime.fromisoformat(t["started_at"]) > dt.timedelta(days=1):
        t |= {"error": "MailReach did not finish this test"}
    else:
        return
    db.q("update gtm.mailboxes set test=%s where account_id=%s", (Jsonb(t), box["id"]))


def test_due(tid, m: dict) -> bool:
    t = m["inbox_test"]
    return m["status"] != "Stop" and m["last_30_days"]["people"] > 0 and bool(mailreach_key(tid)) and (
        not t or _now() - dt.datetime.fromisoformat(t["started_at"]) > TEST_EVERY)


if __name__ == "__main__":  # self-check of the pure rules, no network
    assert [ramp_cap(d) for d in (0, 4, 5, 9, 10, 19, 20, 99)] == [5, 9, 10, 18, 20, 38, 40, 40]
    row = lambda s, raw: {"validation_status": s, "data_sources": {"success_step": {"raw_vendor_status": raw}}}
    assert _verdict(row("validated", "valid"))[0] == "ok" and _verdict(row("not_validated", "invalid"))[0] == "bad"
    assert _verdict(row("not_validated", "catch_all"))[0] == "risky" and _verdict({})[0] == "risky"
    t = {"started_at": "x", "completed": True, "landed": ["INBOX"] * 8 + ["SPAM", None]}
    assert _result(t)["inbox_rate"] == 0.8 and _result({**t, "landed": ["INBOX", "CATEGORY_PROMOTIONS"] * 5})["inbox_rate"] == 1
    assert _result({**t, "landed": ["SPAM"]})["inbox_rate"] is None and _result({**t, "completed": False})["running"]
    print("mailbox self-check ok")
