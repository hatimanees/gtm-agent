"""User-uploaded GTM assets: store in Supabase Storage, evaluate with Gemini multimodal, save to gtm.assets."""
import json
import uuid
from pathlib import Path

from google.genai import types

import db
from agent import MODEL, client

MAX_BYTES = 20 * 1024 * 1024  # Gemini inline-data limit
SUPPORTED = ("application/pdf", "image/", "text/", "video/", "audio/")

EVAL_SCHEMA = {
    "type": "object",
    "properties": {
        "score": {"type": "integer", "description": "0-100 usefulness for outbound to this ICP"},
        "asset_type": {"type": "string"},
        "summary": {"type": "string"},
        "strengths": {"type": "array", "items": {"type": "string"}},
        "gaps": {"type": "array", "items": {"type": "string"}},
        "suggested_edits": {"type": "array", "items": {"type": "string"}},
        "best_used_for": {"type": "array", "items": {"type": "string"},
                          "description": "e.g. email 2 case study link, LinkedIn post, objection handling"},
        "matches_request": {"type": "boolean"},
        "extracted": {"type": "object", "properties": {
            "key_claims": {"type": "array", "items": {"type": "string"}},
            "metrics": {"type": "array", "items": {"type": "string"}},
            "customers_named": {"type": "array", "items": {"type": "string"}},
            "quotes": {"type": "array", "items": {"type": "string"}}}},
    },
    "required": ["score", "summary", "strengths", "gaps", "best_used_for", "extracted"],
}


# ponytail: local disk storage for localhost; move to S3/Supabase Storage when deployed.
UPLOADS = Path(__file__).with_name("uploads")


def _upload(path: str, data: bytes, mime: str):
    dest = UPLOADS / path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(data)


def _context(tenant_id: str, request_id: str | None) -> str:
    one = lambda sql_: db.q(sql_, (tenant_id,))
    ctx = {
        "company": one("select name, one_liner, product, value_props from gtm.company_profiles where tenant_id=%s"),
        "icps": one("select name, firmographics, buying_triggers from gtm.icps where tenant_id=%s and status<>'archived'"),
        "personas": one("select name, role, pains from gtm.personas where tenant_id=%s"),
        "strategy": one("select name, messaging_pillars from gtm.strategies where tenant_id=%s and status<>'archived'"),
    }
    if request_id:
        ctx["requested_asset"] = db.q("select name, asset_type, why from gtm.asset_requests where id=%s and tenant_id=%s",
                                      (request_id, tenant_id))
    return json.dumps(ctx, default=str)


def evaluate_and_store(tenant_id: str, filename: str, mime: str, data: bytes, request_id: str | None) -> dict:
    if len(data) > MAX_BYTES:
        raise ValueError("file too large (max 20 MB)")
    if not mime.startswith(SUPPORTED):
        raise ValueError(f"unsupported type {mime}; export as PDF or image (e.g. pptx/docx -> PDF)")

    path = f"{tenant_id}/{uuid.uuid4().hex}-{Path(filename).name}"  # .name strips any ../ in user filenames
    _upload(path, data, mime)

    prompt = ("You evaluate a sales/marketing asset a company uploaded for its outbound GTM campaigns. "
              "Judge it against the company, ICP, personas and messaging below (and the requested asset, if any). "
              "Be specific and critical. Extract only claims, metrics, customers and quotes actually present in the file.\n\n"
              f"GTM context: {_context(tenant_id, request_id)}")
    resp = client.models.generate_content(
        model=MODEL, contents=[types.Part.from_bytes(data=data, mime_type=mime), prompt],
        config=types.GenerateContentConfig(response_mime_type="application/json", response_json_schema=EVAL_SCHEMA))
    ev = json.loads(resp.text)

    db.current_tenant.set(tenant_id)
    row = db.insert("assets", [{"request_id": request_id, "filename": filename, "mime_type": mime,
                                "size_bytes": len(data), "storage_path": path, "score": ev.get("score"),
                                "evaluation": {k: v for k, v in ev.items() if k != "extracted"},
                                "extracted": ev.get("extracted")}])[0]
    if request_id:
        db.update("asset_requests", request_id, {"status": "uploaded"})
    return row
