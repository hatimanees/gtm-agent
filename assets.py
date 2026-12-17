"""User-uploaded GTM assets: store in Supabase Storage, evaluate with Gemini multimodal, save to gtm.assets."""
import io
import json
import uuid
from pathlib import Path

from google.genai import types

import db
from agent import MODEL, client

MAX_BYTES = 20 * 1024 * 1024  # Gemini inline-data limit
SUPPORTED = ("application/pdf", "image/", "text/", "video/", "audio/")
PPTX = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
GEMINI_IMAGES = ("image/png", "image/jpeg", "image/webp", "image/heic", "image/heif")
MAX_SLIDE_IMAGES = 40


def _pptx_parts(data: bytes) -> list:
    """Gemini can't read .pptx directly: give it each slide's text, tables and notes, followed by that slide's images."""
    from pptx import Presentation
    from pptx.enum.shapes import MSO_SHAPE_TYPE
    parts, n_img = [], 0

    def shapes(group):
        for sh in group:
            yield from shapes(sh.shapes) if sh.shape_type == MSO_SHAPE_TYPE.GROUP else [sh]
    for i, slide in enumerate(Presentation(io.BytesIO(data)).slides, 1):
        lines, imgs = [], []
        for sh in shapes(slide.shapes):
            if sh.has_text_frame and sh.text_frame.text.strip():
                lines.append(sh.text_frame.text.strip())
            if getattr(sh, "has_table", False):
                lines += [" | ".join(c.text.strip() for c in r.cells) for r in sh.table.rows]
            if sh.shape_type == MSO_SHAPE_TYPE.PICTURE and n_img < MAX_SLIDE_IMAGES:
                try:
                    if sh.image.content_type in GEMINI_IMAGES:
                        imgs.append(types.Part.from_bytes(data=sh.image.blob, mime_type=sh.image.content_type))
                        n_img += 1
                except Exception:
                    pass  # linked/unreadable picture: the slide text still counts
        if slide.has_notes_slide and slide.notes_slide.notes_text_frame.text.strip():
            lines.append("Speaker notes: " + slide.notes_slide.notes_text_frame.text.strip())
        parts.append(f"--- Slide {i} ---\n" + ("\n".join(lines) or "(no text)")
                     + (f"\n[{len(imgs)} image(s) from this slide follow]" if imgs else ""))
        parts += imgs
    if not parts:
        raise ValueError("that presentation has no slides")
    return parts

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
    if filename.lower().endswith(".pptx"):
        mime = PPTX  # browsers often send octet-stream; the stored type is what attachments go out with
    elif filename.lower().endswith(".ppt"):
        raise ValueError("old .ppt isn't supported; save it as .pptx (or PDF) and upload again")
    elif not mime.startswith(SUPPORTED):
        raise ValueError(f"unsupported type {mime}; upload PDF, PPTX, image, video, audio or text (e.g. docx -> PDF)")

    path = f"{tenant_id}/{uuid.uuid4().hex}-{Path(filename).name}"  # .name strips any ../ in user filenames

    prompt = ("You evaluate a sales/marketing asset a company uploaded for its outbound GTM campaigns. "
              "Judge it against the company, ICP, personas and messaging below (and the requested asset, if any). "
              "Be specific and critical. Extract only claims, metrics, customers and quotes actually present in the file. "
              + ("It is a slide deck, given slide by slide (text, tables, speaker notes, then that slide's images); judge the "
                 "story and flow across slides as well as each slide. " if mime == PPTX else "") + "\n\n"
              f"GTM context: {_context(tenant_id, request_id)}")
    resp = client.models.generate_content(
        model=MODEL, contents=[*(_pptx_parts(data) if mime == PPTX else [types.Part.from_bytes(data=data, mime_type=mime)]), prompt],
        config=types.GenerateContentConfig(response_mime_type="application/json", response_json_schema=EVAL_SCHEMA))
    ev = json.loads(resp.text)

    db.current_tenant.set(tenant_id)
    row = db.insert("assets", [{"request_id": request_id, "filename": filename, "mime_type": mime,
                                "size_bytes": len(data), "storage_path": path, "score": ev.get("score"),
                                "evaluation": {k: v for k, v in ev.items() if k != "extracted"},
                                "extracted": ev.get("extracted")}])[0]
    # ponytail: file bytes in Postgres (<=20 MB each); move to object storage if asset volume grows.
    db.q("insert into gtm.asset_files (asset_id, content) values (%s, %s)", (row["id"], data))
    if request_id:
        db.update("asset_requests", request_id, {"status": "uploaded"})
    return row
