from fastapi import APIRouter, HTTPException, status
from typing import List
import uuid
import httpx
import logging
from app.models import CreateBotRequest, BotResponse, BotStatusResponse
from app.recall_client import RecallAIClient
from app.config import settings
from app.summary import generate_summaries

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/bots", tags=["bots"])


def get_recall_client():
    return RecallAIClient()


def parse_meeting_url(meeting_url_value, meeting_metadata=None):
    if meeting_metadata is None:
        meeting_metadata = {}
    if isinstance(meeting_url_value, dict):
        meeting_id = meeting_url_value.get("meeting_id", "")
        platform = meeting_url_value.get("platform", "")
        if meeting_id:
            if platform == "google_meet":
                meeting_url_str = f"https://meet.google.com/{meeting_id}"
            elif platform == "zoom":
                meeting_url_str = f"https://zoom.us/j/{meeting_id}"
            else:
                meeting_url_str = meeting_id
        else:
            meeting_url_str = None
        meeting_metadata = {**meeting_metadata, "meeting_info": meeting_url_value}
    else:
        meeting_url_str = meeting_url_value
    return meeting_url_str, meeting_metadata


# ─── CREATE BOT ───────────────────────────────────────────────────────────────
@router.post("/", response_model=BotResponse, status_code=status.HTTP_201_CREATED)
async def create_bot(request: CreateBotRequest):
    """Create a bot that joins a meeting."""
    try:
        stream_key = request.stream_key or f"{settings.RTMP_STREAM_KEY_PREFIX}-{uuid.uuid4().hex[:8]}"

        if settings.PUBLIC_RTMP_URL:
            public_url = settings.PUBLIC_RTMP_URL.rstrip("/")
            if public_url.endswith("/live"):
                public_url = public_url[:-5]
            rtmp_url = f"{public_url}/{settings.RTMP_APPLICATION}/{stream_key}"
        else:
            rtmp_url = f"rtmp://{settings.RTMP_HOST}:{settings.RTMP_PORT}/{settings.RTMP_APPLICATION}/{stream_key}"

        webhook_base = settings.PUBLIC_WEBHOOK_URL or "https://factors-jpg-front-openings.trycloudflare.com"
        webhook_url = f"{webhook_base.rstrip('/')}/webhook/recall"

        bot_data = await get_recall_client().create_bot(
            meeting_url=str(request.meeting_url),
            rtmp_url=rtmp_url,
            video_layout=request.video_layout,
            auto_leave=request.auto_leave,
            bot_name=request.bot_name,
            transcription_language=request.transcription_language,
            webhook_url=webhook_url
        )

        meeting_url_str, meeting_metadata = parse_meeting_url(
            bot_data.get("meeting_url"),
            bot_data.get("meeting_metadata") or {}
        )

        return BotResponse(
            id=bot_data.get("id"),
            status=bot_data.get("status", "unknown"),
            bot_name=bot_data.get("bot_name"),
            stream_key=stream_key,
            meeting_url=meeting_url_str,
            meeting_metadata=meeting_metadata,
            created_at=bot_data.get("created_at"),
            error_message=bot_data.get("error_message")
        )

    except httpx.HTTPStatusError as e:
        try:
            detail = f"Recall API error: {e.response.json()}"
        except Exception:
            detail = f"Recall API error: {e.response.text}"
        raise HTTPException(status_code=e.response.status_code, detail=detail)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ─── LIST BOTS ────────────────────────────────────────────────────────────────
@router.get("/", response_model=List[BotResponse])
async def list_bots(limit: int = 10, offset: int = 0):
    """List all bots."""
    try:
        response = await get_recall_client().list_bots(limit=limit, offset=offset)
        bots = response.get("results", [])
        result = []
        for bot in bots:
            meeting_url_str, meeting_metadata = parse_meeting_url(
                bot.get("meeting_url"),
                bot.get("meeting_metadata") or {}
            )
            result.append(BotResponse(
                id=bot.get("id"),
                status=bot.get("status", "unknown"),
                bot_name=bot.get("bot_name"),
                meeting_url=meeting_url_str,
                meeting_metadata=meeting_metadata,
                created_at=bot.get("created_at"),
                error_message=bot.get("error_message")
            ))
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ─── GET BOT ──────────────────────────────────────────────────────────────────
@router.get("/{bot_id}", response_model=BotStatusResponse)
async def get_bot(bot_id: str):
    """Get status of a bot."""
    try:
        bot_data = await get_recall_client().get_bot(bot_id)
        meeting_url_str, meeting_metadata = parse_meeting_url(
            bot_data.get("meeting_url"),
            bot_data.get("meeting_metadata") or {}
        )
        return BotStatusResponse(
            id=bot_data.get("id"),
            status=bot_data.get("status", "unknown"),
            bot_name=bot_data.get("bot_name"),
            meeting_url=meeting_url_str,
            meeting_metadata=meeting_metadata,
            recording=bot_data.get("recording"),
            created_at=bot_data.get("created_at"),
            error_message=bot_data.get("error_message")
        )
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Bot not found")
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ─── DELETE BOT ───────────────────────────────────────────────────────────────
@router.delete("/{bot_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_bot(bot_id: str):
    """Stop and delete a bot."""
    try:
        await get_recall_client().delete_bot(bot_id)
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Bot not found")
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ─── GET BOT SUMMARY ──────────────────────────────────────────────────────────
@router.post("/{bot_id}/summary")
async def get_bot_summary(bot_id: str):
    """
    Fetch transcript from Recall.ai S3 and return
    per-participant transcript + GPT-4o summary.
    """
    try:
        bot_data = await get_recall_client().get_bot(bot_id)
        recordings = bot_data.get("recordings") or []

        if not recordings:
            raise HTTPException(status_code=404, detail="No recordings found for this bot.")

        download_url = (
            recordings[0]
            .get("media_shortcuts", {})
            .get("transcript", {})
            .get("data", {})
            .get("download_url")
        )

        if not download_url:
            raise HTTPException(status_code=404, detail="Transcript not ready yet.")

        async with httpx.AsyncClient(timeout=60.0) as client:
            r = await client.get(download_url)
            r.raise_for_status()
            segments = r.json()

        grouped = {}
        transcript = []
        for seg in segments:
            name = (seg.get("participant") or {}).get("name") or "Unknown"
            text = " ".join(w.get("text", "") for w in seg.get("words", [])).strip()
            if text:
                grouped.setdefault(name, []).append(text)
                transcript.append({"speaker": name, "text": text})

        if not grouped:
            raise HTTPException(status_code=404, detail="Transcript has no spoken content.")

        summaries = await generate_summaries(grouped)

        return {
            "bot_id": bot_id,
            "participants": list(grouped.keys()),
            "transcript": transcript,
            "summaries": summaries
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
