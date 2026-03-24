from fastapi import APIRouter, Request
import logging
import asyncio
from typing import Dict, List

from app.storage import MEETINGS
from app.routes.transcript import process_transcript_data
from app.summary import generate_summaries

router = APIRouter(prefix="/webhook", tags=["webhook"])

logger = logging.getLogger(__name__)


# ✅ WEBHOOK HANDLER (ONLY ONE)
@router.post("/recall")
async def recall_webhook(request: Request):
    payload = await request.json()

    event = payload.get("event")
    data = payload.get("data", {})

    # Recall.ai sends bot_id inside data.bot.id or data.bot_id
    bot_id = (
        data.get("bot_id")
        or (data.get("bot") or {}).get("id")
    )
    status_code = (data.get("status") or {}).get("code", "")

    print(f"[WEBHOOK] event={event} | bot_id={bot_id} | status={status_code}")
    print(f"[WEBHOOK] full payload: {payload}")
    logger.info("Webhook event=%s bot_id=%s status=%s", event, bot_id, status_code)

    # bot.status_change is the main event Recall.ai sends
    if event == "bot.status_change":
        if status_code in ("call_ended", "done", "fatal"):
            print(f"[WEBHOOK] ✅ Bot {bot_id} left the meeting — status: {status_code}")
        elif status_code == "in_call_recording":
            print(f"[WEBHOOK] 🎥 Bot {bot_id} is now recording")
        elif status_code == "joining_call":
            print(f"[WEBHOOK] 🔄 Bot {bot_id} is joining the call")
        return {"status": "ok"}

    # Legacy event names (keep for backward compat)
    meeting_id = data.get("meeting_id")
    if meeting_id:
        MEETINGS.setdefault(meeting_id, {"status": "unknown", "summary": None})
        if event == "meeting_ended":
            MEETINGS[meeting_id]["status"] = "completed"
            asyncio.create_task(_handle_meeting_ended(meeting_id, data))
        elif event == "transcript_ready":
            MEETINGS[meeting_id]["status"] = "processing"
            asyncio.create_task(_handle_transcript_ready(meeting_id, data))

    return {"status": "ok", "event": event}


async def _handle_transcript_ready(meeting_id: str, data: dict):
    """Background task that fetches the transcript, generates summaries, and updates MEETINGS."""
    try:
        print(f"Start processing transcript for meeting {meeting_id}...")

        # Try several common locations for a transcript id in the webhook payload
        transcript_id = (
            data.get("transcript_id")
            or data.get("id")
            or (data.get("transcript") or {}).get("id")
        )

        if not transcript_id:
            logger.warning("No transcript_id found in webhook data for meeting %s", meeting_id)
            MEETINGS[meeting_id]["status"] = "error"
            MEETINGS[meeting_id]["summary"] = {"error": "missing transcript_id"}
            return

        grouped, raw = await process_transcript_data(transcript_id)

        print(f"Transcript fetched for {meeting_id}, generating summaries...")

        summaries = await generate_summaries(grouped)

        # Save results in memory store
        MEETINGS[meeting_id]["summary"] = {
            "summaries": summaries,
            "raw": raw
        }
        MEETINGS[meeting_id]["status"] = "completed"

        print(f"Generated summaries for meeting {meeting_id}")
        logger.info("Generated summaries for meeting %s", meeting_id)

    except Exception as e:
        logger.exception("Error processing transcript for meeting %s: %s", meeting_id, e)
        MEETINGS[meeting_id]["status"] = "error"
        MEETINGS[meeting_id]["summary"] = {"error": str(e)}


async def _handle_meeting_ended(meeting_id: str, data: dict):
    """Optional background handler for meeting end events.

    Keeps the endpoint fast while allowing optional post-meeting actions
    and extra logging to aid debugging when webhooks arrive.
    """
    try:
        print(f"_handle_meeting_ended running for {meeting_id}")
        logger.debug("Meeting ended handler payload: %s", data)

        # Example: ensure a summary exists; if not, mark as awaiting transcript
        summary = MEETINGS.get(meeting_id, {}).get("summary")
        if not summary:
            MEETINGS[meeting_id]["status"] = "waiting_for_transcript"
            logger.info("No summary present for meeting %s at end; marked waiting_for_transcript", meeting_id)
        else:
            logger.info("Meeting %s ended and already has summary", meeting_id)

    except Exception:
        logger.exception("Error in meeting ended handler for %s", meeting_id)