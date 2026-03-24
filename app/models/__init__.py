from pydantic import BaseModel, HttpUrl
from typing import Optional, Dict, Any
from datetime import datetime


class CreateBotRequest(BaseModel):
    meeting_url: HttpUrl
    stream_key: Optional[str] = None
    video_layout: str = "speaker_view"
    auto_leave: bool = True
    bot_name: str = "Meeting Bot"
    transcription_language: Optional[str] = None


class BotResponse(BaseModel):
    id: str
    status: str
    bot_name: Optional[str] = None
    stream_key: Optional[str] = None
    meeting_url: Optional[str] = None
    meeting_metadata: Optional[Dict[str, Any]] = None
    created_at: Optional[str] = None
    error_message: Optional[str] = None


class BotStatusResponse(BaseModel):
    id: str
    status: str
    bot_name: Optional[str] = None
    meeting_url: Optional[str] = None
    meeting_metadata: Optional[Dict[str, Any]] = None
    recording: Optional[Dict[str, Any]] = None
    created_at: Optional[str] = None
    error_message: Optional[str] = None


__all__ = [
    "CreateBotRequest",
    "BotResponse",
    "BotStatusResponse",
]
