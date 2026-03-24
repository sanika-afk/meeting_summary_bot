import httpx
from typing import Optional, Dict, Any
from app.config import settings


class RecallAIClient:
    def __init__(self):
        self.base_url = settings.RECALL_AI_BASE_URL
        api_key = settings.RECALL_AI_API_KEY
        if not api_key:
            raise RuntimeError("RECALL_AI_API_KEY not configured")
        self.headers = {
            "Authorization": f"Token {api_key}",
            "Content-Type": "application/json"
        }

    async def create_bot(self, meeting_url: str, rtmp_url: Optional[str] = None,
                         video_layout: str = "gallery_view", auto_leave: bool = True,
                         bot_name: str = "Bot", transcription_language: Optional[str] = None,
                         webhook_url: Optional[str] = None) -> Dict[str, Any]:
        payload = {
            "meeting_url": meeting_url,
            "bot_name": bot_name,
            "output_media": {"camera": {"config": {"layout": video_layout}}}
        }
        if webhook_url:
            payload["webhook_url"] = webhook_url
        if rtmp_url:
            payload["output_media"]["rtmp"] = [{"url": rtmp_url}]
        if transcription_language:
            payload["transcription_options"] = {"language": transcription_language}

        async with httpx.AsyncClient(timeout=60.0) as client:
            response = await client.post(f"{self.base_url}/bot/", json=payload, headers=self.headers)
        response.raise_for_status()
        return response.json()

    async def get_bot(self, bot_id: str) -> Dict[str, Any]:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.get(f"{self.base_url}/bot/{bot_id}/", headers=self.headers)
        response.raise_for_status()
        return response.json()

    async def list_bots(self, limit: int = 10, offset: int = 0) -> Dict[str, Any]:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.get(f"{self.base_url}/bot/", params={"limit": limit, "offset": offset}, headers=self.headers)
        response.raise_for_status()
        return response.json()

    async def delete_bot(self, bot_id: str) -> None:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.delete(f"{self.base_url}/bot/{bot_id}/", headers=self.headers)
        response.raise_for_status()
