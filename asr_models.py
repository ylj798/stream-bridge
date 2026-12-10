"""
ASR 数据模型与字幕工具。

- asr_engine.py 管理运行线程、FFmpeg 和 WebSocket。
- 本文件负责统一任务/字幕数据结构。
- 兼容旧版 speaker 字段及 speaker_id / speaker_name 等字段。
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional
import re
import time


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _first_value(*values: Any) -> Any:
    for value in values:
        if value is not None and value != "":
            return value
    return None


def _speaker_fields(item: dict[str, Any]) -> tuple[Optional[Any], Optional[str], Optional[str]]:
    """从不同版本/格式的 ASR 字幕中提取说话人 ID、原始值和显示名称。"""
    diarization = item.get("diarization")
    metadata = item.get("metadata")

    raw = _first_value(
        item.get("speaker_id"),
        item.get("speakerId"),
        item.get("speaker"),
        diarization.get("speaker_id") if isinstance(diarization, dict) else None,
        metadata.get("speaker_id") if isinstance(metadata, dict) else None,
    )

    if isinstance(raw, dict):
        raw = _first_value(raw.get("id"), raw.get("speaker_id"), raw.get("label"), raw.get("name"))

    explicit_name = _first_value(
        item.get("speaker_name"),
        item.get("speakerName"),
        item.get("speaker_label"),
        item.get("speakerLabel"),
    )

    if raw is None and explicit_name is None:
        return None, None, None

    raw_text = str(raw) if raw is not None else str(explicit_name)
    name = str(explicit_name) if explicit_name is not None else ""

    if not name:
        match = re.search(r"speaker[\s_-]*(\d+)", raw_text, re.IGNORECASE)
        if raw_text.isdigit():
            name = f"说话人 {int(raw_text) + 1}"
        elif match:
            name = f"说话人 {int(match.group(1)) + 1}"
        else:
            name = raw_text

    return raw, raw_text, name


@dataclass
class SubtitleRecord:
    """一条已确认字幕。start/end 单位为秒。"""
    text: str
    start: float = 0.0
    end: float = 0.0
    speaker: Optional[str] = None
    speaker_id: Optional[Any] = None
    speaker_name: Optional[str] = None

    @classmethod
    def from_whisper(cls, item: dict[str, Any]) -> "SubtitleRecord":
        def to_float(value: Any) -> float:
            try:
                return max(0.0, float(value or 0))
            except (TypeError, ValueError):
                return 0.0

        speaker_id, speaker, speaker_name = _speaker_fields(item)
        return cls(
            text=str(item.get("text") or "").strip(),
            start=to_float(item.get("start")),
            end=to_float(item.get("end", item.get("start", 0))),
            speaker=speaker,
            speaker_id=speaker_id,
            speaker_name=speaker_name,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ASRTaskRecord:
    """任务元信息快照；运行态资源由 ASRManager/ASRTask 持有。"""
    task_id: str
    room_url: str
    status: str = "starting"
    message: str = ""
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    stopped_at: Optional[float] = None
    subtitles: list[SubtitleRecord] = field(default_factory=list)
    buffer_transcription: str = ""
    remaining_time_transcription: Optional[float] = None
    error: Optional[str] = None

    @property
    def elapsed_seconds(self) -> float:
        end = self.stopped_at or time.time()
        start = self.started_at or self.created_at
        return max(0.0, end - start)

    @classmethod
    def from_engine_snapshot(cls, data: dict[str, Any]) -> "ASRTaskRecord":
        raw_lines = data.get("lines") or data.get("segments") or []
        return cls(
            task_id=str(data.get("task_id") or ""),
            room_url=str(data.get("room_url") or ""),
            status=str(data.get("status") or "unknown"),
            message=str(data.get("message") or ""),
            created_at=float(data.get("created_at") or time.time()),
            started_at=data.get("started_at"),
            stopped_at=data.get("stopped_at"),
            subtitles=[
                SubtitleRecord.from_whisper(line)
                for line in raw_lines if isinstance(line, dict)
            ],
            buffer_transcription=str(data.get("buffer_transcription") or ""),
            remaining_time_transcription=data.get("remaining_time_transcription"),
            error=data.get("error"),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "room_url": self.room_url,
            "status": self.status,
            "message": self.message,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "stopped_at": self.stopped_at,
            "elapsed_seconds": round(self.elapsed_seconds, 2),
            "lines": [item.to_dict() for item in self.subtitles],
            "buffer_transcription": self.buffer_transcription,
            "remaining_time_transcription": self.remaining_time_transcription,
            "error": self.error,
        }


def format_duration(seconds: Any) -> str:
    """将秒数格式化为 HH:MM:SS。"""
    try:
        total = max(0, int(float(seconds or 0)))
    except (TypeError, ValueError):
        total = 0
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"
