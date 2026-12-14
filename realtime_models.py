"""
火山引擎 Realtime ASR 2.0 + 流式 SSD 数据模型。

- realtime_engine.py 管理 FFmpeg、WebSocket 与任务线程。
- 本文件负责任务/字幕/说话人数据结构，以及 SSD segments 解析。
- 与 asr_models.py 完全独立，互不依赖。

火山引擎最终识别事件
`conversation.item.input_audio_transcription.completed`
可能把说话人分段放在 `extension.segments` 中，单个 segment 形如：
    {"speaker": "1", "start": 0.0, "end": 2.4, "text": "..."}
也兼容毫秒字段 start_ms / end_ms。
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


def _as_float(value: Any) -> Optional[float]:
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return None


def _segment_time(
    segment: dict[str, Any],
    millisecond_keys: tuple[str, ...],
    second_keys: tuple[str, ...],
    max_time_seconds: Optional[float] = None,
) -> Optional[float]:
    for key in millisecond_keys:
        value = _as_float(segment.get(key))
        if value is not None:
            return value / 1000.0
    for key in second_keys:
        value = _as_float(segment.get(key))
        if value is None:
            continue
        # 没有单位后缀时，用当前会话最大时长判断是不是误用了毫秒。
        if (
            max_time_seconds
            and max_time_seconds > 0
            and value >= 1000
            and value > max_time_seconds * 2
        ):
            as_seconds = value / 1000.0
            if as_seconds <= max_time_seconds * 1.5 + 1:
                return as_seconds
        return value
    return None


def _speaker_fields(segment: dict[str, Any]) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """返回 (speaker_id, speaker 原始值, speaker_name 显示名称)。"""
    raw = _first_value(
        segment.get("speaker_id"),
        segment.get("speakerId"),
        segment.get("speaker"),
    )
    if isinstance(raw, dict):
        raw = _first_value(raw.get("id"), raw.get("speaker_id"), raw.get("label"), raw.get("name"))

    explicit_name = _first_value(
        segment.get("speaker_name"),
        segment.get("speakerName"),
    )

    if raw is None and explicit_name is None:
        return None, None, None

    raw_text = str(raw) if raw is not None else str(explicit_name)
    name = str(explicit_name) if explicit_name is not None else ""
    if not name:
        if raw_text.startswith("说话人"):
            name = raw_text
        else:
            match = re.search(r"speaker[\s_-]*(\d+)", raw_text, re.IGNORECASE)
            if raw_text.isdigit():
                # 火山引擎 SSD 通常直接返回 1、2 这样的说话人编号。
                number = int(raw_text)
                name = f"说话人 {number if number > 0 else 1}"
            elif match:
                name = f"说话人 {int(match.group(1))}"
            else:
                name = f"说话人 {raw_text}"

    speaker_id = str(raw) if raw is not None else raw_text
    return speaker_id, raw_text, name


def format_time(seconds: Any) -> str:
    """将秒数格式化为 HH:MM:SS。"""
    try:
        total = max(0, int(float(seconds or 0)))
    except (TypeError, ValueError):
        total = 0
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


@dataclass
class RealtimeSegment:
    """一条已确认字幕 / 一个 SSD 说话人分段。start/end 单位为秒。"""
    text: str
    start: float = 0.0
    end: float = 0.0
    speaker_id: Optional[str] = None
    speaker: Optional[str] = None
    speaker_name: Optional[str] = None

    @classmethod
    def from_ssd_segment(
        cls,
        segment: Any,
        fallback_start: float = 0.0,
        fallback_end: float = 0.0,
        max_time_seconds: Optional[float] = None,
    ) -> Optional["RealtimeSegment"]:
        if not isinstance(segment, dict):
            return None
        text = str(_first_value(segment.get("text"), segment.get("transcript"), "") or "").strip()
        if not text:
            return None

        start = _segment_time(
            segment,
            ("start_ms", "begin_ms", "begin_time_ms", "start_time_ms",
             "start_time", "begin_time", "timestamp_ms", "timestamp"),
            ("start", "begin"),
            max_time_seconds,
        )
        end = _segment_time(
            segment,
            ("end_ms", "end_time_ms", "end_time", "stop_ms"),
            ("end", "stop"),
            max_time_seconds,
        )

        start = fallback_start if start is None else start
        if end is None or end < start:
            end = max(start, fallback_end)

        speaker_id, speaker, speaker_name = _speaker_fields(segment)
        return cls(
            text=text,
            start=start,
            end=end,
            speaker_id=speaker_id,
            speaker=speaker,
            speaker_name=speaker_name,
        )

    @classmethod
    def from_dict(cls, item: dict[str, Any]) -> Optional["RealtimeSegment"]:
        return cls.from_ssd_segment(item)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def parse_ssd_segments(
    payload: dict[str, Any],
    fallback_start: float = 0.0,
    fallback_end: float = 0.0,
    max_time_seconds: Optional[float] = None,
) -> list[RealtimeSegment]:
    """从 completed 事件中提取 SSD 分段；没有分段时回退到整句 transcript。"""
    if not isinstance(payload, dict):
        return []

    raw_segments: Any = payload.get("segments")
    extension = payload.get("extension")
    if isinstance(extension, dict):
        raw_segments = raw_segments or extension.get("segments")
        if not raw_segments and isinstance(extension.get("request"), dict):
            raw_segments = extension["request"].get("segments")
        if not raw_segments and isinstance(extension.get("result"), dict):
            raw_segments = extension["result"].get("segments")
    elif isinstance(extension, list):
        raw_segments = raw_segments or extension

    if isinstance(raw_segments, list):
        segments = [
            item
            for item in (
                RealtimeSegment.from_ssd_segment(
                    raw, fallback_start, fallback_end, max_time_seconds
                )
                for raw in raw_segments
            )
            if item is not None and item.text
        ]
        if segments:
            return segments

    segment = RealtimeSegment.from_ssd_segment(
        payload, fallback_start, fallback_end, max_time_seconds
    )
    return [segment] if segment is not None and segment.text else []


def format_subtitle_line(segment: RealtimeSegment) -> str:
    """格式化为：[00:00:01] 说话人 1：大家好"""
    prefix = f"[{format_time(segment.start)}]"
    text = segment.text.strip()
    if segment.speaker_name:
        return f"{prefix} {segment.speaker_name}：{text}"
    return f"{prefix} {text}"


@dataclass
class RealtimeTaskRecord:
    """任务元信息快照；运行态资源由 RealtimeASRManager/RealtimeTask 持有。"""
    task_id: str
    room_url: str
    status: str = "starting"
    message: str = ""
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    stopped_at: Optional[float] = None
    subtitles: list[RealtimeSegment] = field(default_factory=list)
    partial_text: str = ""
    server_session_id: Optional[str] = None
    error: Optional[str] = None

    @property
    def elapsed_seconds(self) -> float:
        end = self.stopped_at or time.time()
        start = self.started_at or self.created_at
        return max(0.0, end - start)

    @classmethod
    def from_engine_snapshot(cls, data: dict[str, Any]) -> "RealtimeTaskRecord":
        raw_lines = data.get("lines") or data.get("segments") or []
        subtitles = []
        for line in raw_lines:
            item = RealtimeSegment.from_dict(line) if isinstance(line, dict) else None
            if item is not None:
                subtitles.append(item)
        return cls(
            task_id=str(data.get("task_id") or ""),
            room_url=str(data.get("room_url") or ""),
            status=str(data.get("status") or "unknown"),
            message=str(data.get("message") or ""),
            created_at=float(data.get("created_at") or time.time()),
            started_at=data.get("started_at"),
            stopped_at=data.get("stopped_at"),
            subtitles=subtitles,
            partial_text=str(data.get("buffer_transcription") or ""),
            server_session_id=data.get("server_session_id"),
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
            # 复用前端 asr.js 的字段命名，临时字幕仍叫 buffer_transcription。
            "buffer_transcription": self.partial_text,
            "server_session_id": self.server_session_id,
            "error": self.error,
        }
