"""
StreamBridge 实时语音识别引擎。

接收直播流 -> FFmpeg 转 16kHz/mono/s16le -> WhisperLiveKit WebSocket
-> 标准化字幕/说话人字段 -> 线程安全事件队列 -> Flask SSE。

WhisperLiveKit 服务端示例：
    wlk run qwen3-streaming:1.7b --language zh --pcm-input
        --diarization --diarization-backend sortformer

注意：是否能显示多个说话人，取决于 WhisperLiveKit 实际返回的字幕中
是否包含 speaker / speaker_id 等说话人字段。本模块只负责保留和传递，
不会根据文本自行猜测说话人。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import queue
import shutil
import subprocess
import threading
import time
import uuid
import re

from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from urllib.parse import urlencode, urlsplit, urlunsplit, parse_qsl

logger = logging.getLogger(__name__)


def _first_value(*values: Any) -> Any:
    for value in values:
        if value is not None and value != "":
            return value
    return None


def normalize_speaker_line(line: dict[str, Any]) -> dict[str, Any]:
    """兼容不同字段命名，标准化单条字幕的说话人字段。"""
    result = dict(line)
    diarization = result.get("diarization")
    metadata = result.get("metadata")

    raw = _first_value(
        result.get("speaker_id"),
        result.get("speakerId"),
        result.get("speaker"),
        diarization.get("speaker_id") if isinstance(diarization, dict) else None,
        metadata.get("speaker_id") if isinstance(metadata, dict) else None,
    )

    if isinstance(raw, dict):
        raw = _first_value(raw.get("id"), raw.get("speaker_id"), raw.get("label"), raw.get("name"))

    explicit_name = _first_value(
        result.get("speaker_name"),
        result.get("speakerName"),
        result.get("speaker_label"),
        result.get("speakerLabel"),
    )

    if raw is None and explicit_name is None:
        # 保留原字段，不伪造 speaker_id
        return result

    raw_text = str(raw) if raw is not None else str(explicit_name)
    name = str(explicit_name) if explicit_name is not None else ""

    if not name:
        match = re.search(r"speaker[\s_-]*(\d+)", raw_text, re.IGNORECASE)
        if raw_text.isdigit():
            name = f"说话人 {int(raw_text)}"
        elif match:
            name = f"说话人 {int(match.group(1))}"
        else:
            name = raw_text

    result["speaker"] = raw_text
    result["speaker_id"] = raw if raw is not None else raw_text
    result["speaker_name"] = name
    return result


@dataclass
class ASRTask:
    """单个实时识别任务的运行状态。"""
    task_id: str
    room_url: str
    status: str = "starting"
    message: str = "正在创建识别任务"
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    stopped_at: Optional[float] = None
    lines: list[dict[str, Any]] = field(default_factory=list)
    buffer_transcription: str = ""
    remaining_time_transcription: Optional[float] = None
    error: Optional[str] = None
    stop_event: threading.Event = field(default_factory=threading.Event)
    events: queue.Queue = field(default_factory=lambda: queue.Queue(maxsize=500))
    thread: Optional[threading.Thread] = None
    process: Optional[subprocess.Popen] = None
    lock: threading.RLock = field(default_factory=threading.RLock)


class ASRManager:
    """管理直播音频拉流、ASR WebSocket 会话和 SSE 事件。"""

    def __init__(
        self,
        resolver: Callable[[str], Any],
        whisper_url: str = "ws://127.0.0.1:8000/asr",
        ffmpeg_path: str = "ffmpeg",
        sample_rate: int = 16000,
        channels: int = 1,
        chunk_seconds: float = 0.5,
        language: str = "zh",
        mode: str = "full",
        reconnect_delay: float = 2.0,
        max_reconnects: Optional[int] = None,
        connect_timeout: float = 15.0,
    ) -> None:
        if not callable(resolver):
            raise TypeError("resolver 必须是可调用函数")
        self.resolver = resolver
        self.whisper_url = whisper_url
        self.ffmpeg_path = ffmpeg_path
        self.sample_rate = int(sample_rate)
        self.channels = int(channels)
        self.chunk_seconds = max(0.1, float(chunk_seconds))
        self.language = language
        self.mode = mode
        self.reconnect_delay = max(0.5, float(reconnect_delay))
        self.max_reconnects = max_reconnects
        self.connect_timeout = float(connect_timeout)
        self._tasks: dict[str, ASRTask] = {}
        self._tasks_lock = threading.RLock()

        if not self._find_ffmpeg():
            raise RuntimeError(
                f"找不到 FFmpeg：{self.ffmpeg_path}。请安装 FFmpeg，"
                "或在初始化 ASRManager 时传入 ffmpeg_path。"
            )

    def _find_ffmpeg(self) -> bool:
        if os.path.isabs(self.ffmpeg_path):
            return os.path.isfile(self.ffmpeg_path) and os.access(self.ffmpeg_path, os.X_OK)
        return shutil.which(self.ffmpeg_path) is not None

    def start(self, room_url: str) -> dict[str, str]:
        room_url = (room_url or "").strip()
        if not room_url:
            raise ValueError("直播间地址不能为空")
        if not room_url.startswith(("http://", "https://")):
            raise ValueError("请输入有效的 HTTP/HTTPS 直播间地址")

        with self._tasks_lock:
            for task in self._tasks.values():
                if task.room_url == room_url and task.status in {"starting", "running", "reconnecting"}:
                    raise ValueError(f"该直播间已经在识别中，任务 ID：{task.task_id}")

            task_id = uuid.uuid4().hex
            task = ASRTask(task_id=task_id, room_url=room_url)
            self._tasks[task_id] = task
            thread = threading.Thread(
                target=self._thread_main, args=(task,),
                name=f"asr-{task_id[:8]}", daemon=True,
            )
            task.thread = thread
            thread.start()
        return {"task_id": task_id, "status": task.status}

    def stop(self, task_id: str) -> bool:
        task = self.get_task(task_id)
        if not task:
            return False
        task.stop_event.set()
        self._publish(task, {"type": "status", "status": "stopping", "message": "正在停止识别……"})
        process = task.process
        if process and process.poll() is None:
            try:
                process.terminate()
            except Exception:
                logger.debug("终止 FFmpeg 进程失败", exc_info=True)
        return True

    def get_task(self, task_id: str) -> Optional[ASRTask]:
        with self._tasks_lock:
            return self._tasks.get(task_id)

    def get_snapshot(self, task_id: str) -> Optional[dict[str, Any]]:
        task = self.get_task(task_id)
        if not task:
            return None
        with task.lock:
            return {
                "task_id": task.task_id, "room_url": task.room_url,
                "status": task.status, "message": task.message,
                "created_at": task.created_at, "started_at": task.started_at,
                "stopped_at": task.stopped_at,
                "lines": [dict(line) for line in task.lines],
                "buffer_transcription": task.buffer_transcription,
                "remaining_time_transcription": task.remaining_time_transcription,
                "error": task.error,
            }

    def subscribe(self, task_id: str, timeout: float = 15.0):
        task = self.get_task(task_id)
        if not task:
            yield {"type": "error", "message": "识别任务不存在"}
            return

        snapshot = self.get_snapshot(task_id)
        if snapshot:
            yield {"type": "snapshot", **snapshot}

        while True:
            try:
                event = task.events.get(timeout=timeout)
                yield event
            except queue.Empty:
                yield {"type": "ping", "timestamp": time.time()}

            if task.status in {"stopped", "completed", "error"} and task.events.empty():
                break

    def export_text(self, task_id: str) -> str:
        task = self.get_task(task_id)
        if not task:
            raise KeyError("识别任务不存在")
        with task.lock:
            lines = list(task.lines)
            buffer_text = task.buffer_transcription

        output = []
        for line in lines:
            text = str(line.get("text", "")).strip()
            if not text:
                continue
            speaker = line.get("speaker_name") or line.get("speaker")
            output.append(f"[{speaker}] {text}" if speaker else text)
        if buffer_text.strip():
            output.append(buffer_text.strip())
        return "\n".join(output)

    def export_srt(self, task_id: str) -> str:
        task = self.get_task(task_id)
        if not task:
            raise KeyError("识别任务不存在")
        with task.lock:
            lines = list(task.lines)

        output = []
        index = 1
        for line in lines:
            text = str(line.get("text", "")).strip()
            if not text:
                continue
            start = self._to_srt_time(line.get("start", 0))
            end = self._to_srt_time(line.get("end", line.get("start", 0)))
            if self._seconds(end) < self._seconds(start):
                end = start
            speaker = line.get("speaker_name") or line.get("speaker")
            subtitle = f"[{speaker}] {text}" if speaker else text
            output.extend([str(index), f"{start} --> {end}", subtitle, ""])
            index += 1
        return "\n".join(output)

    def shutdown(self, wait: float = 3.0) -> None:
        with self._tasks_lock:
            tasks = list(self._tasks.values())
        for task in tasks:
            self.stop(task.task_id)
        deadline = time.time() + max(0, wait)
        for task in tasks:
            if task.thread and task.thread.is_alive():
                task.thread.join(timeout=max(0, deadline - time.time()))

    def _thread_main(self, task: ASRTask) -> None:
        reconnects = 0
        try:
            while not task.stop_event.is_set():
                try:
                    self._set_status(task, "starting", "正在解析直播间")
                    stream_url = self._resolve_stream_url(task.room_url)
                    if not stream_url:
                        raise RuntimeError("未能从直播间解析出有效的直播流地址")
                    self._set_status(task, "starting", "直播流解析成功，正在连接识别服务")
                    asyncio.run(self._run_asr_session(task, stream_url))
                    if task.stop_event.is_set():
                        break
                    reconnects += 1
                    self._set_status(task, "reconnecting", f"直播流已结束，{self.reconnect_delay:g} 秒后尝试重连")
                except Exception as exc:
                    if task.stop_event.is_set():
                        break
                    reconnects += 1
                    logger.exception("ASR 任务异常，task_id=%s", task.task_id)
                    self._set_status(task, "reconnecting", f"连接异常，准备重试：{exc}")

                if self.max_reconnects is not None and reconnects > self.max_reconnects:
                    raise RuntimeError("连续重连次数已达到上限")
                task.stop_event.wait(self.reconnect_delay)

            self._set_status(task, "stopped", "识别已停止")
        except Exception as exc:
            logger.exception("ASR 任务失败，task_id=%s", task.task_id)
            with task.lock:
                task.error = str(exc)
            self._set_status(task, "error", str(exc))
        finally:
            self._terminate_ffmpeg(task)
            with task.lock:
                task.stopped_at = time.time()

    def _resolve_stream_url(self, room_url: str) -> str:
        result = self.resolver(room_url)
        if isinstance(result, str):
            stream_url = result
        elif isinstance(result, dict):
            stream_url = result.get("url") or result.get("stream_url") or result.get("flv_url") or result.get("play_url")
        elif isinstance(result, (tuple, list)):
            if len(result) >= 2 and isinstance(result[0], bool):
                if not result[0] or not result[1]:
                    reason = result[2] if len(result) > 2 else None
                    raise RuntimeError(reason or "直播间未开播或无法获取直播流")
                stream_url = result[1]
            else:
                stream_url = next(
                    (item for item in result if isinstance(item, str) and item.startswith(("http://", "https://"))),
                    None,
                )
        else:
            stream_url = None

        if not isinstance(stream_url, str) or not stream_url.strip():
            raise RuntimeError("resolver 未返回直播流 URL，请检查抖音解析函数的返回值")
        return stream_url.strip()

    async def _run_asr_session(self, task: ASRTask, stream_url: str) -> None:
        try:
            import websockets
        except ImportError as exc:
            raise RuntimeError("缺少 websockets 依赖，请执行：uv pip install websockets") from exc

        ws_url = self._build_ws_url()
        connect_kwargs = {
            "open_timeout": self.connect_timeout,
            "max_size": 8 * 1024 * 1024,
            "ping_interval": 20,
            "ping_timeout": 20,
        }

        async with websockets.connect(ws_url, **connect_kwargs) as websocket:
            self._start_ffmpeg(task, stream_url)
            self._set_status(task, "running", "正在实时识别")
            receiver = asyncio.create_task(self._receive_transcriptions(task, websocket))
            try:
                await self._send_audio(task, websocket)
            finally:
                if not task.stop_event.is_set():
                    try:
                        await websocket.send(b"")
                    except Exception:
                        pass
                try:
                    await asyncio.wait_for(receiver, timeout=8)
                except asyncio.TimeoutError:
                    receiver.cancel()
                    await asyncio.gather(receiver, return_exceptions=True)

    def _build_ws_url(self) -> str:
        parts = urlsplit(self.whisper_url)
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        query.setdefault("language", self.language)
        query.setdefault("mode", self.mode)
        return urlunsplit((parts.scheme, parts.netloc, parts.path or "/asr", urlencode(query), parts.fragment))

    def _start_ffmpeg(self, task: ASRTask, stream_url: str) -> None:
        command = [
            self.ffmpeg_path, "-hide_banner", "-loglevel", "error", "-nostdin",
            "-i", stream_url, "-vn", "-ac", str(self.channels),
            "-ar", str(self.sample_rate), "-f", "s16le",
            "-acodec", "pcm_s16le", "pipe:1",
        ]
        logger.info("启动 ASR FFmpeg：task_id=%s", task.task_id)
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0,
        )
        task.process = process
        if process.stdout is None:
            raise RuntimeError("FFmpeg stdout 创建失败")

    async def _send_audio(self, task: ASRTask, websocket: Any) -> None:
        process = task.process
        if not process or not process.stdout:
            raise RuntimeError("FFmpeg 进程尚未启动")
        chunk_bytes = max(
            3200, int(self.sample_rate * self.channels * 2 * self.chunk_seconds)
        )
        while not task.stop_event.is_set():
            if process.poll() is not None:
                data = await asyncio.to_thread(process.stdout.read, chunk_bytes)
                if data:
                    await websocket.send(data)
                break
            data = await asyncio.to_thread(process.stdout.read, chunk_bytes)
            if not data:
                if process.poll() is not None:
                    break
                await asyncio.sleep(0.02)
                continue
            await websocket.send(data)
        if task.stop_event.is_set():
            self._terminate_ffmpeg(task)

    async def _receive_transcriptions(self, task: ASRTask, websocket: Any) -> None:
        async for message in websocket:
            if isinstance(message, bytes):
                try:
                    message = message.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            try:
                payload = json.loads(message)
            except (TypeError, json.JSONDecodeError):
                logger.debug("忽略非 JSON ASR 消息：%s", str(message)[:200])
                continue
            if not isinstance(payload, dict):
                continue

            # 临时诊断：首次返回字幕时记录字段结构，不记录完整识别文本。
            lines = payload.get("lines")
            if isinstance(lines, list) and lines:
                logger.debug(
                    "WhisperLiveKit subtitle keys=%s first_line_keys=%s",
                    list(payload.keys()),
                    list(lines[0].keys()) if isinstance(lines[0], dict) else type(lines[0]).__name__,
                )

            self._update_transcription(task, payload)
            if payload.get("status") == "ready_to_stop":
                break

    def _update_transcription(self, task: ASRTask, payload: dict[str, Any]) -> None:
        lines = payload.get("lines")
        if not isinstance(lines, list):
            lines = payload.get("segments")
        buffer_text = payload.get("buffer_transcription", "")
        remaining = payload.get("remaining_time_transcription")

        with task.lock:
            if isinstance(lines, list):
                task.lines = [
                    normalize_speaker_line(line)
                    for line in lines if isinstance(line, dict)
                ]
            task.buffer_transcription = buffer_text if isinstance(buffer_text, str) else ""
            try:
                task.remaining_time_transcription = float(remaining) if remaining is not None else None
            except (TypeError, ValueError):
                task.remaining_time_transcription = None

            snapshot = {
                "type": "transcription",
                "status": payload.get("status", task.status),
                "lines": [dict(line) for line in task.lines],
                "buffer_transcription": task.buffer_transcription,
                "remaining_time_transcription": task.remaining_time_transcription,
            }
        self._publish(task, snapshot)

    def _set_status(self, task: ASRTask, status: str, message: str) -> None:
        with task.lock:
            task.status = status
            task.message = message
            if status == "running" and task.started_at is None:
                task.started_at = time.time()
            if status in {"stopped", "completed", "error"}:
                task.stopped_at = time.time()
        self._publish(task, {"type": "status", "status": status, "message": message})

    @staticmethod
    def _publish(task: ASRTask, event: dict[str, Any]) -> None:
        try:
            task.events.put_nowait(event)
        except queue.Full:
            try:
                task.events.get_nowait()
            except queue.Empty:
                pass
            try:
                task.events.put_nowait(event)
            except queue.Full:
                pass

    @staticmethod
    def _terminate_ffmpeg(task: ASRTask) -> None:
        process = task.process
        task.process = None
        if not process:
            return
        try:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
        except Exception:
            logger.debug("清理 FFmpeg 进程失败", exc_info=True)
        try:
            if process.stdout:
                process.stdout.close()
        except Exception:
            pass

    @staticmethod
    def _to_srt_time(value: Any) -> str:
        try:
            seconds = max(0.0, float(value or 0))
        except (TypeError, ValueError):
            seconds = 0.0
        milliseconds = int(round(seconds * 1000))
        hours, remainder = divmod(milliseconds, 3_600_000)
        minutes, remainder = divmod(remainder, 60_000)
        secs, millis = divmod(remainder, 1000)
        return f"{hours:02d}:{minutes:02d}:{secs:02d},{millis:03d}"

    @staticmethod
    def _seconds(srt_time: str) -> float:
        try:
            hh, mm, rest = srt_time.split(":")
            ss, ms = rest.split(",")
            return int(hh) * 3600 + int(mm) * 60 + int(ss) + int(ms) / 1000
        except (ValueError, AttributeError):
            return 0.0


def create_asr_manager(
    resolver: Callable[[str], Any],
    whisper_url: Optional[str] = None,
    ffmpeg_path: Optional[str] = None,
) -> ASRManager:
    """根据环境变量创建 ASRManager。"""
    return ASRManager(
        resolver=resolver,
        whisper_url=whisper_url or os.getenv("WHISPERLIVEKIT_WS", "ws://127.0.0.1:8000/asr"),
        ffmpeg_path=ffmpeg_path or os.getenv("FFMPEG_PATH", "ffmpeg"),
    )
