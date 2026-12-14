"""
StreamBridge 火山引擎 Realtime ASR 2.0 + 流式 SSD 引擎。

独立于 WhisperLiveKit（asr_engine.py）：
    直播流 -> FFmpeg 16kHz/mono/s16le -> 火山引擎 WebSocket
    -> 临时字幕 / 最终字幕 / SSD 说话人分段 -> SSE。

协议要点：
- 地址：wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime
- 鉴权：WebSocket 握手头 X-Api-Key
- session.create 的 SSD 参数位于顶层 extension.request
  （与 session 同级；官方 Python Demo / 在线接口验证均已确认）
- delay 仅 medium / high 支持流式 SSD
- 最终字幕必须等 conversation.item.input_audio_transcription.completed，
  conversation.item.done 不是最终结果。
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import queue
import shutil
import subprocess
import threading
import time
import uuid

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from realtime_models import RealtimeSegment, parse_ssd_segments

logger = logging.getLogger(__name__)

SUPPORTED_DELAYS = ("medium", "high")
TASK_TTL_SECONDS = 3600


class ActiveTaskExists(ValueError):
    """已有识别任务在运行；携带 task_id 便于前端跳转/查看。"""

    def __init__(self, task_id: str) -> None:
        self.task_id = task_id
        self.message = "当前已有直播间正在识别，请先停止当前任务"
        super().__init__(self.message)


def build_session_create(
    *,
    model: str,
    delay: str,
    sample_rate: int = 16000,
    silence_duration_ms: int = 800,
    enable_speaker_info: bool = True,
    show_words_timestamps: bool = True,
    event_id: Optional[str] = None,
) -> dict[str, Any]:
    """构造火山引擎 session.create；SSD 参数放在顶层 extension.request。"""
    delay = str(delay or "").strip().lower()
    if delay not in SUPPORTED_DELAYS:
        raise ValueError(
            "VOLC_ASR_DELAY 只能是 medium 或 high（只有这两个档位支持流式 SSD）"
        )

    return {
        "type": "session.create",
        "event_id": event_id or uuid.uuid4().hex,
        "session": {
            "type": "transcription",
            "audio": {
                "input": {
                    "format": {
                        "type": "pcm",
                        "rate": int(sample_rate),
                    },
                    "transcription": {
                        "model": model,
                        "delay": delay,
                    },
                    "turn_detection": {
                        "type": "server_vad",
                        "silence_duration_ms": int(silence_duration_ms),
                    },
                }
            },
        },
        # 官方 Demo 与线上验证：extension 与 session 同级，不在 transcription 内。
        "extension": {
            "request": {
                "enable_speaker_info": bool(enable_speaker_info),
                "show_words_timestamps": bool(show_words_timestamps),
            }
        },
    }


def extract_partial_text(payload: dict[str, Any]) -> Optional[str]:
    """读取临时字幕；官方字段为 partial_transcript（当前句完整临时文本）。

    partial_transcript 允许显式空字符串，用于清空当前临时字幕。
    """
    if not isinstance(payload, dict):
        return None
    if "partial_transcript" in payload:
        return str(payload.get("partial_transcript") or "")
    for key in ("text", "transcript", "delta"):
        value = payload.get(key)
        if value is not None and value != "":
            return str(value)
    return None


def is_fatal_handshake_error(exc: BaseException) -> bool:
    """API Key 错误（401/403）不重连，直接结束任务。"""
    candidates = [getattr(exc, "status_code", None)]
    response = getattr(exc, "response", None)
    if response is not None:
        candidates.append(getattr(response, "status_code", None))
    return any(code in (401, 403) for code in candidates)


@dataclass
class RealtimeTask:
    """单个火山引擎实时识别任务的运行状态。"""
    task_id: str
    room_url: str
    status: str = "starting"
    message: str = "正在创建识别任务"
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    stopped_at: Optional[float] = None
    lines: list[dict[str, Any]] = field(default_factory=list)
    partial_text: str = ""
    server_session_id: Optional[str] = None
    error: Optional[str] = None
    stop_event: threading.Event = field(default_factory=threading.Event)
    thread: Optional[threading.Thread] = None
    process: Optional[subprocess.Popen] = None
    lock: threading.RLock = field(default_factory=threading.RLock)
    # 以下为运行期字段，只在任务线程/事件循环内使用。
    audio_origin: Optional[float] = None
    time_offset: float = 0.0
    session_index: int = 0
    speech_started_at: Optional[float] = None
    speech_stopped_at: Optional[float] = None
    current_item_id: Optional[str] = None
    completed_item_ids: set = field(default_factory=set)
    item_times: dict = field(default_factory=dict)
    session_closed: Optional[asyncio.Event] = None
    event_seq: int = 0
    subscribers: list = field(default_factory=list)


class RealtimeASRManager:
    """管理火山引擎实时识别任务、FFmpeg、WebSocket 和 SSE 事件。"""

    def __init__(
        self,
        resolver: Callable[[str], Any],
        api_key: str,
        ws_url: str = "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime",
        model: str = "seed-asr-realtime-2.0",
        delay: str = "medium",
        ffmpeg_path: str = "ffmpeg",
        sample_rate: int = 16000,
        channels: int = 1,
        sample_width: int = 2,
        chunk_ms: int = 100,
        silence_duration_ms: int = 800,
        enable_speaker_info: bool = True,
        show_words_timestamps: bool = True,
        connect_timeout: float = 15.0,
        close_timeout: float = 15.0,
        reconnect_delay: float = 2.0,
        max_reconnects: Optional[int] = None,
    ) -> None:
        if not callable(resolver):
            raise TypeError("resolver 必须是可调用函数")
        delay = str(delay or "").strip().lower()
        if delay not in SUPPORTED_DELAYS:
            raise ValueError(
                "VOLC_ASR_DELAY 只能是 medium 或 high（只有这两个档位支持流式 SSD）"
            )

        self.resolver = resolver
        self.api_key = (api_key or "").strip()
        self.ws_url = ws_url
        self.model = model
        self.delay = delay
        self.ffmpeg_path = ffmpeg_path
        self.sample_rate = int(sample_rate)
        self.channels = int(channels)
        self.sample_width = int(sample_width)
        self.chunk_ms = int(chunk_ms)
        if not 20 <= self.chunk_ms <= 100:
            raise ValueError("VOLC_ASR_CHUNK_MS 必须在 20 到 100 毫秒之间")
        if self.sample_rate <= 0:
            raise ValueError("VOLC_ASR_SAMPLE_RATE 必须大于 0")
        if self.channels != 1:
            raise ValueError("火山引擎实时识别只支持单声道（VOLC_ASR_CHANNELS=1）")
        if self.sample_width != 2:
            raise ValueError("火山引擎实时识别要求 16-bit PCM（VOLC_ASR_SAMPLE_WIDTH=2）")
        self.silence_duration_ms = int(silence_duration_ms)
        self.enable_speaker_info = bool(enable_speaker_info)
        self.show_words_timestamps = bool(show_words_timestamps)
        self.connect_timeout = float(connect_timeout)
        self.close_timeout = float(close_timeout)
        self.reconnect_delay = max(0.5, float(reconnect_delay))
        self.max_reconnects = max_reconnects
        self._tasks: dict[str, RealtimeTask] = {}
        self._tasks_lock = threading.RLock()

        if not self._find_ffmpeg():
            raise RuntimeError(
                f"找不到 FFmpeg：{self.ffmpeg_path}。请安装 FFmpeg，"
                "或在初始化 RealtimeASRManager 时传入 ffmpeg_path。"
            )

    @property
    def chunk_bytes(self) -> int:
        return max(
            1,
            self.sample_rate * self.channels * self.sample_width * self.chunk_ms // 1000,
        )

    def _find_ffmpeg(self) -> bool:
        if os.path.isabs(self.ffmpeg_path):
            return os.path.isfile(self.ffmpeg_path) and os.access(self.ffmpeg_path, os.X_OK)
        return shutil.which(self.ffmpeg_path) is not None

    def start(self, room_url: str, exclusive: bool = False) -> dict[str, str]:
        room_url = (room_url or "").strip()
        if not room_url:
            raise ValueError("直播间地址不能为空")
        if not room_url.startswith(("http://", "https://")):
            raise ValueError("请输入有效的 HTTP/HTTPS 直播间地址")
        if not self.api_key:
            raise ValueError("未配置 VOLC_ASR_API_KEY，请先在 .env 中填写火山引擎 API Key")

        active_statuses = {"starting", "connecting", "running", "reconnecting", "stopping"}
        with self._tasks_lock:
            self._prune_tasks_locked()
            active_task = next(
                (task for task in self._tasks.values() if task.status in active_statuses),
                None,
            )
            if exclusive and active_task is not None:
                raise ActiveTaskExists(active_task.task_id)

            for task in self._tasks.values():
                if task.room_url == room_url and task.status in active_statuses:
                    raise ValueError(f"该直播间已经在识别中，任务 ID：{task.task_id}")

            task_id = uuid.uuid4().hex
            task = RealtimeTask(task_id=task_id, room_url=room_url)
            self._tasks[task_id] = task
            thread = threading.Thread(
                target=self._thread_main, args=(task,),
                name=f"realtime-asr-{task_id[:8]}", daemon=True,
            )
            task.thread = thread
            thread.start()
        return {"task_id": task_id, "status": task.status}

    def _prune_tasks_locked(self) -> None:
        """清理超过 TTL 的终态任务，避免 _tasks 和字幕永久占用内存。"""
        now = time.time()
        for task_id, task in list(self._tasks.items()):
            if task.status in {"stopped", "completed", "error"}:
                ended_at = task.stopped_at or task.created_at
                if now - ended_at > TASK_TTL_SECONDS:
                    self._tasks.pop(task_id, None)

    def stop(self, task_id: str) -> bool:
        task = self.get_task(task_id)
        if not task:
            return False

        with task.lock:
            # 幂等：已结束或线程已退出的任务不再改回 stopping。
            if task.status in {"stopped", "completed", "error"}:
                return True
            if task.thread is not None and not task.thread.is_alive():
                return True
            self._set_status(task, "stopping", "正在停止识别……")
            task.stop_event.set()

        self._terminate_ffmpeg(task)
        return True

    def get_task(self, task_id: str) -> Optional[RealtimeTask]:
        with self._tasks_lock:
            return self._tasks.get(task_id)

    def get_snapshot(self, task_id: str) -> Optional[dict[str, Any]]:
        task = self.get_task(task_id)
        if not task:
            return None
        with task.lock:
            return self._snapshot_locked(task)

    @staticmethod
    def _snapshot_locked(task: RealtimeTask) -> dict[str, Any]:
        """调用方需持有 task.lock；_seq 用于丢弃快照之前的旧事件。"""
        return {
            "task_id": task.task_id,
            "room_url": task.room_url,
            "status": task.status,
            "message": task.message,
            "created_at": task.created_at,
            "started_at": task.started_at,
            "stopped_at": task.stopped_at,
            "lines": [dict(line) for line in task.lines],
            "buffer_transcription": task.partial_text,
            "server_session_id": task.server_session_id,
            "error": task.error,
            "_seq": task.event_seq,
        }

    def subscribe(self, task_id: str, timeout: float = 15.0):
        task = self.get_task(task_id)
        if not task:
            yield {"type": "error", "message": "识别任务不存在"}
            return

        # 每个 SSE 连接使用独立队列，避免多标签页互相抢事件。
        subscriber: queue.Queue = queue.Queue(maxsize=500)
        with task.lock:
            task.subscribers.append(subscriber)
            snapshot = self._snapshot_locked(task)
            snapshot_seq = task.event_seq

        try:
            yield {"type": "snapshot", **snapshot}
            if snapshot["status"] in {"stopped", "completed", "error"}:
                return

            while True:
                try:
                    event = subscriber.get(timeout=timeout)
                except queue.Empty:
                    yield {"type": "ping", "timestamp": time.time()}
                else:
                    if event.get("_seq", 0) > snapshot_seq:
                        yield event

                with task.lock:
                    terminal = task.status in {"stopped", "completed", "error"}
                if terminal:
                    # 终止状态之后可能还有同批事件，先排空再退出。
                    while not subscriber.empty():
                        event = subscriber.get_nowait()
                        if event.get("_seq", 0) > snapshot_seq:
                            yield event
                    break
        finally:
            with task.lock:
                if subscriber in task.subscribers:
                    task.subscribers.remove(subscriber)

    def shutdown(self, wait: float = 3.0) -> None:
        with self._tasks_lock:
            tasks = list(self._tasks.values())
        for task in tasks:
            self.stop(task.task_id)
        deadline = time.time() + max(0, wait)
        for task in tasks:
            if task.thread and task.thread.is_alive():
                task.thread.join(timeout=max(0, deadline - time.time()))

    # ─── 任务线程 ───

    def _thread_main(self, task: RealtimeTask) -> None:
        reconnects = 0
        try:
            while not task.stop_event.is_set():
                try:
                    self._set_status(task, "starting", "正在解析直播间")
                    stream_url = self._resolve_stream_url(task.room_url)
                    self._set_status(task, "connecting", "直播流解析成功，正在连接火山引擎")
                    asyncio.run(self._run_session(task, stream_url))
                    if task.stop_event.is_set():
                        break
                    reconnects += 1
                    self._set_status(
                        task, "reconnecting",
                        f"直播流已结束，{self.reconnect_delay:g} 秒后尝试重连",
                    )
                except Exception as exc:
                    if task.stop_event.is_set():
                        break
                    if is_fatal_handshake_error(exc):
                        with task.lock:
                            task.error = f"火山引擎鉴权失败，请检查 VOLC_ASR_API_KEY：{exc}"
                        break
                    if task.error:
                        break
                    reconnects += 1
                    logger.exception("火山引擎 ASR 任务异常，task_id=%s", task.task_id)
                    self._set_status(task, "reconnecting", f"连接异常，准备重试：{exc}")

                if self.max_reconnects is not None and reconnects > self.max_reconnects:
                    raise RuntimeError("连续重连次数已达到上限")
                task.stop_event.wait(self.reconnect_delay)

            if task.error:
                self._set_status(task, "error", task.error)
            else:
                self._set_status(task, "stopped", "识别已停止")
        except Exception as exc:
            logger.exception("火山引擎 ASR 任务失败，task_id=%s", task.task_id)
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
            stream_url = (
                result.get("url") or result.get("stream_url")
                or result.get("flv_url") or result.get("play_url")
            )
        elif isinstance(result, (tuple, list)):
            if len(result) >= 2 and isinstance(result[0], bool):
                if not result[0] or not result[1]:
                    reason = result[2] if len(result) > 2 else None
                    raise RuntimeError(reason or "直播间未开播或无法获取直播流")
                stream_url = result[1]
            else:
                stream_url = next(
                    (
                        item for item in result
                        if isinstance(item, str) and item.startswith(("http://", "https://"))
                    ),
                    None,
                )
        else:
            stream_url = None

        if not isinstance(stream_url, str) or not stream_url.strip():
            raise RuntimeError("resolver 未返回直播流 URL，请检查抖音解析函数的返回值")
        return stream_url.strip()

    # ─── 单个 WebSocket 会话 ───

    @staticmethod
    def _reset_session_state(task: RealtimeTask) -> None:
        """每个新 WebSocket 会话都从干净的状态开始，但时间轴和字幕历史继续累积。"""
        if task.audio_origin is not None:
            task.time_offset += max(0.0, time.monotonic() - task.audio_origin)
        task.session_index += 1
        task.session_closed = asyncio.Event()
        task.audio_origin = None
        task.speech_started_at = None
        task.speech_stopped_at = None
        task.current_item_id = None
        task.completed_item_ids.clear()
        task.item_times.clear()

    async def _run_session(self, task: RealtimeTask, stream_url: str) -> None:
        try:
            import websockets
        except ImportError as exc:
            raise RuntimeError("缺少 websockets 依赖，请执行：pip install websockets") from exc

        self._reset_session_state(task)

        connect = self._connect_websocket(websockets)
        try:
            async with connect as websocket:
                await self._send_event(
                    websocket,
                    build_session_create(
                        model=self.model,
                        delay=self.delay,
                        sample_rate=self.sample_rate,
                        silence_duration_ms=self.silence_duration_ms,
                        enable_speaker_info=self.enable_speaker_info,
                        show_words_timestamps=self.show_words_timestamps,
                    ),
                )
                await self._wait_for_created(task, websocket)

                if task.stop_event.is_set():
                    return

                self._start_ffmpeg(task, stream_url)
                task.audio_origin = time.monotonic()
                self._set_status(task, "running", "已连接火山引擎，正在实时识别")

                receiver = asyncio.create_task(self._receive_events(task, websocket))
                try:
                    await self._send_audio(task, websocket)
                except Exception:
                    if not task.stop_event.is_set():
                        raise
                finally:
                    await self._close_session(task, websocket)
                    try:
                        await asyncio.wait_for(receiver, timeout=self.close_timeout)
                    except asyncio.TimeoutError:
                        receiver.cancel()
                        await asyncio.gather(receiver, return_exceptions=True)
                    except Exception:
                        logger.debug("接收任务结束异常", exc_info=True)
        finally:
            self._terminate_ffmpeg(task)

    def _connect_websocket(self, websockets_module: Any) -> Any:
        headers = {"X-Api-Key": self.api_key}
        kwargs = {
            "open_timeout": self.connect_timeout,
            "max_size": 8 * 1024 * 1024,
            "ping_interval": 20,
            "ping_timeout": 20,
        }
        # websockets >= 15 默认会读取 HTTPS_PROXY / ALL_PROXY 等系统代理。
        # 火山引擎走直连，显式 proxy=None，避免要求安装 python-socks。
        # 旧版本没有 proxy 参数，捕获 TypeError 后去掉再重试。
        try:
            return websockets_module.connect(
                self.ws_url, additional_headers=headers, proxy=None, **kwargs
            )
        except TypeError:
            pass
        # websockets >= 12 用 additional_headers，旧版用 extra_headers。
        try:
            return websockets_module.connect(
                self.ws_url, additional_headers=headers, **kwargs
            )
        except TypeError:
            return websockets_module.connect(
                self.ws_url, extra_headers=headers, **kwargs
            )

    async def _send_event(self, websocket: Any, payload: dict[str, Any]) -> None:
        message = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        await websocket.send(message)

    @staticmethod
    def _decode_message(message: Any) -> Optional[dict[str, Any]]:
        if isinstance(message, bytes):
            try:
                message = message.decode("utf-8")
            except UnicodeDecodeError:
                return None
        try:
            payload = json.loads(message)
        except (TypeError, json.JSONDecodeError):
            logger.debug("忽略非 JSON 火山引擎消息：%s", str(message)[:200])
            return None
        return payload if isinstance(payload, dict) else None

    @staticmethod
    def _error_text(payload: dict[str, Any]) -> str:
        error = payload.get("error")
        if isinstance(error, dict):
            return str(
                error.get("message") or error.get("code")
                or error.get("type") or "火山引擎返回未知错误"
            )
        return str(
            payload.get("message") or error
            or payload.get("detail") or "火山引擎返回未知错误"
        )

    async def _wait_for_created(self, task: RealtimeTask, websocket: Any) -> None:
        deadline = time.monotonic() + self.connect_timeout
        while True:
            if task.stop_event.is_set():
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError("等待火山引擎 session.created 超时")
            try:
                # 每秒检查一次 stop_event，避免停止请求卡在建连阶段。
                message = await asyncio.wait_for(
                    websocket.recv(), timeout=min(1.0, remaining)
                )
            except asyncio.TimeoutError:
                continue

            payload = self._decode_message(message)
            if not payload:
                continue
            event_type = payload.get("type")

            if event_type == "session.created":
                session = payload.get("session")
                session_id = None
                if isinstance(session, dict):
                    session_id = (
                        session.get("id") or session.get("session_id")
                        or session.get("sessionId")
                    )
                session_id = session_id or payload.get("session_id") or payload.get("id")
                with task.lock:
                    task.server_session_id = str(session_id) if session_id else None
                logger.info(
                    "火山引擎会话已建立，task_id=%s session_id=%s",
                    task.task_id, task.server_session_id,
                )
                return

            if event_type == "error":
                message = self._error_text(payload)
                with task.lock:
                    task.error = message
                raise RuntimeError(message)

    def _start_ffmpeg(self, task: RealtimeTask, stream_url: str) -> None:
        command = [
            self.ffmpeg_path, "-hide_banner", "-loglevel", "error", "-nostdin",
            "-i", stream_url, "-vn", "-ac", str(self.channels),
            "-ar", str(self.sample_rate), "-f", "s16le",
            "-acodec", "pcm_s16le", "pipe:1",
        ]
        logger.info("启动火山引擎 ASR FFmpeg：task_id=%s", task.task_id)
        process = subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0,
        )
        task.process = process
        if process.stdout is None:
            raise RuntimeError("FFmpeg stdout 创建失败")

    async def _read_audio_chunk(self, task: RealtimeTask, process: subprocess.Popen) -> bytes:
        """凑满一个 100ms PCM 包；管道 read 可能分多次返回。"""
        chunks: list[bytes] = []
        remaining = self.chunk_bytes
        while remaining > 0:
            if task.stop_event.is_set():
                break
            if task.session_closed is not None and task.session_closed.is_set():
                break
            data = await asyncio.to_thread(process.stdout.read, remaining)
            if not data:
                break
            chunks.append(data)
            remaining -= len(data)
        return b"".join(chunks)

    async def _send_audio(self, task: RealtimeTask, websocket: Any) -> None:
        process = task.process
        if not process or not process.stdout:
            raise RuntimeError("FFmpeg 进程尚未启动")

        while not task.stop_event.is_set():
            if task.session_closed is not None and task.session_closed.is_set():
                break
            started = time.monotonic()
            data = await self._read_audio_chunk(task, process)
            if not data:
                if process.poll() is not None:
                    break
                await asyncio.sleep(0.02)
                continue

            await self._send_event(
                websocket,
                {
                    "type": "input_audio_buffer.append",
                    "event_id": uuid.uuid4().hex,
                    "audio": base64.b64encode(data).decode("ascii"),
                },
            )

            # 按实际音频时长控制节奏，避免把已缓存的直播音频一次性灌给服务端。
            duration = len(data) / float(
                self.sample_rate * self.channels * self.sample_width
            )
            elapsed = time.monotonic() - started
            if elapsed < duration:
                await asyncio.sleep(duration - elapsed)

        if task.stop_event.is_set():
            self._terminate_ffmpeg(task)

    async def _close_session(self, task: RealtimeTask, websocket: Any) -> None:
        closed = task.session_closed
        if closed is not None and closed.is_set():
            return
        try:
            await self._send_event(
                websocket, {"type": "session.close", "event_id": uuid.uuid4().hex}
            )
        except Exception:
            logger.debug("发送 session.close 失败", exc_info=True)
            return

        if closed is None:
            return
        try:
            await asyncio.wait_for(closed.wait(), timeout=self.close_timeout)
        except asyncio.TimeoutError:
            logger.warning("等待 session.closed 超时，task_id=%s", task.task_id)

    async def _receive_events(self, task: RealtimeTask, websocket: Any) -> None:
        try:
            async for message in websocket:
                payload = self._decode_message(message)
                if not payload:
                    continue
                event_type = payload.get("type")
                self._handle_event(task, payload)
                if event_type in {"session.closed", "session.finished", "session.failed"}:
                    break
        except Exception:
            if not task.stop_event.is_set():
                logger.info("火山引擎 WebSocket 已断开，task_id=%s", task.task_id, exc_info=True)
        finally:
            if task.session_closed is not None:
                task.session_closed.set()

    # ─── 下行事件 ───

    def _handle_event(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        event_type = str(payload.get("type") or "")
        handler = {
            "session.created": self._on_session_created,
            "input_audio_buffer.speech_started": self._on_speech_started,
            "conversation.item.input_audio_transcription.partial": self._on_partial,
            "input_audio_buffer.speech_stopped": self._on_speech_stopped,
            "input_audio_buffer.committed": self._on_committed,
            "conversation.item.added": self._on_item_added,
            "conversation.item.done": self._on_item_done,
            "conversation.item.input_audio_transcription.completed": self._on_completed,
            "conversation.item.input_audio_transcription.failed": self._on_failed,
            "session.closed": self._on_session_closed,
            "session.finished": self._on_session_closed,
            "session.failed": self._on_session_failed,
            "error": self._on_error,
        }.get(event_type)

        if handler is None:
            logger.debug("忽略火山引擎事件：%s", event_type or "<empty>")
            return
        handler(task, payload)

    def _on_session_created(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        session = payload.get("session")
        session_id = None
        if isinstance(session, dict):
            session_id = session.get("id") or session.get("session_id") or session.get("sessionId")
        session_id = session_id or payload.get("session_id") or payload.get("id")
        if session_id:
            with task.lock:
                task.server_session_id = str(session_id)

    def _elapsed(self, task: RealtimeTask) -> float:
        origin = task.audio_origin
        if origin is None:
            return task.time_offset
        return task.time_offset + max(0.0, time.monotonic() - origin)

    @staticmethod
    def _payload_seconds(payload: dict[str, Any], key: str) -> Optional[float]:
        """audio_start_ms / audio_end_ms 等毫秒字段转秒。"""
        value = payload.get(key)
        if value is None:
            return None
        try:
            return max(0.0, float(value) / 1000.0)
        except (TypeError, ValueError):
            return None

    def _on_speech_started(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        audio_start = self._payload_seconds(payload, "audio_start_ms")
        item_id = payload.get("item_id") or payload.get("itemId")
        item_id = str(item_id) if item_id else None
        with task.lock:
            start = audio_start if audio_start is not None else max(
                0.0, self._elapsed(task) - task.time_offset
            )
            task.speech_started_at = start
            task.speech_stopped_at = None
            task.partial_text = ""
            task.current_item_id = item_id
            if item_id:
                times = task.item_times.setdefault(item_id, [None, None])
                times[0] = start
        self._publish(task, {"type": "partial", "buffer_transcription": ""})

    def _on_partial(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        text = extract_partial_text(payload)
        item_id = payload.get("item_id") or payload.get("itemId")

        with task.lock:
            if item_id:
                task.current_item_id = str(item_id)
            if text is not None:
                task.partial_text = text
            partial = task.partial_text
        self._publish(task, {"type": "partial", "buffer_transcription": partial})

    def _on_speech_stopped(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        audio_end = self._payload_seconds(payload, "audio_end_ms")
        item_id = payload.get("item_id") or payload.get("itemId")
        item_id = str(item_id) if item_id else None
        with task.lock:
            end = audio_end if audio_end is not None else max(
                0.0, self._elapsed(task) - task.time_offset
            )
            task.speech_stopped_at = end
            if item_id:
                times = task.item_times.setdefault(item_id, [None, None])
                times[1] = end

    def _on_committed(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        with task.lock:
            task.message = "音频已提交，等待最终识别结果"

    def _on_item_added(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        with task.lock:
            task.message = "已收到语音段，正在识别"

    def _on_item_done(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        # conversation.item.done 只表示语音段处理完成，不是最终识别结果。
        with task.lock:
            task.message = "语音段处理完成，等待最终字幕"

    def _on_completed(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        item_id = str(payload.get("item_id") or payload.get("itemId") or "")
        with task.lock:
            if item_id and item_id in task.completed_item_ids:
                return
            if item_id:
                task.completed_item_ids.add(item_id)

            offset = task.time_offset
            item_start, item_end = task.item_times.pop(item_id, (None, None)) if item_id else (None, None)
            start = item_start if item_start is not None else task.speech_started_at
            if start is None:
                start = max(0.0, self._elapsed(task) - offset)
            end = item_end if item_end is not None else task.speech_stopped_at
            if end is None:
                end = max(start, self._elapsed(task) - offset)
            segments = parse_ssd_segments(
                payload,
                fallback_start=start,
                fallback_end=end,
                max_time_seconds=end if end > 0 else None,
            )
            for segment in segments:
                segment.start += offset
                segment.end += offset
                if segment.speaker_id:
                    # 重连后说话人编号会重置，用会话序号区分不同批次。
                    segment.speaker_id = f"{task.session_index}:{segment.speaker_id}"
            new_lines = [segment.to_dict() for segment in segments]
            task.lines.extend(new_lines)
            task.partial_text = ""
            task.message = "已收到最终字幕"

        logger.info(
            "火山引擎最终字幕 task_id=%s segments=%d",
            task.task_id, len(new_lines),
        )
        # 只推送新增分段，避免长直播反复传输全部历史字幕。
        self._publish(
            task,
            {
                "type": "segments",
                "lines": new_lines,
                "buffer_transcription": "",
            },
        )

    def _on_failed(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        message = self._error_text(payload)
        logger.warning("火山引擎当前句识别失败，task_id=%s：%s", task.task_id, message)
        with task.lock:
            task.message = f"当前句识别失败：{message}"
            task.partial_text = ""
        # 单句失败不终止整个任务，只提示前端。
        self._publish(task, {"type": "partial", "buffer_transcription": ""})
        self._publish(task, {"type": "segment_error", "message": message})

    def _on_session_closed(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        # 只标记会话已关闭；用户主动停止时 stop_event 已经为 True。
        # 不在这里发布终态，服务端正常关闭后任务线程会继续重连。
        if task.session_closed is not None:
            task.session_closed.set()
        with task.lock:
            task.message = "火山引擎会话已关闭"

    def _on_session_failed(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        # session.failed：本次会话失败并结束，但不代表整个直播任务结束。
        # 标记当前会话结束，让任务线程按重连策略重新建立会话。
        message = self._error_text(payload)
        logger.warning("火山引擎会话失败，task_id=%s：%s", task.task_id, message)
        with task.lock:
            task.message = f"会话失败，准备重连：{message}"
        if task.session_closed is not None:
            task.session_closed.set()
        self._publish(task, {"type": "warning", "message": f"会话失败，准备重连：{message}"})

    def _on_error(self, task: RealtimeTask, payload: dict[str, Any]) -> None:
        # 官方文档：error 表示本次请求被拒绝，会话仍可继续，不能终止整个任务。
        message = self._error_text(payload)
        logger.warning("火山引擎接口错误，task_id=%s：%s", task.task_id, message)
        with task.lock:
            task.message = f"火山引擎接口错误：{message}"
        self._publish(task, {"type": "warning", "message": f"火山引擎接口错误：{message}"})

    # ─── 状态与事件 ───

    def _set_status(self, task: RealtimeTask, status: str, message: str) -> None:
        with task.lock:
            task.status = status
            task.message = message
            if status == "running" and task.started_at is None:
                task.started_at = time.time()
            if status in {"stopped", "completed", "error"}:
                task.stopped_at = time.time()
        self._publish(task, {"type": "status", "status": status, "message": message})

    @staticmethod
    def _publish(task: RealtimeTask, event: dict[str, Any]) -> None:
        with task.lock:
            task.event_seq += 1
            event = dict(event, _seq=task.event_seq)
            subscribers = list(task.subscribers)
        for subscriber in subscribers:
            try:
                subscriber.put_nowait(event)
            except queue.Full:
                try:
                    subscriber.get_nowait()
                except queue.Empty:
                    pass
                try:
                    subscriber.put_nowait(event)
                except queue.Full:
                    pass

    @staticmethod
    def _terminate_ffmpeg(task: RealtimeTask) -> None:
        """非阻塞清理：发 SIGTERM 后由后台线程负责回收，避免卡住事件循环。"""
        process = task.process
        task.process = None
        if not process:
            return
        try:
            if process.poll() is None:
                process.terminate()
        except Exception:
            logger.debug("终止 FFmpeg 进程失败", exc_info=True)
        RealtimeASRManager._reap_process(process)

    @staticmethod
    def _reap_process(process: subprocess.Popen) -> None:
        def reap() -> None:
            try:
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=2)
            except Exception:
                logger.debug("回收 FFmpeg 进程失败", exc_info=True)
            finally:
                try:
                    if process.stdout:
                        process.stdout.close()
                except Exception:
                    pass

        threading.Thread(
            target=reap, name="realtime-ffmpeg-reap", daemon=True
        ).start()


def create_realtime_manager(
    resolver: Callable[[str], Any],
    api_key: Optional[str] = None,
    ws_url: Optional[str] = None,
    ffmpeg_path: Optional[str] = None,
    delay: Optional[str] = None,
) -> RealtimeASRManager:
    """根据环境变量创建 RealtimeASRManager。"""
    return RealtimeASRManager(
        resolver=resolver,
        api_key=api_key if api_key is not None else os.getenv("VOLC_ASR_API_KEY", ""),
        ws_url=ws_url or os.getenv(
            "VOLC_ASR_WS_URL",
            "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime",
        ),
        ffmpeg_path=ffmpeg_path or os.getenv("FFMPEG_PATH", "ffmpeg"),
        delay=delay or os.getenv("VOLC_ASR_DELAY", "medium"),
    )
