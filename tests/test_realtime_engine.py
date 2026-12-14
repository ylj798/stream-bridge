"""火山引擎 Realtime ASR 引擎纯函数测试。"""
import asyncio
import threading
import time
import unittest

from realtime_engine import (
    RealtimeASRManager,
    RealtimeTask,
    build_session_create,
    extract_partial_text,
    is_fatal_handshake_error,
)


class BuildSessionCreateTest(unittest.TestCase):
    def test_builds_session_create_with_ssd_extension(self):
        payload = build_session_create(
            model="seed-asr-realtime-2.0",
            delay="medium",
            sample_rate=16000,
            silence_duration_ms=800,
            enable_speaker_info=True,
            show_words_timestamps=True,
            event_id="evt-1",
        )

        self.assertEqual(payload["type"], "session.create")
        self.assertEqual(payload["event_id"], "evt-1")
        session = payload["session"]
        self.assertEqual(session["type"], "transcription")

        audio_input = session["audio"]["input"]
        self.assertEqual(audio_input["format"], {"type": "pcm", "rate": 16000})
        transcription = audio_input["transcription"]
        self.assertEqual(transcription["model"], "seed-asr-realtime-2.0")
        self.assertEqual(transcription["delay"], "medium")
        # 官方 Demo / 线上验证：extension 与 session 同级，不在 transcription 内。
        self.assertNotIn("extension", transcription)
        self.assertEqual(
            payload["extension"]["request"],
            {"enable_speaker_info": True, "show_words_timestamps": True},
        )
        self.assertEqual(
            audio_input["turn_detection"],
            {"type": "server_vad", "silence_duration_ms": 800},
        )

    def test_high_delay_is_supported(self):
        payload = build_session_create(
            model="seed-asr-realtime-2.0", delay="high", sample_rate=16000,
            silence_duration_ms=800, enable_speaker_info=True,
            show_words_timestamps=True,
        )
        self.assertEqual(payload["session"]["audio"]["input"]["transcription"]["delay"], "high")

    def test_rejects_delay_without_streaming_ssd(self):
        with self.assertRaises(ValueError):
            build_session_create(
                model="seed-asr-realtime-2.0", delay="low", sample_rate=16000,
                silence_duration_ms=800, enable_speaker_info=True,
                show_words_timestamps=True,
            )


class ExtractPartialTextTest(unittest.TestCase):
    def test_reads_partial_transcript_from_official_event(self):
        payload = {
            "type": "conversation.item.input_audio_transcription.partial",
            "item_id": "item_001",
            "partial_transcript": "我想查询订单",
        }
        self.assertEqual(extract_partial_text(payload), "我想查询订单")

    def test_returns_none_when_event_has_no_text(self):
        self.assertIsNone(extract_partial_text({"item_id": "item_001"}))

    def test_empty_partial_transcript_clears_text(self):
        self.assertEqual(
            extract_partial_text({"partial_transcript": ""}),
            "",
        )


class FatalHandshakeErrorTest(unittest.TestCase):
    def test_401_status_code_is_fatal(self):
        class Error(Exception):
            status_code = 401
        self.assertTrue(is_fatal_handshake_error(Error()))

    def test_response_403_is_fatal(self):
        class Response:
            status_code = 403

        class Error(Exception):
            response = Response()
        self.assertTrue(is_fatal_handshake_error(Error()))

    def test_other_errors_are_not_fatal(self):
        class Error(Exception):
            status_code = 500
        self.assertFalse(is_fatal_handshake_error(Error()))
        self.assertFalse(is_fatal_handshake_error(ValueError("boom")))


class SessionClosedHandlerTest(unittest.TestCase):
    def test_server_closed_does_not_look_like_user_stop(self):
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        task = RealtimeTask(task_id="t", room_url="u", status="running")
        task.session_closed = asyncio.Event()

        manager._on_session_closed(task, {"type": "session.closed"})

        self.assertTrue(task.session_closed.is_set())
        # 用户主动停止时 stop_event 已经为 True；服务端正常关闭应允许任务线程重连。
        self.assertFalse(task.stop_event.is_set())
        # 不能提前发布终态，否则前端会关闭 SSE，任务却还在重连。
        self.assertEqual(task.status, "running")
        self.assertIsNone(task.stopped_at)

    def test_reset_session_state_clears_item_dedup(self):
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        task = RealtimeTask(task_id="t", room_url="u")
        task.completed_item_ids.add("item_001")
        task.current_item_id = "item_001"
        task.speech_started_at = 1.0
        task.time_offset = 5.0
        task.audio_origin = time.monotonic() - 2.0
        task.session_index = 1

        manager._reset_session_state(task)

        # 新会话的 item_id 可能从 item_001 重新开始，必须清空上一会话的去重集合。
        self.assertEqual(task.completed_item_ids, set())
        self.assertIsNone(task.current_item_id)
        self.assertIsNone(task.speech_started_at)
        self.assertIsNotNone(task.session_closed)
        # 上一会话已播放约 2 秒，新会话时间轴要接着走。
        self.assertGreaterEqual(task.time_offset, 7.0)
        self.assertEqual(task.session_index, 2)


class ErrorEventTest(unittest.TestCase):
    def test_error_event_keeps_session_alive(self):
        # 官方文档：error 表示本次请求被拒绝，会话仍可继续。
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        task = RealtimeTask(task_id="t", room_url="u", status="running")
        task.session_closed = asyncio.Event()

        manager._handle_event(task, {
            "type": "error",
            "error": {"type": "invalid_request_error", "message": "参数错误"},
        })

        self.assertFalse(task.stop_event.is_set())
        self.assertFalse(task.session_closed.is_set())
        self.assertIsNone(task.process)
        self.assertEqual(task.status, "running")

    def test_session_failed_ends_current_session_without_stopping_task(self):
        # session.failed 表示本次会话失败并结束，需要重建会话。
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        task = RealtimeTask(task_id="t", room_url="u", status="running")
        task.session_closed = asyncio.Event()

        manager._handle_event(task, {
            "type": "session.failed",
            "error": {"type": "server_error", "message": "会话失败"},
        })

        self.assertFalse(task.stop_event.is_set())
        self.assertTrue(task.session_closed.is_set())


class CompletedTimeOffsetTest(unittest.TestCase):
    def test_offsets_times_and_namespaces_speaker_ids(self):
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        task = RealtimeTask(task_id="t", room_url="u", status="running")
        task.time_offset = 10.0
        task.audio_origin = time.monotonic()
        task.session_index = 2

        manager._handle_event(task, {
            "type": "conversation.item.input_audio_transcription.completed",
            "item_id": "item_1",
            "transcript": "大家好",
            "extension": {"segments": [
                {"speaker": "1", "start": 1.0, "end": 2.0, "text": "大家好"},
            ]},
        })

        line = task.lines[0]
        self.assertAlmostEqual(line["start"], 11.0)
        self.assertAlmostEqual(line["end"], 12.0)
        # 重连后说话人编号会重置，用会话序号区分，避免“说话人 1”被合并。
        self.assertEqual(line["speaker_id"], "2:1")
        self.assertEqual(line["speaker_name"], "说话人 1")


class PerItemTimeTest(unittest.TestCase):
    def test_completed_uses_its_own_item_times(self):
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        task = RealtimeTask(task_id="t", room_url="u", status="running")
        task.audio_origin = time.monotonic()

        # item A 开始/结束，随后 item B 开始，A 的 completed 才到。
        manager._handle_event(task, {
            "type": "input_audio_buffer.speech_started",
            "item_id": "A", "audio_start_ms": 1000,
        })
        manager._handle_event(task, {
            "type": "input_audio_buffer.speech_stopped",
            "item_id": "A", "audio_end_ms": 2000,
        })
        manager._handle_event(task, {
            "type": "input_audio_buffer.speech_started",
            "item_id": "B", "audio_start_ms": 3000,
        })
        manager._handle_event(task, {
            "type": "conversation.item.input_audio_transcription.completed",
            "item_id": "A",
            "transcript": "第一句",
            "extension": {"segments": [
                {"speaker": "1", "text": "第一句"},
            ]},
        })

        line = task.lines[0]
        # A 必须使用 A 自己的 1.0~2.0，而不是 B 的开始时间。
        self.assertAlmostEqual(line["start"], 1.0)
        self.assertAlmostEqual(line["end"], 2.0)


class ConnectWebsocketTest(unittest.TestCase):
    class FakeWebsockets:
        def __init__(self, supported):
            self.supported = supported
            self.calls = []

        def connect(self, url, **kwargs):
            self.calls.append(kwargs)
            if set(kwargs) - self.supported:
                raise TypeError("unsupported keyword")
            return "connection"

    def make_manager(self):
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        manager.api_key = "test-key"
        manager.ws_url = "wss://example.test/realtime"
        manager.connect_timeout = 5
        return manager

    def test_disables_system_proxy_for_direct_connection(self):
        fake = self.FakeWebsockets({
            "additional_headers", "proxy", "open_timeout", "max_size",
            "ping_interval", "ping_timeout",
        })
        manager = self.make_manager()

        self.assertEqual(manager._connect_websocket(fake), "connection")
        self.assertEqual(len(fake.calls), 1)
        self.assertIsNone(fake.calls[0]["proxy"])
        self.assertEqual(fake.calls[0]["additional_headers"], {"X-Api-Key": "test-key"})

    def test_retries_without_proxy_on_older_websockets(self):
        fake = self.FakeWebsockets({
            "additional_headers", "open_timeout", "max_size",
            "ping_interval", "ping_timeout",
        })
        manager = self.make_manager()

        self.assertEqual(manager._connect_websocket(fake), "connection")
        self.assertEqual(len(fake.calls), 2)
        self.assertNotIn("proxy", fake.calls[1])

    def test_falls_back_to_extra_headers(self):
        fake = self.FakeWebsockets({
            "extra_headers", "open_timeout", "max_size",
            "ping_interval", "ping_timeout",
        })
        manager = self.make_manager()

        self.assertEqual(manager._connect_websocket(fake), "connection")
        self.assertEqual(len(fake.calls), 3)
        self.assertIn("extra_headers", fake.calls[2])
        self.assertNotIn("proxy", fake.calls[2])


class StopIdempotentTest(unittest.TestCase):
    def test_stop_terminal_task_does_not_resurrect_stopping(self):
        manager = RealtimeASRManager.__new__(RealtimeASRManager)
        manager._tasks_lock = threading.RLock()
        task = RealtimeTask(task_id="t", room_url="u", status="stopped")
        thread = threading.Thread(target=lambda: None)
        thread.start()
        thread.join()
        task.thread = thread
        manager._tasks = {"t": task}

        self.assertTrue(manager.stop("t"))
        self.assertEqual(task.status, "stopped")


if __name__ == "__main__":
    unittest.main()
