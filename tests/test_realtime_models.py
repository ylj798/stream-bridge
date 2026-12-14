"""火山引擎实时字幕数据模型测试。"""
import unittest

from realtime_models import (
    RealtimeTaskRecord,
    format_subtitle_line,
    parse_ssd_segments,
)


class ParseSSDSegmentsTest(unittest.TestCase):
    def test_reads_segments_from_extension_with_seconds(self):
        payload = {
            "type": "conversation.item.input_audio_transcription.completed",
            "transcript": "大家好，欢迎来到直播间。",
            "extension": {
                "segments": [
                    {"speaker": "1", "start": 0.0, "end": 2.4,
                     "text": "大家好，欢迎来到直播间。"},
                ]
            },
        }

        segments = parse_ssd_segments(payload)

        self.assertEqual(len(segments), 1)
        self.assertEqual(segments[0].text, "大家好，欢迎来到直播间。")
        self.assertEqual(segments[0].speaker_id, "1")
        self.assertEqual(segments[0].speaker_name, "说话人 1")
        self.assertAlmostEqual(segments[0].start, 0.0)
        self.assertAlmostEqual(segments[0].end, 2.4)

    def test_reads_millisecond_timestamps(self):
        payload = {
            "extension": {
                "segments": [
                    {"speaker_id": "2", "start_ms": 1000, "end_ms": 4200,
                     "text": "大家好。"},
                ]
            }
        }

        segments = parse_ssd_segments(payload)

        self.assertEqual(segments[0].speaker_name, "说话人 2")
        self.assertAlmostEqual(segments[0].start, 1.0)
        self.assertAlmostEqual(segments[0].end, 4.2)

    def test_reads_start_time_end_time_as_milliseconds(self):
        payload = {
            "extension": {
                "segments": [
                    {"speaker": "1", "start_time": 1000, "end_time": 4200,
                     "text": "大家好。"},
                ]
            }
        }

        segments = parse_ssd_segments(payload)

        self.assertAlmostEqual(segments[0].start, 1.0)
        self.assertAlmostEqual(segments[0].end, 4.2)

    def test_bare_start_end_detects_milliseconds_from_session_hint(self):
        payload = {
            "extension": {
                "segments": [
                    {"speaker": "1", "start": 1000, "end": 4200,
                     "text": "大家好。"},
                ]
            }
        }

        segments = parse_ssd_segments(payload, max_time_seconds=4.2)

        self.assertAlmostEqual(segments[0].start, 1.0)
        self.assertAlmostEqual(segments[0].end, 4.2)

    def test_falls_back_to_transcript_without_segments(self):
        payload = {
            "type": "conversation.item.input_audio_transcription.completed",
            "transcript": "没有 SSD 分段时也要输出字幕。",
        }

        segments = parse_ssd_segments(payload, fallback_start=3.0, fallback_end=5.0)

        self.assertEqual(len(segments), 1)
        self.assertEqual(segments[0].text, "没有 SSD 分段时也要输出字幕。")
        self.assertIsNone(segments[0].speaker_id)
        self.assertAlmostEqual(segments[0].start, 3.0)
        self.assertAlmostEqual(segments[0].end, 5.0)

    def test_skips_empty_segments(self):
        payload = {
            "extension": {
                "segments": [
                    {"speaker": "1", "start": 0, "end": 1, "text": "  "},
                    {"speaker": "1", "start": 1, "end": 2, "text": "有效"},
                ]
            }
        }

        segments = parse_ssd_segments(payload)

        self.assertEqual([item.text for item in segments], ["有效"])

    def test_two_speakers_are_kept_separately(self):
        payload = {
            "extension": {
                "segments": [
                    {"speaker": "1", "start": 0, "end": 2, "text": "欢迎"},
                    {"speaker": "2", "start": 2, "end": 4, "text": "谢谢"},
                ]
            }
        }

        segments = parse_ssd_segments(payload)

        self.assertEqual(
            [(item.speaker_name, item.text) for item in segments],
            [("说话人 1", "欢迎"), ("说话人 2", "谢谢")],
        )


class FormatSubtitleLineTest(unittest.TestCase):
    def test_formats_timestamp_and_speaker(self):
        payload = {
            "extension": {
                "segments": [
                    {"speaker": "1", "start": 1, "end": 2, "text": "大家好"},
                ]
            }
        }
        segment = parse_ssd_segments(payload)[0]

        self.assertEqual(
            format_subtitle_line(segment),
            "[00:00:01] 说话人 1：大家好",
        )


class RealtimeTaskRecordTest(unittest.TestCase):
    def test_snapshot_exposes_lines_and_partial_text(self):
        snapshot = {
            "task_id": "abc",
            "room_url": "https://live.douyin.com/1",
            "status": "running",
            "message": "正在实时识别",
            "created_at": 1.0,
            "started_at": 2.0,
            "lines": [
                {"text": "大家好", "start": 1, "end": 2,
                 "speaker_id": "1", "speaker_name": "说话人 1"},
            ],
            "buffer_transcription": "正在说",
            "server_session_id": "sess-1",
        }

        record = RealtimeTaskRecord.from_engine_snapshot(snapshot)
        data = record.to_dict()

        self.assertEqual(data["task_id"], "abc")
        self.assertEqual(data["lines"][0]["speaker_name"], "说话人 1")
        self.assertEqual(data["buffer_transcription"], "正在说")
        self.assertEqual(data["server_session_id"], "sess-1")


if __name__ == "__main__":
    unittest.main()
