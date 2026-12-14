# 火山引擎 Realtime ASR 2.0 + 流式 SSD 对接文档

本文档描述 StreamBridge 新增的第二套实时语音识别功能：**火山引擎 Realtime ASR 2.0 + 流式说话人分离（Streaming SSD）**。

原有 WhisperLiveKit 集成（`asr_engine.py`、`asr_models.py`、`templates/asr.html`、`static/js/asr.js`、`/asr` 系列接口）完全保留，两套功能独立运行、互不影响。

官方参考：
- 实时语音识别模型文档：<https://docs.volcengine.com/docs/doubao-voice/real-time-speech-recognition>
- Realtime 接入指南：<https://docs.volcengine.com/docs/doubao-voice/realtime-voice-access-guide>
- 控制台开通「流式语音识别 2.0」并获取 API Key。

---

## 1. 开通服务及获取 API Key

1. 登录火山引擎控制台。
2. 进入「语音技术 > 开通管理」，开通 **流式语音识别 2.0**。
3. 在 API Key 管理页面创建 Key。
4. 将 Key 写入 StreamBridge 的 `.env` 或 `.env.development`：

```env
VOLC_ASR_API_KEY=你的火山引擎API_KEY
VOLC_ASR_DELAY=medium
```

`VOLC_ASR_API_KEY` 只在服务端使用，不会下发到浏览器。

> 说明：StreamBridge 启动时会自动加载项目根目录的 `.env` 和 `.env.development`，
> 无需再手动 `source`。优先级为：
>
> ```text
> 真实环境变量 > .env.development > .env
> ```
>
> 修改环境文件后需要重启 StreamBridge 才会生效。

---

## 2. Realtime ASR 2.0 + 流式 SSD 原理

```text
抖音直播间
    │ platforms.douyin.check_douyin_live() 解析真实流地址
    ▼
FFmpeg  16kHz / 单声道 / 16-bit PCM
    │ 每 100ms 一包，Base64 编码
    ▼
火山引擎 Realtime WebSocket
    wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime
    │ JSON 文本帧
    ├─ session.created
    ├─ input_audio_buffer.speech_started
    ├─ conversation.item.input_audio_transcription.partial
    ├─ input_audio_buffer.speech_stopped
    ├─ input_audio_buffer.committed
    ├─ conversation.item.added
    ├─ conversation.item.done
    ├─ conversation.item.input_audio_transcription.completed  ← 最终字幕 + SSD 分段
    └─ session.closed
    ▼
Flask 事件队列 → SSE → realtime.js → 页面字幕
```

关键点：

- 服务端使用 **Server VAD** 自动检测语音起止并分句。
- 识别过程中先返回 `partial` 临时字幕。
- `conversation.item.done` **不是**最终识别结果，必须继续等待
  `conversation.item.input_audio_transcription.completed`。
- 流式 SSD 的说话人分段在 completed 事件的 `extension.segments` 中返回。
- 只有 `delay=medium` 或 `delay=high` 支持流式 SSD。

---

## 3. session.create 完整 JSON

`realtime_engine.build_session_create()` 生成的结构：

```json
{
  "type": "session.create",
  "event_id": "<uuid>",
  "session": {
    "type": "transcription",
    "audio": {
      "input": {
        "format": {
          "type": "pcm",
          "rate": 16000
        },
        "transcription": {
          "model": "seed-asr-realtime-2.0",
          "delay": "medium"
        },
        "turn_detection": {
          "type": "server_vad",
          "silence_duration_ms": 800
        }
      }
    }
  },
  "extension": {
    "request": {
      "enable_speaker_info": true,
      "show_words_timestamps": true
    }
  }
}
```

SSD 参数位置固定为顶层 `extension.request`（与 `session` 同级）：

```text
extension.request
```

> 注意：该字段**不在** `session.audio.input.transcription` 内。
> 官方 Python Demo 和线上实测均以顶层 `extension` 生效；放错位置时接口仍能识别，
> 但不会返回 `extension.segments` 和 `words`。

- `enable_speaker_info=true`：启用流式说话人分离。
- `show_words_timestamps=true`：返回字词时间戳。
- `delay`：只允许 `medium` / `high`，其他值会在启动任务时直接报错。

---

## 4. WebSocket 鉴权

```python
headers = {
    "X-Api-Key": VOLC_ASR_API_KEY,
}
```

`realtime_engine._connect_websocket()` 同时兼容 `websockets` 新旧版本：

- `websockets >= 12`：`additional_headers`
- 旧版本：`extra_headers`

同一连接同一时间只支持一个会话。

---

## 5. 音频格式和 Base64 分包

| 项目 | 值 |
| --- | --- |
| 格式 | PCM（`s16le`） |
| 采样率 | 16000 Hz |
| 声道 | 单声道 |
| 位深 | 16 bit |
| 分包 | 100 ms |
| 单包字节数 | `16000 * 2 * 100 / 1000 = 3200` |

FFmpeg 命令（由 `RealtimeASRManager._start_ffmpeg()` 执行）：

```bash
ffmpeg -hide_banner -loglevel error -nostdin \
  -i "<直播流地址>" -vn -ac 1 -ar 16000 \
  -f s16le -acodec pcm_s16le pipe:1
```

每包发送：

```json
{
  "type": "input_audio_buffer.append",
  "event_id": "<uuid>",
  "audio": "<base64_audio>"
}
```

发送节奏：读取一包后，如果耗时不足 100ms，则补足到 100ms 再读下一包，避免把已缓存的直播音频一次性灌给服务端。

---

## 6. 上行事件和下行事件

### 上行（客户端 → 服务端）

| 事件 | 作用 |
| --- | --- |
| `session.create` | 创建识别会话 |
| `input_audio_buffer.append` | 追加 Base64 音频 |
| `session.close` | 结束会话，等待剩余结果 |

### 下行（服务端 → 客户端）

| 事件 | StreamBridge 处理逻辑 |
| --- | --- |
| `session.created` | 记录服务端 session ID |
| `input_audio_buffer.speech_started` | 创建临时字幕段，记录 `audio_start_ms` |
| `conversation.item.input_audio_transcription.partial` | 更新 `partial_transcript` 临时字幕 |
| `input_audio_buffer.speech_stopped` | 记录 `audio_end_ms` |
| `input_audio_buffer.committed` | 音频提交完成 |
| `conversation.item.added` | 记录语音段 |
| `conversation.item.done` | 只表示处理完成，继续等待最终识别 |
| `conversation.item.input_audio_transcription.completed` | 保存正式字幕和 SSD 分段 |
| `conversation.item.input_audio_transcription.failed` | 记录当前句错误，不终止任务 |
| `session.closed` | 当前会话结束；客户端主动断开连接；直播流断开时任务线程会自动重连 |
| `session.failed` | 本次会话失败并结束，记录原因后自动重建会话 |
| `error` | 单次请求被拒绝，记录告警但会话继续 |

注意：部分直播流可能连续长时间不说话，页面会保持 `running` 状态，这是正常的。

---

## 7. SSD 说话人标签解析

completed 事件示例（SSD 分段位于 `extension.segments`）：

```json
{
  "type": "conversation.item.input_audio_transcription.completed",
  "event_id": "<event_id>",
  "item_id": "item_001",
  "transcript": "大家好。欢迎来到直播间。",
  "extension": {
    "segments": [
      {"speaker": "1", "start": 0.0, "end": 2.4, "text": "大家好。"},
      {"speaker": "2", "start": 2.4, "end": 4.8, "text": "欢迎来到直播间。"}
    ]
  }
}
```

`realtime_models.parse_ssd_segments()` 的兼容规则：

- 优先读取 `extension.segments`；
- 也兼容 `payload.segments`、`extension.request.segments`、`extension.result.segments`；
- 单段文本字段：`text` / `transcript`；
- 时间字段：
  - 秒：`start`、`end`、`begin`、`stop`
  - 毫秒：`start_ms`、`end_ms`、`begin_ms`、`start_time_ms`、`begin_time_ms`
  - 带 `_time` 的字段（`start_time`、`end_time`、`begin_time`）按火山引擎习惯视为毫秒
- 说话人字段：`speaker` / `speaker_id` / `speakerId`，显示名可用 `speaker_name` / `speakerName`；
- 没有 segments 时回退到整句 `transcript`，此时不伪造说话人；
- 空文本分段会被丢弃。

最终展示格式：

```text
[00:00:01] 说话人 1：大家好，欢迎来到直播间。
[00:00:04] 说话人 2：大家好。
```

---

## 8. Flask 后端集成

新增文件：

```text
realtime_engine.py     # 火山引擎识别引擎
realtime_models.py     # 任务、字幕、SSD 分段模型
templates/realtime.html
static/js/realtime.js
```

`app.py` 在原有 WhisperLiveKit 路由之后新增：

| 方法 | 地址 | 作用 |
| --- | --- | --- |
| GET | `/realtime` | 火山引擎识别页面 |
| POST | `/api/realtime/start` | 启动识别 |
| GET | `/api/realtime/task/<task_id>` | 获取任务状态 |
| GET | `/realtime/events/<task_id>` | SSE 实时字幕 |
| POST | `/api/realtime/stop/<task_id>` | 停止识别 |
| GET | `/api/realtime/health` | 查看当前火山引擎配置（不返回 Key） |

管理器的延迟初始化：

```python
def _get_realtime_manager():
    ...
    from realtime_engine import RealtimeASRManager
    from platforms.douyin import check_douyin_live
    return RealtimeASRManager(
        resolver=...,
        api_key=app.config['VOLC_ASR_API_KEY'],
        ws_url=app.config['VOLC_ASR_WS_URL'],
        model=app.config['VOLC_ASR_MODEL'],
        delay=app.config['VOLC_ASR_DELAY'],
        ...
    )
```

启动接口只接受抖音直播间地址，复用现有 `check_douyin_live()`，避免把接口变成任意 URL 拉流代理（SSRF）。

---

## 9. SSE 字幕推送

`GET /realtime/events/<task_id>` 返回 `text/event-stream`：

```text
data: {"type":"snapshot", ...}

data: {"type":"partial","buffer_transcription":"临时文本"}

data: {"type":"segments","lines":[新增的说话人分段]}

data: {"type":"status","status":"running","message":"已连接火山引擎，正在实时识别"}
```

每个任务有独立的事件队列，先发送当前快照，再持续推送。页面刷新或 EventSource 自动重连后可恢复显示。

关闭任务时队列会收到 `status=stopped/error`，前端据此关闭 EventSource。

---

## 10. 前端字幕展示

`templates/realtime.html` + `static/js/realtime.js`：

- 输入抖音直播间地址，点击「开始识别」。
- 临时字幕显示在「正在识别 · 临时字幕」区域。
- 最终字幕按 SSD 分段逐条追加，带时间戳和说话人标签。
- 顶部统计「说话人分段」数量。
- 页面加载时调用 `/api/realtime/health`，显示当前模型和 SSD 档位；未配置 Key 时给出提示。
- 支持「复制文字」，复制内容格式与页面一致。

`realtime.js` 对说话人编号不做 `+1` 处理，直接使用服务端返回的 `1`、`2` 编号。

---

## 11. 停止识别及资源清理

调用 `POST /api/realtime/stop/<task_id>` 后，引擎按以下顺序停止：

1. 设置 `stop_event`，状态切换为 `stopping`。
2. 终止 FFmpeg 进程，停止音频读取。
3. 停止发送 `input_audio_buffer.append`。
4. 发送 `session.close`。
5. 等待 `session.closed`（最长 `VOLC_ASR_CLOSE_TIMEOUT` 秒），继续接收尾句结果。
6. 关闭 WebSocket，取消接收协程。
7. 清理 FFmpeg 进程和管道，写入 `stopped_at`。

服务端主动发送 `session.closed` 时，表示当前 WebSocket 会话正常结束，客户端应主动断开连接。若用户没有点击「停止识别」，任务线程会重新解析直播间并建立新会话，字幕时间轴和已有字幕继续累积；`session.failed` 表示本次会话失败，同样会自动重建会话。只有用户停止或发生鉴权错误时才彻底结束任务并清理资源。

---

## 12. 常见错误和排查

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `未配置 VOLC_ASR_API_KEY` | `.env` / `.env.development` 未填写，或填写后未重启 | 填写后重启 StreamBridge |
| `等待火山引擎 session.created 超时` | Key 错误、网络不通、服务未开通 | 检查 Key、控制台开通状态和网络 |
| `VOLC_ASR_DELAY 只能是 medium 或 high` | 配置了 `low` 等档位 | 改为 `medium` 或 `high` |
| 有临时字幕但永远没有最终字幕 | 还在等待 completed 事件 | 正常现象；确认 `conversation.item.done` 后继续等待 completed |
| 没有说话人标签 | 未开启 SSD 或服务端未返回 segments | 确认 `enable_speaker_info=true`、`delay=medium/high` |
| 说话人时间戳异常 | 服务端返回毫秒字段 | 已兼容 `*_ms`；若厂商字段变化，调整 `parse_ssd_segments()` |
| 点击「停止识别」没反应，或识别期间其他页面卡住 | gunicorn 单 worker（sync）被 SSE 长连接占满 | 用 `--threads 8` 启动；页面停止前也会主动断开 SSE 作为兜底 |
| `直播间未开播或无法获取直播流` | 抖音解析失败 | 先用其他页面验证该直播间能否解析 |
| `直接访问 /api/realtime/*` 返回登录页 | 路由带 `@login_required` | 先登录 StreamBridge |
| Docker 中提示缺少 websockets | 镜像依赖未安装 | `requirements.txt` 已加入 `websockets`，重新构建镜像 |

诊断顺序：

1. `GET /api/realtime/health` 确认 Key 是否配置、delay 是否正确。
2. 查看 StreamBridge 日志中 `火山引擎会话已建立` 和 `火山引擎最终字幕`。
3. 确认 FFmpeg 命令能单独拉流：

```bash
ffmpeg -hide_banner -loglevel error -i "<直播流地址>" -vn -ac 1 -ar 16000 -f s16le pipe:1 | head -c 3200 | wc -c
```

---

## 13. 启动、测试和部署

### 本地启动

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

`.env` 或 `.env.development`：

```env
VOLC_ASR_API_KEY=你的火山引擎API_KEY
VOLC_ASR_DELAY=medium
```

启动（环境文件会自动加载）：

```bash
python app.py
```

如果使用 gunicorn，**必须开启多线程**（与 Dockerfile 一致）：

```bash
gunicorn --bind 0.0.0.0:5300 --workers 1 --threads 8 --timeout 300 app:app
```

> 原因：实时字幕使用 SSE 长连接。gunicorn 默认的 sync worker 一个进程同时只能处理
> 一个请求，SSE 会占满 worker，导致「停止识别」等其他请求排队无响应。

访问：

```text
http://127.0.0.1:5300/realtime
```

### 单元测试

```bash
python3 -m unittest discover -s tests -v
```

### 接口自测

```bash
# 查看配置（需要登录 Cookie）
curl -b "session=<登录后的Cookie>" http://127.0.0.1:5300/api/realtime/health

# 启动识别
curl -b "session=<登录后的Cookie>" -H 'Content-Type: application/json' \
  -d '{"room_url":"https://live.douyin.com/123456"}' \
  http://127.0.0.1:5300/api/realtime/start

# 查看任务
curl -b "session=<登录后的Cookie>" \
  http://127.0.0.1:5300/api/realtime/task/<task_id>

# 停止任务
curl -b "session=<登录后的Cookie>" -X POST \
  http://127.0.0.1:5300/api/realtime/stop/<task_id>
```

### 生产部署

```bash
docker compose up -d --build
```

`docker-compose.yml` 中通过环境变量注入：

```yaml
environment:
  - VOLC_ASR_API_KEY=${VOLC_ASR_API_KEY}
  - VOLC_ASR_DELAY=${VOLC_ASR_DELAY:-medium}
```

Gunicorn 建议保持 `--workers 1 --threads 8`，因为识别任务和 SSE 连接都由同一个进程内的任务管理器维护。
