import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, 'data')
os.makedirs(DATA_DIR, exist_ok=True)


def _load_env_files(*paths):
    """加载 .env / .env.development，让本地启动无需手动 export。

    规则：
    - 已存在的真实环境变量优先级最高，不会被文件覆盖；
    - 后面的文件覆盖前面的文件（.env.development 覆盖 .env）。
    """
    original = dict(os.environ)
    for path in paths:
        if not os.path.isfile(path):
            continue
        try:
            with open(path, 'r', encoding='utf-8-sig') as fh:
                lines = fh.readlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            if line.startswith('export '):
                line = line[len('export '):].strip()
            if '=' not in line:
                continue
            key, value = line.split('=', 1)
            key = key.strip()
            if not key:
                continue
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                value = value[1:-1]
            os.environ[key] = value
    # 真实环境变量覆盖文件中的值
    os.environ.update(original)


_load_env_files(
    os.path.join(BASE_DIR, '.env'),
    os.path.join(BASE_DIR, '.env.development'),
)


class Config:
    SECRET_KEY = os.environ.get('SECRET_KEY', 'stream-bridge-secret-key-change-me')
    SQLALCHEMY_DATABASE_URI = os.environ.get(
        'DATABASE_URL',
        f'sqlite:///{os.path.join(DATA_DIR, "streambridge.db")}'
    )
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SESSION_COOKIE_HTTPONLY = True
    SESSION_COOKIE_SAMESITE = 'Lax'

    FFMPEG_PATH = os.environ.get('FFMPEG_PATH', 'ffmpeg')
    # WhisperLiveKit 实时语音识别
    WHISPERLIVEKIT_WS = os.environ.get('WHISPERLIVEKIT_WS','ws://127.0.0.1:8000/asr')

    # ─── 火山引擎 Realtime ASR 2.0 + 流式 SSD ───
    VOLC_ASR_API_KEY = os.environ.get('VOLC_ASR_API_KEY', '')
    VOLC_ASR_WS_URL = os.environ.get(
        'VOLC_ASR_WS_URL',
        'wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime'
    )
    VOLC_ASR_MODEL = os.environ.get('VOLC_ASR_MODEL', 'seed-asr-realtime-2.0')
    # 只有 medium / high 支持流式 SSD
    VOLC_ASR_DELAY = os.environ.get('VOLC_ASR_DELAY', 'medium')
    VOLC_ASR_SAMPLE_RATE = int(os.environ.get('VOLC_ASR_SAMPLE_RATE', '16000'))
    VOLC_ASR_CHANNELS = int(os.environ.get('VOLC_ASR_CHANNELS', '1'))
    VOLC_ASR_SAMPLE_WIDTH = int(os.environ.get('VOLC_ASR_SAMPLE_WIDTH', '2'))
    VOLC_ASR_CHUNK_MS = int(os.environ.get('VOLC_ASR_CHUNK_MS', '100'))
    VOLC_ASR_SILENCE_DURATION_MS = int(
        os.environ.get('VOLC_ASR_SILENCE_DURATION_MS', '800')
    )
    VOLC_ASR_ENABLE_SPEAKER_INFO = os.environ.get(
        'VOLC_ASR_ENABLE_SPEAKER_INFO', '1'
    ).lower() not in ('0', 'false', 'no', 'off')
    VOLC_ASR_SHOW_WORDS_TIMESTAMPS = os.environ.get(
        'VOLC_ASR_SHOW_WORDS_TIMESTAMPS', '1'
    ).lower() not in ('0', 'false', 'no', 'off')
    VOLC_ASR_CONNECT_TIMEOUT = float(os.environ.get('VOLC_ASR_CONNECT_TIMEOUT', '15'))
    VOLC_ASR_CLOSE_TIMEOUT = float(os.environ.get('VOLC_ASR_CLOSE_TIMEOUT', '15'))

    YTDLP_PATH = os.environ.get('YTDLP_PATH', 'yt-dlp')
    MONITOR_INTERVAL = int(os.environ.get('MONITOR_INTERVAL', '60'))

    DEFAULT_ADMIN_USER = os.environ.get('ADMIN_USER', 'admin')
    DEFAULT_ADMIN_PASS = os.environ.get('ADMIN_PASS', 'admin123')

    DEFAULT_VIDEO_CODEC = os.environ.get('VIDEO_CODEC', 'copy')
    DEFAULT_AUDIO_CODEC = os.environ.get('AUDIO_CODEC', 'aac')
    DEFAULT_AUDIO_BITRATE = os.environ.get('AUDIO_BITRATE', '128k')

    SUPPORTED_PLATFORMS = {
        'douyin': '抖音',
        'kuaishou': '快手',
        'bilibili': 'B站',
        'huya': '虎牙',
        'douyu': '斗鱼',
        'yy': 'YY',
        'twitch': 'Twitch',
        'youtube': 'YouTube',
        'custom': '自定义',
    }

    YOUTUBE_RTMP_BASE = 'rtmp://a.rtmp.youtube.com/live2'
