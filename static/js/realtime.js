(() => {
    "use strict";

    const root = document.getElementById("realtimeApp");
    if (!root) return;

    const $ = (id) => document.getElementById(id);
    const els = {
        roomUrl: $("roomUrl"), startBtn: $("startBtn"), stopBtn: $("stopBtn"),
        copyBtn: $("copyBtn"), statusBadge: $("statusBadge"),
        activeCount: $("activeCount"), segmentCount: $("segmentCount"),
        subtitleList: $("subtitleList"), bufferText: $("bufferText"),
        errorMessage: $("errorMessage"), taskInfo: $("taskInfo"),
        engineInfo: $("engineInfo"),
        diarizationStatus: $("diarizationStatus"), speakerCount: $("speakerCount"),
        speakerLegend: $("speakerLegend"),
    };

    const initialRoomUrl = new URLSearchParams(window.location.search).get("room_url");
    if (initialRoomUrl) els.roomUrl.value = initialRoomUrl;

    const urls = {
        start: root.dataset.startUrl, stop: root.dataset.stopTemplate,
        events: root.dataset.eventsTemplate, task: root.dataset.taskTemplate,
        health: root.dataset.healthUrl,
    };

    let taskId = null;
    let eventSource = null;
    let currentLines = [];
    let currentBuffer = "";
    let currentStatus = "idle";

    const terminalStates = new Set(["stopped", "completed", "error"]);
    const activeStates = new Set(["starting", "connecting", "running", "reconnecting", "stopping"]);
    const palette = [
        ["#3978d4", "#edf3ff"], ["#15966d", "#e9f7f1"],
        ["#d97706", "#fff4e5"], ["#8b5cf6", "#f2edff"],
        ["#db4b78", "#fff0f5"], ["#0e8b9a", "#e8f8fa"],
        ["#64748b", "#eef2f6"], ["#a16207", "#faf3df"],
    ];

    function withTask(template, id) {
        return template.replace("__TASK_ID__", encodeURIComponent(id));
    }

    function showError(message) {
        els.errorMessage.textContent = message || "";
        els.errorMessage.hidden = !message;
    }

    function setStatus(status, message) {
        currentStatus = status || "unknown";
        const labels = {
            idle: "等待开始", starting: "正在启动", connecting: "正在连接火山引擎",
            running: "正在识别", reconnecting: "直播流重连中", stopping: "正在停止",
            stopped: "已停止", completed: "已完成", error: "识别异常",
            unknown: "状态未知",
        };
        els.statusBadge.textContent = message || labels[currentStatus] || currentStatus;
        els.statusBadge.className = "status";
        if (currentStatus === "running") els.statusBadge.classList.add("running");
        if (currentStatus === "error") els.statusBadge.classList.add("error");

        const active = activeStates.has(currentStatus);
        els.activeCount.textContent = active ? "1" : "0";
        els.startBtn.disabled = active;
        els.stopBtn.disabled = !active || currentStatus === "stopping";
        els.copyBtn.disabled = currentLines.length === 0 && !currentBuffer;
        els.roomUrl.disabled = active;
    }

    function formatTime(seconds) {
        const value = Math.max(0, Number(seconds) || 0);
        const total = Math.floor(value);
        const hh = String(Math.floor(total / 3600)).padStart(2, "0");
        const mm = String(Math.floor((total % 3600) / 60)).padStart(2, "0");
        const ss = String(total % 60).padStart(2, "0");
        return `${hh}:${mm}:${ss}`;
    }

    function getSpeakerInfo(line) {
        if (!line || typeof line !== "object") return null;
        let raw = line.speaker_id ?? line.speakerId ?? line.speaker;
        if (raw && typeof raw === "object") {
            raw = raw.id ?? raw.speaker_id ?? raw.label ?? raw.name;
        }
        const explicitName = line.speaker_name ?? line.speakerName;
        if ((raw === undefined || raw === null || raw === "") && !explicitName) return null;

        const id = raw === undefined || raw === null || raw === ""
            ? String(explicitName) : String(raw);
        let name = explicitName ? String(explicitName) : "";
        if (!name) {
            // 火山引擎 SSD 直接返回 1、2 这样的编号，不再自行 +1。
            const match = id.match(/speaker[\s_-]*(\d+)/i);
            if (/^\d+$/.test(id)) name = `说话人 ${Number(id) > 0 ? Number(id) : 1}`;
            else if (match) name = `说话人 ${Number(match[1])}`;
            else name = `说话人 ${id}`;
        }
        return { id, name };
    }

    function speakerColor(id) {
        let hash = 0;
        for (const char of String(id)) hash = ((hash * 31) + char.charCodeAt(0)) >>> 0;
        return palette[hash % palette.length];
    }

    function updateSpeakerSummary(lines) {
        const speakers = new Map();
        lines.forEach((line) => {
            const info = getSpeakerInfo(line);
            if (info && !speakers.has(info.id)) speakers.set(info.id, info);
        });

        els.speakerCount.textContent = `已识别 ${speakers.size} 位`;
        els.segmentCount.textContent = String(lines.filter((line) =>
            line && String(line.text || "").trim()
        ).length);
        els.diarizationStatus.textContent = speakers.size
            ? "SSD 说话人分段已返回" : "暂未收到说话人标记";
        els.speakerLegend.replaceChildren();

        speakers.forEach((info) => {
            const [color, bg] = speakerColor(info.id);
            const chip = document.createElement("span");
            chip.className = "speaker-chip";
            chip.style.setProperty("--speaker-color", color);
            chip.style.setProperty("--speaker-bg", bg);
            const dot = document.createElement("i");
            dot.className = "speaker-dot";
            const label = document.createElement("span");
            label.textContent = info.name;
            chip.append(dot, label);
            els.speakerLegend.appendChild(chip);
        });
    }

    function renderLines(lines) {
        currentLines = Array.isArray(lines) ? lines : [];
        updateSpeakerSummary(currentLines);
        els.subtitleList.replaceChildren();

        const validLines = currentLines.filter((line) =>
            line && String(line.text || "").trim()
        );

        if (!validLines.length) {
            const tip = document.createElement("div");
            tip.className = "hint";
            tip.textContent = "正在等待识别结果……";
            els.subtitleList.appendChild(tip);
        } else {
            validLines.forEach((line) => {
                const item = document.createElement("div");
                item.className = "subtitle-item";

                const meta = document.createElement("div");
                meta.className = "subtitle-meta";

                const time = document.createElement("span");
                time.className = "subtitle-time";
                time.textContent = formatTime(line.start);
                meta.appendChild(time);

                const speaker = getSpeakerInfo(line);
                if (speaker) {
                    const [color, bg] = speakerColor(speaker.id);
                    const label = document.createElement("span");
                    label.className = "speaker-label";
                    label.style.setProperty("--speaker-color", color);
                    label.style.setProperty("--speaker-bg", bg);
                    label.textContent = speaker.name;
                    meta.appendChild(label);
                }

                const text = document.createElement("div");
                text.className = "subtitle-text";
                text.textContent = String(line.text);
                item.append(meta, text);
                els.subtitleList.appendChild(item);
            });
        }

        els.subtitleList.scrollTop = els.subtitleList.scrollHeight;
        els.copyBtn.disabled = currentLines.length === 0 && !currentBuffer;
    }

    function appendLines(lines) {
        const incoming = (Array.isArray(lines) ? lines : []).filter((line) =>
            line && String(line.text || "").trim()
        );
        if (!incoming.length) return;
        currentLines = currentLines.concat(incoming);
        renderLines(currentLines);
    }

    function renderSnapshot(data) {
        if (Array.isArray(data.lines)) renderLines(data.lines);
        if (typeof data.buffer_transcription === "string") {
            currentBuffer = data.buffer_transcription;
            els.bufferText.textContent = currentBuffer || "暂无临时识别内容";
        }
        if (data.status) setStatus(data.status, data.message);
        if (data.task_id) taskId = data.task_id;
        if (data.error) showError(data.error);
        if (data.started_at) {
            const elapsed = Math.max(0, Date.now() / 1000 - Number(data.started_at));
            const session = data.server_session_id ? ` · 会话 ${data.server_session_id}` : "";
            els.taskInfo.textContent = `任务 ID：${taskId} · 已运行 ${formatTime(elapsed)}${session}`;
        }
        // 快照本身就是终态时不要再让 EventSource 自动重连。
        if (data.status && terminalStates.has(data.status)) closeEventSource();
    }

    function handleEvent(event) {
        if (!event || typeof event !== "object") return;

        if (event.type === "snapshot") {
            renderSnapshot(event);
            return;
        }
        if (event.type === "partial") {
            currentBuffer = event.buffer_transcription || "";
            els.bufferText.textContent = currentBuffer || "暂无临时识别内容";
            els.copyBtn.disabled = currentLines.length === 0 && !currentBuffer;
            return;
        }
        if (event.type === "segments") {
            appendLines(event.lines);
            currentBuffer = "";
            els.bufferText.textContent = "暂无临时识别内容";
            return;
        }
        if (event.type === "transcription") {
            // 兼容旧格式；不再用事件里的 status 覆盖 stopping/终态。
            renderLines(event.lines || event.segments || []);
            currentBuffer = event.buffer_transcription || "";
            els.bufferText.textContent = currentBuffer || "暂无临时识别内容";
            return;
        }
        if (event.type === "status") {
            setStatus(event.status, event.message);
            if (terminalStates.has(event.status)) {
                closeEventSource();
                refreshTaskSnapshot();
            }
            return;
        }
        if (event.type === "segment_error") {
            // 单句失败不终止整个识别任务。
            showError(`当前句识别失败：${event.message || "未知错误"}`);
            return;
        }
        if (event.type === "warning") {
            // 会话级告警（如单次请求被拒），任务仍会继续运行。
            showError(event.message || "识别服务提示");
            return;
        }
        if (event.type === "error") {
            showError(event.message || "识别任务发生错误");
            setStatus("error");
        }
    }

    function closeEventSource() {
        if (eventSource) {
            eventSource.close();
            eventSource = null;
        }
    }

    function connectEvents(id) {
        closeEventSource();
        eventSource = new EventSource(withTask(urls.events, id));
        eventSource.onmessage = (message) => {
            try { handleEvent(JSON.parse(message.data)); }
            catch (error) { console.error("解析火山引擎 SSE 消息失败", error); }
        };
        eventSource.onerror = () => {
            if (eventSource && eventSource.readyState === EventSource.CLOSED) {
                showError("字幕连接已关闭。可以刷新页面后通过任务状态接口恢复查看。");
            }
        };
    }

    async function refreshTaskSnapshot() {
        if (!taskId) return;
        try {
            const response = await fetch(withTask(urls.task, taskId));
            const result = await response.json();
            if (response.ok && result.success && result.task) renderSnapshot(result.task);
        } catch (error) {
            console.warn("刷新任务状态失败", error);
        }
    }

    async function loadEngineInfo() {
        if (!urls.health) return;
        try {
            const response = await fetch(urls.health);
            const result = await response.json();
            if (!response.ok || !result.success) return;
            const keyState = result.api_key_configured ? "API Key 已配置" : "未配置 API Key";
            els.engineInfo.textContent =
                `引擎：火山引擎 ${result.model} · SSD 档位 ${result.delay} · ${keyState}`;
            if (!result.api_key_configured) {
                showError("未配置 VOLC_ASR_API_KEY，请先在 .env 中填写火山引擎 API Key");
            }
        } catch (error) {
            console.warn("读取火山引擎配置失败", error);
        }
    }

    async function startTask() {
        showError("");
        const roomUrl = els.roomUrl.value.trim();
        if (!roomUrl) {
            showError("请先输入抖音直播间地址");
            els.roomUrl.focus();
            return;
        }
        els.startBtn.disabled = true;
        els.startBtn.textContent = "正在启动…";

        try {
            const response = await fetch(urls.start, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ room_url: roomUrl }),
            });
            const result = await response.json();
            if (!response.ok || !result.success) throw new Error(result.message || "启动识别失败");

            taskId = result.task_id;
            currentLines = [];
            currentBuffer = "";
            renderLines([]);
            els.bufferText.textContent = "等待音频输入……";
            els.taskInfo.textContent = `任务 ID：${taskId}`;
            setStatus(result.status || "starting");
            connectEvents(taskId);
        } catch (error) {
            showError(error.message || "启动识别失败");
            setStatus("idle");
        } finally {
            els.startBtn.textContent = "开始识别";
            if (!activeStates.has(currentStatus)) els.startBtn.disabled = false;
        }
    }

    async function waitForTerminal(id) {
        // SSE 在停止前已断开，这里用短轮询把最终状态同步到页面。
        for (let i = 0; i < 60; i += 1) {
            if (id !== taskId) return;
            await refreshTaskSnapshot();
            if (terminalStates.has(currentStatus)) return;
            await new Promise((resolve) => window.setTimeout(resolve, 500));
        }
    }

    async function stopTask() {
        if (!taskId) return;
        const stoppingTaskId = taskId;
        els.stopBtn.disabled = true;
        setStatus("stopping");
        // 先断开 SSE，释放服务器 worker。
        // 单 worker 的 sync gunicorn 下，长连接会占满 worker，stop 请求永远排队。
        closeEventSource();
        try {
            const response = await fetch(withTask(urls.stop, stoppingTaskId), { method: "POST" });
            const result = await response.json();
            if (!response.ok || !result.success) throw new Error(result.message || "停止请求失败");
            await waitForTerminal(stoppingTaskId);
        } catch (error) {
            showError(error.message || "停止识别失败");
            els.stopBtn.disabled = false;
            if (stoppingTaskId === taskId) connectEvents(taskId);
        }
    }

    function getAllText() {
        const finalText = currentLines.map((line) => {
            const text = String(line && line.text || "").trim();
            if (!text) return "";
            const speaker = getSpeakerInfo(line);
            const time = formatTime(line.start);
            return speaker ? `[${time}] ${speaker.name}：${text}` : `[${time}] ${text}`;
        }).filter(Boolean);
        if (currentBuffer.trim()) finalText.push(currentBuffer.trim());
        return finalText.join("\n");
    }

    async function copyText() {
        const text = getAllText();
        if (!text) return;
        try {
            await navigator.clipboard.writeText(text);
            els.copyBtn.textContent = "已复制";
            window.setTimeout(() => { els.copyBtn.textContent = "复制文字"; }, 1500);
        } catch (error) {
            const textarea = document.createElement("textarea");
            textarea.value = text;
            document.body.appendChild(textarea);
            textarea.select();
            const ok = document.execCommand("copy");
            textarea.remove();
            if (!ok) showError("复制失败，请检查浏览器剪贴板权限");
        }
    }

    els.startBtn.addEventListener("click", startTask);
    els.stopBtn.addEventListener("click", stopTask);
    els.copyBtn.addEventListener("click", copyText);
    els.roomUrl.addEventListener("keydown", (event) => {
        if (event.key === "Enter" && !els.startBtn.disabled) startTask();
    });
    window.addEventListener("beforeunload", closeEventSource);
    setStatus("idle");
    loadEngineInfo();
})();
