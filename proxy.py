"""
Command Code (commandcode.ai) Go-plan reverse proxy
===================================================
The $1/mo Go plan has no official API: /provider/v1/* returns
"upgrade_required" on Go. But the cmd CLI itself talks to
POST https://api.commandcode.ai/alpha/generate on every turn, and that
endpoint is NOT plan-gated. This proxy speaks that envelope:

  OpenAI client  ->  POST /v1/chat/completions (OpenAI shape)
                 ->  translated to Command Code envelope, stream forced on
                 ->  NDJSON response parsed, re-emitted as OpenAI SSE/JSON

Browser ->  http://HOST:PORT/dashboard   live usage dashboard (SQLite-backed)

Run (local):
  set CMD_CODE_TOKEN=user_xxxx
  python command_code_proxy.py
Run (VPS):
  CMD_CODE_TOKEN=user_... CMD_CODE_KEY=pick-a-secret CMD_CODE_HOST=0.0.0.0 \
  CMD_CODE_PORT=18787 python3 command_code_proxy.py
Env:
  CMD_CODE_TOKEN     your user_... API key from commandcode.ai (server-side secret)
  CMD_CODE_KEY       gateway key clients must send as Bearer (SET ON VPS)
  CMD_CODE_HOST      listen host (default 127.0.0.1; 0.0.0.0 on VPS)
  CMD_CODE_PORT      listen port (default 18787)
  CMD_CODE_VERSION   x-command-code-version header (default 1.96.2)
  CMD_CODE_UPSTREAM  default https://api.commandcode.ai
  CMD_CODE_DB        sqlite path (default cc_proxy_usage.db next to script)
  CMD_CODE_CURL      curl binary (default auto)
  HTTPS_PROXY        egress proxy if needed

  CMD_CODE_KEY    gateway key clients must send as Bearer (SET THIS ON A VPS)
  CMD_CODE_HOST   listen host (default 127.0.0.1; use 0.0.0.0 on a VPS)
  CMD_CODE_DB     sqlite path (default cc_proxy_usage.db next to script)
  CMD_CODE_PROJECT_SLUG  x-project-slug header (default cc-proxy)
  CMD_CODE_DEFAULT_MODEL model when client sends none (default z-ai/glm-5.3-flash)
  CMD_CODE_UPSTREAM_RETRY_MAX    transparent pre-first-byte retries (default 2)
  CMD_CODE_MAX_INFLIGHT          global concurrency cap (default 4; 0=off)

Notes:
  - Upstream rejects stream:false, so the proxy always streams upstream and
    buffers for non-stream clients.
  - /alpha/generate is undocumented; protocol reverse-engineered from the CLI
    (safzanpirani/pi-commandcode-provider, nasrulhadi/proxy-commandcode,
    MAXeaglet/commandcode-proxy). ToS risk is on you; personal Go traffic only.

Privacy / data flow (what leaves your machine):
  - To the upstream: the translated chat envelope (your prompt text -
    unavoidable) plus headers. The device context is a DETERMINISTIC FAKE
    (stable fake project dir / git shape per key, burner-device style):
    realistic traffic shape without ever sending your real paths, hostname,
    device info, client IP or client headers.
  - Session id = UUID5(SHA-256(upstream key), 12h bucket + deterministic
    jitter). Never derived from message content; stable like the CLI's own
    long-lived session, unlinkable across buckets.
  - Local SQLite stores: model name, token counts, cost, latency, status,
    REDACTED error text. NO message bodies, NO keys. DB chmod 600.
  - stderr logs are credential-redacted (user_*/sk-* masked); request bodies
    are never logged; per-request temp files are unlinked after each call.
  - The upstream key lives only in the env var (or passes straight through
    from the client) and is never written to disk or logs.

Anti-ban measures (traffic shaped like the official CLI):
  - protocol version pinned to the implemented wire shape (1.96.2, the minimum
    upstream accepts since 2026-12; the 1.88.5 envelope still works with it).
    Do not blindly bump to npm latest — old dialect claiming new version is
    worse; bump only after re-testing
  - stable per-key session, x-project-slug header, empty-system space
    placeholder (prevents upstream injecting its ~7.5K-token default prompt)
  - in-flight concurrency cap; bounded transparent retry (2 tries, 400ms
    backoff) ONLY before the first upstream byte; 503 + Retry-After to
    clients when saturated; semantic upstream errors are never retried.
  - keep request frequency human-like; personal-use tool, not a farm.
"""
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UPSTREAM = os.environ.get("CMD_CODE_UPSTREAM", "https://api.commandcode.ai")
TOKEN = os.environ.get("CMD_CODE_TOKEN", "").strip()
PROXY_KEY = os.environ.get("CMD_CODE_KEY", "").strip()
# Protocol version (MAXeaglet/commandcode-proxy discipline): report the version
# whose wire SHAPE we implement, self-consistent. Do NOT blindly track npm latest -
# claiming a new version with an old dialect is more suspicious than an old version.
# Bump only after re-aligning the envelope from the CLI bundle.
# 2026-12: upstream rejects anything below 1.96.0 with 403 upgrade_required;
# 1.96.2 (current npm latest) works with the existing envelope, verified on
# deepseek/deepseek-v4.1-flash and z-ai/glm-5.3-flash.
VERSION = os.environ.get("CMD_CODE_VERSION", "1.96.2")
PROJECT_SLUG = os.environ.get("CMD_CODE_PROJECT_SLUG", "opt-cc-go-proxy-work")
# model used when the client does not specify one (Go-plan default)
DEFAULT_MODEL = os.environ.get("CMD_CODE_DEFAULT_MODEL", "z-ai/glm-5.3-flash")
HOST = os.environ.get("CMD_CODE_HOST", "127.0.0.1")
PORT = int(os.environ.get("CMD_CODE_PORT", "18787"))
DB_PATH = os.environ.get("CMD_CODE_DB") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "cc_proxy_usage.db")
CURL = os.environ.get("CMD_CODE_CURL") or (
    shutil.which("curl.exe") or shutil.which("curl") or "curl")

APP_VERSION = "0.4.0"          # keep in sync with the latest GitHub Release tag

# common shorthand -> canonical model ids (Go plan). Keeps clients that
# send bare names like "glm-5.3-flash" from 404-ing upstream.
MODEL_ALIASES = {
    "glm-5.3-flash": "z-ai/glm-5.3-flash",
    "glm-5.3": "zai-org/GLM-5.3",
    "glm-5.2": "zai-org/GLM-5.2",
    "kimi-k3": "moonshotai/Kimi-K3",
    "kimi-k2.7-code": "moonshotai/Kimi-K2.7-Code",
    "deepseek-v4-pro": "deepseek/deepseek-v4-pro",
    "deepseek-v4.1-flash": "deepseek/deepseek-v4.1-flash",
    "deepseek-v4-flash": "deepseek/deepseek-v4-flash",
    "minimax-m3": "MiniMaxAI/MiniMax-M3",
    "qwen3.8-max": "Qwen/Qwen3.8-Max",
    "qwen3.8-flash": "Qwen/Qwen3.8-Flash",
    "longcat-2.0": "meituan/LongCat-2.0",
}


def canonical_model(name):
    return MODEL_ALIASES.get(name, name)
_REPO = "Nice9z/commandcode-go-proxy"
_latest_cache = {"v": None, "ts": 0.0}


def latest_github_version():
    """Latest release tag from the GitHub API, cached 1h; None on any failure."""
    if time.time() - _latest_cache["ts"] < 3600:
        return _latest_cache["v"]
    v = None
    try:
        r = subprocess.run(
            [CURL, "-sS", "--max-time", "10",
             "https://api.github.com/repos/%s/releases/latest" % _REPO],
            capture_output=True, timeout=15)
        d = json.loads(r.stdout.decode("utf-8", "replace") or "{}")
        tag = (d.get("tag_name") or "").lstrip("v")
        if tag:
            v = tag
    except Exception:  # noqa: BLE001 - offline / rate-limited: just skip
        v = None
    _latest_cache["v"] = v
    _latest_cache["ts"] = time.time()
    return v
# anti-ban knobs: bounded transparent retry before first byte, concurrency cap,
# stable per-key session rotating on a 12h window (+deterministic jitter)
UPSTREAM_RETRY_MAX = int(os.environ.get("CMD_CODE_UPSTREAM_RETRY_MAX", "2"))
UPSTREAM_RETRY_BASE_MS = int(os.environ.get("CMD_CODE_UPSTREAM_RETRY_BASE_MS", "400"))
MAX_INFLIGHT = int(os.environ.get("CMD_CODE_MAX_INFLIGHT", "4"))
SESSION_TTL_S = 12 * 3600

# upstream transport:
#   http = hand-built envelope + curl  (original path)
#   cli  = drive the official command-code CLI in headless mode.
#          Every byte upstream is produced by the real CLI binary: native TLS
#          fingerprint, HTTP/2, headers, envelope, session lifecycle, version.
TRANSPORT = os.environ.get("CMD_CODE_TRANSPORT", "http").strip().lower()
CLI_BIN = os.environ.get("CMD_CODE_CLI_BIN", "command-code")
CLI_WORKDIR = os.environ.get("CMD_CODE_CLI_WORKDIR", ".")
CLI_MAX_TURNS = int(os.environ.get("CMD_CODE_CLI_MAX_TURNS", "1"))
CLI_SHARE = float(os.environ.get("CMD_CODE_CLI_SHARE", "0.15"))
CLI_DAILY_TOKENS = int(os.environ.get("CMD_CODE_CLI_DAILY_TOKENS", "300000"))
_cli_spend = {"day": "", "tok": 0, "ts": 0.0}
ROUTE = {"used": "http"}

if TRANSPORT in ("cli", "auto") and "CMD_CODE_MAX_INFLIGHT" not in os.environ:
    MAX_INFLIGHT = 4
# cli slots: each run is a node process (~200 MB), so this stays small and
# never blocks http requests - they have their own counter
CLI_MAX_INFLIGHT = int(os.environ.get("CMD_CODE_CLI_MAX_INFLIGHT", "1"))

HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
       "te", "trailers", "transfer-encoding", "upgrade", "host",
       "content-length", "accept-encoding", "authorization"}

MODELS = [
    # default (Go-plan daily driver)
    "z-ai/glm-5.3-flash",
    # free
    "poolside/laguna-s-2.1-free", "inclusionai/ling-3.0-flash-sante:free",
    "inclusionai/ling-3.1-flash:free",
    # open-weight, Go plan and above
    "deepseek/deepseek-v4-pro", "deepseek/deepseek-v4-flash",
    "deepseek/deepseek-v4-flash-fast", "deepseek/deepseek-v4-flash-vision-exp",
    "deepseek/deepseek-v4.1-flash",
    "moonshotai/Kimi-K3", "moonshotai/Kimi-K2.7-Code",
    "moonshotai/Kimi-K2.7-Code-Highspeed", "moonshotai/Kimi-K2.6",
    "moonshotai/Kimi-K2.5",
    "zai-org/GLM-5.3", "zai-org/GLM-5.2",
    "zai-org/GLM-5.2-Fast", "zai-org/GLM-5.1", "zai-org/GLM-5",
    "MiniMaxAI/MiniMax-M3", "MiniMaxAI/MiniMax-M2.7", "MiniMaxAI/MiniMax-M2.5",
    "xiaomi/mimo-v2.5-pro", "xiaomi/mimo-v2.5",
    "Qwen/Qwen3.8-Max-0902", "Qwen/Qwen3.8-Max", "Qwen/Qwen3.8-Flash",
    "Qwen/Qwen3.8-27B", "Qwen/Qwen3.7-Max", "Qwen/Qwen3.7-Plus",
    "Qwen/Qwen3.7-Flash", "Qwen/Qwen3.6-Max-Preview", "Qwen/Qwen3.6-Plus",
    "stepfun/Step-3.7-Flash", "stepfun/Step-3.5-Flash",
    "tencent/hy4-preview", "tencent/hy3-paid",
    "nvidia/nemotron-3-ultra-550b-a55b",
    "thinkingmachines/inkling", "thinkingmachines/inkling-small",
    "meituan/LongCat-2.0",
    # premium on Go
    "gpt-5.6-luna", "xai/grok-4.5",
    "meta/muse-spark-1.2-contributor", "meta/muse-spark-1.3-contributor",
]


def _redact(s):
    """Mask credential-shaped strings before they reach logs or the DB."""
    s = re.sub(r"user_[A-Za-z0-9_\-]{4,}", "user_***", s)
    s = re.sub(r"sk-[A-Za-z0-9_\-]{8,}", "sk-***", s)
    return s


def log(*a):
    sys.stderr.write("[cc-proxy] " + _redact(" ".join(str(x) for x in a)) + "\n")
    sys.stderr.flush()


# ---------------------------------------------------------------- translation
def _text_of(content):
    """OpenAI content (str | list) -> plain text."""
    if isinstance(content, str):
        return content
    out = []
    for part in content or []:
        if isinstance(part, str):
            out.append(part)
        elif part.get("type") == "text":
            out.append(part.get("text", ""))
    return "\n".join(out)


def _user_parts(content):
    """OpenAI user content -> Vercel AI SDK content blocks."""
    if isinstance(content, str):
        return [{"type": "text", "text": content}]
    parts = []
    for part in content or []:
        t = part.get("type")
        if t == "text":
            parts.append({"type": "text", "text": part.get("text", "")})
        elif t == "image_url":
            url = (part.get("image_url") or {}).get("url", "")
            if url.startswith("data:"):
                head, _, b64 = url.partition(",")
                media = head[5:].split(";")[0] or "image/png"
                parts.append({"type": "image", "image": url, "mediaType": media})
            else:
                parts.append({"type": "text", "text": "[image: %s]" % url})
    return parts or [{"type": "text", "text": ""}]


def _keyhash16(auth_header):
    return hashlib.sha256((auth_header or "").encode()).hexdigest()[:16]


_FP_USERS = ["dev", "alex", "chen", "marcus", "wei", "dmitri"]
_FP_SLUGS = ["app", "api-server", "web-client", "cli-tools", "billing-worker"]
_FP_BRANCHES = ["main", "master", "develop", "feat/api-v2"]
_FP_COMMITS = ["chore: bump deps", "fix: handle empty response",
               "feat: add retry helper", "refactor: split client module",
               "test: cover edge cases"]


def _device_profile(auth_header):
    """Deterministic fake project context, stable per upstream key.

    A real CLI sends a populated config envelope (project dir, git state).
    Sending empty fields forever is itself an outlier signal, and sending the
    REAL machine is a privacy leak - so we fabricate one consistent "normal
    Windows dev machine" per key: same account always sees the same device,
    nothing about the actual host ever leaves the machine."""
    kh = _keyhash16(auth_header)

    def pick(field, items):
        h = hashlib.sha256(("%s\0%s" % (kh, field)).encode()).hexdigest()
        return items[int(h[:8], 16) % len(items)]

    user = pick("user", _FP_USERS)
    slug = pick("slug", _FP_SLUGS)
    branch = pick("branch", _FP_BRANCHES)
    return {
        "workingDir": "C:\\Users\\%s\\projects\\%s" % (user, slug),
        "isGitRepo": True,
        "currentBranch": branch,
        "mainBranch": "main",
        "gitStatus": "Working tree clean",
        "structure": ["src", "package.json", "tsconfig.json", "README.md"],
        "recentCommits": ["4f2a1c9 " + pick("commit", _FP_COMMITS)],
    }


def _session_for(auth_header):
    """Stable session id per upstream key, rotating every 12h (+jitter).
    Mirrors the official CLI (one device = one long-lived session); deriving
    from the key - never from message content - keeps conversations unlinkable
    across sessions and survives restarts."""
    keyhash = _keyhash16(auth_header)
    jitter = int(hashlib.sha256(("jitter:" + keyhash).encode()).hexdigest()[:8], 16) % 3600
    bucket = int((time.time() + jitter) // SESSION_TTL_S)
    return str(uuid.uuid5(uuid.NAMESPACE_URL,
                          "cc-go-gateway:%s:%d" % (keyhash, bucket)))


def translate_body(openai_body, auth_header=""):
    """OpenAI chat body -> envelope (device context faked from the key)."""
    system_parts, msgs, tool_names = [], [], {}
    pending_tool_results = []

    def flush_tools():
        nonlocal pending_tool_results
        if pending_tool_results:
            msgs.append({"role": "tool", "content": pending_tool_results})
            pending_tool_results = []

    for m in openai_body.get("messages") or []:
        role = m.get("role")
        if role in ("system", "developer"):
            system_parts.append(_text_of(m.get("content")))
        elif role == "user":
            flush_tools()
            msgs.append({"role": "user", "content": _user_parts(m.get("content"))})
        elif role == "assistant":
            flush_tools()
            blocks = []
            txt = _text_of(m.get("content"))
            if txt:
                blocks.append({"type": "text", "text": txt})
            for tc in m.get("tool_calls") or []:
                fn = tc.get("function") or {}
                try:
                    args = json.loads(fn.get("arguments") or "{}")
                except ValueError:
                    args = {}
                cid = tc.get("id") or ("call_" + uuid.uuid4().hex[:12])
                tool_names[cid] = fn.get("name", "")
                blocks.append({"type": "tool-call", "toolCallId": cid,
                               "toolName": fn.get("name", ""), "input": args})
            msgs.append({"role": "assistant", "content": blocks})
        elif role == "tool":
            value = _text_of(m.get("content"))
            cid = m.get("tool_call_id") or ""
            pending_tool_results.append({
                "type": "tool-result", "toolCallId": cid,
                "toolName": tool_names.get(cid, ""),
                "output": {"type": "text", "value": value},
            })
    flush_tools()

    tools = []
    for t in openai_body.get("tools") or []:
        fn = t.get("function") if t.get("type") == "function" else t
        if fn and fn.get("name"):
            tools.append({"name": fn["name"],
                          "description": fn.get("description", ""),
                          "input_schema": fn.get("parameters")
                          or fn.get("input_schema") or {"type": "object"}})

    # empty system -> single space placeholder: upstream otherwise injects its
    # own ~7.5K-token default prompt (MAXeaglet/commandcode-proxy issue #17)
    _sys = "\n\n".join(p for p in system_parts if p) or " "
    params = {"model": openai_body.get("model", ""),
              # CLI 1.88.5+ (still valid on 1.96.2) sends system as typed parts with an ephemeral cache
              # breakpoint, not a bare string
              "system": [{"type": "text", "text": _sys,
                          "cache_control": {"type": "ephemeral"}}],
              "messages": msgs, "tools": tools,
              "max_tokens": openai_body.get("max_completion_tokens")
              or openai_body.get("max_tokens") or 64000,
              "stream": True}
    if openai_body.get("temperature") is not None:
        params["temperature"] = openai_body["temperature"]
    if openai_body.get("top_p") is not None:
        params["top_p"] = openai_body["top_p"]

    profile = _device_profile(auth_header)
    envelope = {
        "config": {**profile, "date": time.strftime("%Y-%m-%d"),
                   "environment": "windows"},
        "memory": None, "taste": None, "skills": None,
        "permissionMode": "standard",
        "threadId": _session_for(auth_header),
        "params": params,
    }
    return envelope


# ------------------------------------------------------------------- upstream

def _env_proxy_args():
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    return ["-x", proxy] if proxy else []


class UpstreamBusy(Exception):
    pass


INFLIGHT = {"n": 0}          # http (curl) slots
CLI_INFLIGHT = {"n": 0}      # cli (node process) slots - separate, smaller
_INFLIGHT_LOCK = threading.Lock()


def upstream_generate(envelope, session, auth_header):
    """POST /alpha/generate via curl subprocess (curl's TLS fingerprint passes
    the gateway's Cloudflare bot check; python-urllib gets 403 error 1010).
    Returns (proc, req_tmp_path, err_tmp_path); NDJSON body on stdout.
    Raises UpstreamBusy when the global in-flight cap is reached."""
    # wait briefly for a slot instead of failing the client outright: a burst of
    # 2-3 requests from one client is normal, a 503 is not
    deadline = time.monotonic() + 5.0
    while True:
        with _INFLIGHT_LOCK:
            if MAX_INFLIGHT <= 0 or INFLIGHT["n"] < MAX_INFLIGHT:
                INFLIGHT["n"] += 1
                break
        if time.monotonic() >= deadline:
            raise UpstreamBusy("in-flight limit reached (%d)" % MAX_INFLIGHT)
        time.sleep(0.1)
    url = UPSTREAM + "/alpha/generate"
    fd, reqpath = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "wb") as f:
        f.write(json.dumps(envelope).encode())
    errfd, errpath = tempfile.mkstemp(suffix=".err")
    os.close(errfd)
    errfh = open(errpath, "wb")
    cmd = [CURL, "-sS", "-N", "--no-buffer", "-X", "POST", url,
           "-H", "Content-Type: application/json",
           "-H", "Authorization: " + auth_header,
           "-H", "x-cli-environment: production",
           "-H", "x-command-code-version: " + VERSION,
           "-H", "x-project-slug: " + PROJECT_SLUG,
           "-H", "x-session-id: " + session,
           "-H", "x-taste-learning: true",
           "-A", "cli",
           "-H", "traceparent: 00-" + uuid.uuid4().hex + "-" + uuid.uuid4().hex[:16] + "-01",
           "--data-binary", "@" + reqpath,
           "-o", "-",  # body -> stdout (we stream from the pipe)
           "--max-time", "600"] + _env_proxy_args()
    log("upstream ->", session[:8], "model=" + envelope["params"]["model"])
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=errfh)
    errfh.close()
    return proc, reqpath, errpath


def ndjson_lines(proc):
    """Unbounded NDJSON reader over the curl stdout pipe."""
    buf = b""
    while True:
        # read1(): return whatever is on the pipe now. read(65536) on a BufferedReader
        # blocks until 64KB or EOF, which buffered the whole upstream answer and made
        # streaming clients see everything at once at the end.
        chunk = proc.stdout.read1(65536)
        if not chunk:
            break
        buf += chunk
        while b"\n" in buf:
            line, _, buf = buf.partition(b"\n")
            line = line.strip()
            if line:
                yield line
    if buf.strip():
        yield buf.strip()


class UpstreamError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


def _status_from_error(err):
    s = json.dumps(err).lower()
    if "unauthorized" in s or ("invalid" in s and "token" in s) or "authorization" in s:
        return 401
    if "upgrade_required" in s or "api access" in s or "plan" in s:
        return 403
    if "usage" in s or "credit" in s or "quota" in s or "limit" in s:
        return 402
    if "bad_request" in s or "validation" in s or "expected" in s:
        return 400
    return 502


def _cli_prompt(messages):
    """Flatten an OpenAI message list into one CLI prompt (headless is one-shot)."""
    parts = []
    for m in messages or []:
        role = (m.get("role") or "user").strip()
        text = _text_of(m.get("content"))
        if not text:
            continue
        if role == "system":
            parts.append("System instructions: " + text)
        elif role == "assistant":
            parts.append("Assistant (previous turn): " + text)
        elif role == "tool":
            parts.append("Tool result: " + text)
        else:
            parts.append("User: " + text)
    parts.append("Reply as the assistant to the last user message above. "
                 "Answer directly, no preamble.")
    return "\n\n".join(parts)


def cli_generate(model, prompt, token):
    """Run the official CLI in headless JSON mode; return (proc, sample_path)."""
    with _INFLIGHT_LOCK:
        if CLI_MAX_INFLIGHT > 0 and CLI_INFLIGHT["n"] >= CLI_MAX_INFLIGHT:
            raise UpstreamBusy("cli slot busy (%d)" % CLI_MAX_INFLIGHT)
        CLI_INFLIGHT["n"] += 1
    fd, sample_path = tempfile.mkstemp(suffix=".txt")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(prompt)
    env = dict(os.environ)
    env["COMMAND_CODE_API_KEY"] = token
    env["COMMANDCODE_SKIP_UPDATES"] = "1"
    env.pop("CMD_CODE_TRANSPORT", None)
    cmd = [CLI_BIN, "-p", prompt,
           "--output-format", "json",
           "--model", model,
           "--max-turns", str(CLI_MAX_TURNS),
           "--skip-onboarding", "--no-auto-update", "--no-session"]
    log("upstream(cli) ->", CLI_BIN, "model=" + model)
    try:
        # binary pipes: ndjson_lines() consumes bytes
        proc = subprocess.Popen(cmd, cwd=CLI_WORKDIR, env=env,
                                stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
    except OSError:
        with _INFLIGHT_LOCK:
            CLI_INFLIGHT["n"] = max(0, CLI_INFLIGHT["n"] - 1)
        try:
            os.unlink(sample_path)
        except OSError:
            pass
        raise
    return proc, sample_path


def _cli_error_status(err):
    s = json.dumps(err).lower() if not isinstance(err, str) else err.lower()
    for code in (401, 402, 403, 429, 400, 404):
        if str(code) in s:
            return code
    if "auth" in s:
        return 401
    return 502


def run_generate_cli(openai_body, auth_header, token=None):
    """Same event contract as run_generate(), but the upstream is the real CLI."""
    model = canonical_model(openai_body.get("model"))
    if token is None:
        if (auth_header or "").lower().startswith("bearer user_"):
            token = auth_header.split(" ", 1)[1].strip()
        else:
            token = os.environ.get("CMD_CODE_TOKEN", "").strip()
    if not token:
        raise UpstreamError(401, "server token not set (CMD_CODE_TOKEN)")
    prompt = _cli_prompt(openai_body.get("messages") or [])
    proc, sample_path = cli_generate(model, prompt, token)
    sent_any = False
    usage, final_text, finish = None, "", "stop"
    try:
        for line in ndjson_lines(proc):
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            t = ev.get("type")
            if t == "result":
                sub = ev.get("subtype")
                u = ev.get("usage") or {}
                usage = {"inputTokens": u.get("inputTokens"),
                         "outputTokens": u.get("outputTokens"),
                         "cachedInputTokens": u.get("cacheReadTokens"),
                         "reasoningTokens": u.get("reasoningTokens")}
                if sub != "success":
                    raise UpstreamError(_cli_error_status(ev.get("error") or ev),
                                        json.dumps(ev)[:500])
                final_text = ev.get("finalText") or ""
                break
            if t != "event":
                continue
            e = ev.get("event") or {}
            et = e.get("type") or ""
            if "error" in et:
                err = e.get("error") or e
                raise UpstreamError(_cli_error_status(err), json.dumps(err)[:500])
            if et == "run_end":
                r = e.get("result") or {}
                if r.get("finalText"):
                    final_text = r["finalText"]
                u = r.get("usage") or {}
                usage = {"inputTokens": u.get("inputTokens"),
                         "outputTokens": u.get("outputTokens"),
                         "cachedInputTokens": u.get("cacheReadTokens"),
                         "reasoningTokens": u.get("reasoningTokens")}
                continue
            text = e.get("delta") if isinstance(e.get("delta"), str) else None
            if text is None and isinstance(e.get("text"), str) and "delta" in et:
                text = e["text"]
            if not text:
                continue
            if "reasoning" in et or "thinking" in et:
                sent_any = True
                yield ("reasoning", text)
            elif "text" in et or "content" in et or "message" in et:
                sent_any = True
                yield ("text", text)
        proc.wait(timeout=30)
        if not sent_any and final_text:
            yield ("text", final_text)
            sent_any = True
        err_txt = ""
        if proc.returncode not in (0, 8):
            try:
                err_txt = (proc.stderr.read() or b"").decode(errors="replace")[:300]
            except OSError:
                err_txt = ""
        yield ("done", {"toolcalls": {}, "usage": usage,
                        "finish": finish,
                        "cost": None, "error": err_txt or None})
    finally:
        try:
            if proc.poll() is None:
                proc.kill()
        except OSError:
            pass
        try:
            os.unlink(sample_path)
        except OSError:
            pass
        with _INFLIGHT_LOCK:
            CLI_INFLIGHT["n"] = max(0, CLI_INFLIGHT["n"] - 1)


def run_generate(openai_body, auth_header):
    """Yield ('text'|'reasoning', s) | ('tool_start', {..}) | ('done', {..})"""
    envelope = translate_body(openai_body, auth_header)
    usage, finish, cost = None, None, None
    toolcalls, tindex = {}, -1
    session = _session_for(auth_header)
    proc = reqpath = errpath = None
    # bounded transparent retry: upstream flaps (CF hiccup, reset before any
    # byte) are absorbed here so the client never resends a huge context.
    # NEVER retries once output has been yielded (semantics already committed),
    # and never retries upstream *semantic* errors (401/402/403/429/400).
    for attempt in range(UPSTREAM_RETRY_MAX + 1):
        try:
            proc, reqpath, errpath = upstream_generate(
                envelope, _session_for(auth_header), auth_header)
            break
        except UpstreamBusy:
            raise
        except OSError:
            if attempt >= UPSTREAM_RETRY_MAX:
                raise
            time.sleep(UPSTREAM_RETRY_BASE_MS / 1000.0 * (attempt + 1))
    try:
        # resolve the FIRST event before yielding anything: pre-stream upstream
        # errors (401/402/403/400) must raise before the client gets a 200,
        # otherwise the error would be injected into an open chunked stream
        # (downstream: illegal chunk header).
        _lines = ndjson_lines(proc)
        _started = False
        for _line in _lines:
            try:
                _ev = json.loads(_line)
            except ValueError:
                continue
            _t = _ev.get("type")
            if _t == "error" or ("error" in _ev and not _t):
                _err = _ev.get("error") or _ev
                raise UpstreamError(_status_from_error(_err),
                                    json.dumps(_err)[:500])
            _started = True
            break
        if not _started:
            proc.wait(timeout=10)
            _stderr_txt = ""
            try:
                with open(errpath, "r", encoding="utf-8", errors="replace") as f:
                    _stderr_txt = f.read()[:300]
            except OSError:
                pass
            raise UpstreamError(502,
                                "upstream ended without any data" +
                                ("; curl: " + _stderr_txt if _stderr_txt else ""))
    except UpstreamError:
        try:
            if proc is not None and proc.poll() is None:
                proc.kill()
        except OSError:
            pass
        for _pth in (reqpath, errpath):
            if _pth:
                try:
                    os.unlink(_pth)
                except OSError:
                    pass
        with _INFLIGHT_LOCK:
            INFLIGHT["n"] = max(0, INFLIGHT["n"] - 1)
        raise
    try:
        for line in _lines:
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            t = ev.get("type")
            if t == "error" or ("error" in ev and not t):
                err = ev.get("error") or ev
                raise UpstreamError(_status_from_error(err),
                                    json.dumps(err)[:500])
            elif t == "text-delta":
                yield ("text", ev.get("text", ""))
            elif t == "reasoning-delta":
                yield ("reasoning", ev.get("text", ""))
            elif t in ("tool-input-start", "tool-call"):
                cid = ev.get("id") or ev.get("toolCallId")
                if cid and cid not in toolcalls:
                    tindex += 1
                    toolcalls[cid] = {"index": tindex, "id": cid,
                                      "name": ev.get("toolName", ""), "args": ""}
                    yield ("tool_start", {"index": tindex, "id": cid,
                                          "name": ev.get("toolName", "")})
                if t == "tool-call" and ev.get("input") is not None:
                    tc = toolcalls.get(cid)
                    if tc:
                        tc["args"] = json.dumps(ev["input"])
            elif t == "tool-input-delta":
                tc = toolcalls.get(ev.get("id"))
                if tc:
                    tc["args"] += ev.get("delta", "")
            elif t in ("finish-step", "finish"):
                if ev.get("usage"):
                    usage = ev["usage"]
                if ev.get("totalUsage"):
                    usage = ev["totalUsage"]
                if ev.get("finishReason"):
                    finish = ev["finishReason"]
                gw = (ev.get("providerMetadata") or {}).get("gateway") or {}
                if gw.get("cost"):
                    try:
                        cost = float(gw["cost"])
                    except (TypeError, ValueError):
                        cost = None
        # EOF without finish event
        if finish is None and usage is None and not toolcalls:
            proc.wait(timeout=10)
            stderr_txt = ""
            try:
                with open(errpath, "r", encoding="utf-8", errors="replace") as f:
                    stderr_txt = f.read()[:300]
            except OSError:
                pass
            raise UpstreamError(502,
                                "upstream ended without finish event" +
                                ("; curl: " + stderr_txt if stderr_txt else ""))
    finally:
        try:
            if proc is not None and proc.poll() is None:
                proc.kill()
        except OSError:
            pass
        for pth in (reqpath, errpath):
            if pth:
                try:
                    os.unlink(pth)
                except OSError:
                    pass
        with _INFLIGHT_LOCK:
            INFLIGHT["n"] = max(0, INFLIGHT["n"] - 1)
    yield ("done", {"usage": usage, "finish": finish or "stop",
                    "toolcalls": toolcalls, "cost": cost, "session": session})


def openai_usage(u):
    if not u:
        return None
    inp = u.get("inputTokens", 0)
    cached = u.get("cachedInputTokens", 0)
    out = u.get("outputTokens", 0)
    d = {"prompt_tokens": inp, "completion_tokens": out,
         "total_tokens": u.get("totalTokens", inp + out)}
    if cached:
        d["prompt_tokens_details"] = {"cached_tokens": cached}
    return d


# ------------------------------------------------------------------- recorder
class Recorder:
    _lock = threading.Lock()

    def _conn(self):
        c = sqlite3.connect(DB_PATH, timeout=10)
        c.execute("""CREATE TABLE IF NOT EXISTS usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL, model TEXT, status INTEGER, stream INTEGER,
            input_tokens INTEGER, output_tokens INTEGER,
            cached_tokens INTEGER, reasoning_tokens INTEGER,
            cost_usd REAL, latency_ms INTEGER,
            finish TEXT, error TEXT, client TEXT, session TEXT,
            transport TEXT)""")
        # migrate pre-v0.3 databases
        for _ddl in ("ALTER TABLE usage ADD COLUMN transport TEXT",
                     "ALTER TABLE usage ADD COLUMN account TEXT"):
            try:
                c.execute(_ddl)
            except sqlite3.OperationalError:
                pass
        c.execute("CREATE INDEX IF NOT EXISTS ix_usage_ts ON usage(ts)")
        c.execute("CREATE INDEX IF NOT EXISTS ix_usage_model ON usage(model)")
        return c

    def record(self, **kw):
        cols = ("ts model status stream input_tokens output_tokens "
                "cached_tokens reasoning_tokens cost_usd latency_ms finish "
                "error client session transport account").split()
        vals = [kw.get(c) for c in cols]
        vals[cols.index("model")] = _redact(str(vals[cols.index("model")] or ""))
        vals[cols.index("error")] = _redact(vals[cols.index("error")]) if vals[cols.index("error")] else None
        try:
            with self._lock:
                c = self._conn()
                c.execute("INSERT INTO usage (%s) VALUES (%s)"
                          % (",".join(cols), ",".join("?" * len(cols))), vals)
                c.commit()
                c.close()
        except sqlite3.Error as e:
            # loud: a silent DB failure = empty dashboard with a "working" proxy
            log("!! RECORDER WRITE FAILED:", _redact(str(e)), "| db:", DB_PATH)

    @staticmethod
    def _since(rng):
        lt = time.localtime()
        if rng == "today":
            return time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday,
                                0, 0, 0, 0, 0, -1))
        if rng == "24h":
            return time.time() - 86400
        if rng == "7d":
            return time.time() - 7 * 86400
        if rng == "month":
            return time.mktime((lt.tm_year, lt.tm_mon, 1, 0, 0, 0, 0, 0, -1))
        if rng == "lastmonth":
            y, m = (lt.tm_year - 1, 12) if lt.tm_mon == 1 else (lt.tm_year, lt.tm_mon - 1)
            return time.mktime((y, m, 1, 0, 0, 0, 0, 0, -1))
        return 0

    def stats(self, rng="all"):
        since = self._since(rng)
        out = {"range": rng, "requests": 0, "success": 0, "errors": 0,
               "input_tokens": 0, "output_tokens": 0, "cached_tokens": 0,
               "reasoning_tokens": 0, "cost_usd": 0.0, "avg_latency_ms": 0,
               "cache_hit_rate": None,
               "models": []}
        try:
            with self._lock:
                c = self._conn()
                r = c.execute(
                    "SELECT COUNT(*), SUM(status<400), SUM(status>=400), "
                    "SUM(COALESCE(input_tokens,0)), "
                    "SUM(COALESCE(output_tokens,0)), "
                    "SUM(COALESCE(cached_tokens,0)), "
                    "SUM(COALESCE(reasoning_tokens,0)), "
                    "SUM(COALESCE(cost_usd,0)), AVG(latency_ms) "
                    "FROM usage WHERE ts>=?", (since,)).fetchone()
                rows = c.execute(
                    "SELECT model, COUNT(*), SUM(status<400), SUM(status>=400),"
                    " SUM(COALESCE(input_tokens,0)),"
                    " SUM(COALESCE(output_tokens,0)),"
                    " SUM(COALESCE(cached_tokens,0)),"
                    " SUM(COALESCE(reasoning_tokens,0)),"
                    " SUM(COALESCE(cost_usd,0))"
                    " FROM usage WHERE ts>=? GROUP BY model"
                    " ORDER BY COUNT(*) DESC", (since,)).fetchall()
                c.close()
            if r and r[0]:
                out.update({"requests": r[0], "success": r[1] or 0,
                            "errors": r[2] or 0, "input_tokens": r[3] or 0,
                            "output_tokens": r[4] or 0,
                            "cached_tokens": r[5] or 0,
                            "reasoning_tokens": r[6] or 0,
                            "cost_usd": round(r[7] or 0.0, 6),
                            "avg_latency_ms": int(r[8] or 0)})
                if r[3]:
                    out["cache_hit_rate"] = round(100.0 * (r[5] or 0) / r[3], 1)
            out["models"] = [
                {"model": m or "?", "requests": n, "success": s or 0,
                 "errors": e or 0, "input": i or 0, "output": o or 0,
                 "cached": ca or 0, "reasoning": re_ or 0,
                 "cost_usd": round(co or 0.0, 6),
                 "cache_hit_rate": round(100.0 * (ca or 0) / i, 1) if i else None}
                for (m, n, s, e, i, o, ca, re_, co) in rows]
        except sqlite3.Error as e:
            out["error"] = str(e)
        return out

    def recent(self, limit=50):
        try:
            with self._lock:
                c = self._conn()
                rows = c.execute(
                    "SELECT ts, model, status, stream, input_tokens, "
                    "output_tokens, cached_tokens, reasoning_tokens, "
                    "cost_usd, latency_ms, finish, error, client, transport, account "
                    "FROM usage ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
                c.close()
            return [{"ts": r[0], "model": r[1], "status": r[2],
                     "transport": r[13], "account": r[14],
                     "stream": bool(r[3]), "input": r[4] or 0,
                     "output": r[5] or 0, "cached": r[6] or 0,
                     "reasoning": r[7] or 0,
                     "cost_usd": round(r[8], 6) if r[8] is not None else None,
                     "latency_ms": r[9], "finish": r[10],
                     "error": r[11], "client": r[12]} for r in rows]
        except sqlite3.Error as e:
            return [{"error": str(e)}]


REC = Recorder()


# =====================================================================
# Account pool + model/pricing catalog (v0.4.0)
# =====================================================================

MIN_MONTHLY_CREDITS = float(os.environ.get("CMD_CODE_MIN_MONTHLY_CREDITS", "0.5"))
POOL_ENABLED = os.environ.get("CMD_CODE_POOL", "1").strip().lower() not in ("0", "false", "no", "off")
POOL_FAILOVER_MAX = int(os.environ.get("CMD_CODE_POOL_FAILOVER_MAX", "2"))
QUOTA_TTL = int(os.environ.get("CMD_CODE_QUOTA_TTL", "300"))
CATALOG_TTL = int(os.environ.get("CMD_CODE_CATALOG_TTL", str(6 * 3600)))
CATALOG_MODELS_URL = os.environ.get(
    "CMD_CODE_CATALOG_MODELS_URL", "https://commandcode.ai/docs/plans/go")
CATALOG_LIMITS_URL = os.environ.get(
    "CMD_CODE_CATALOG_LIMITS_URL", "https://commandcode.ai/docs/resources/usage-limits")
CATALOG_PRICING_URL = os.environ.get(
    "CMD_CODE_CATALOG_PRICING_URL", "https://commandcode.ai/docs/resources/pricing-limits")
BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")


class NoAccountAvailable(Exception):
    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


def _db():
    c = sqlite3.connect(DB_PATH, timeout=15)
    c.row_factory = sqlite3.Row
    try:
        c.execute("PRAGMA busy_timeout=15000")
    except sqlite3.Error:
        pass
    return c


_POOL_INIT = {"done": False}
_POOL_INIT_LOCK = threading.Lock()


def init_pool_db():
    with _POOL_INIT_LOCK:
        if _POOL_INIT["done"]:
            return
        c = _db()
        c.executescript("""
        CREATE TABLE IF NOT EXISTS accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL DEFAULT '',
            email TEXT NOT NULL DEFAULT '',
            api_key TEXT NOT NULL UNIQUE,
            plan_id TEXT NOT NULL DEFAULT '',
            sub_status TEXT NOT NULL DEFAULT '',
            period_end REAL,
            monthly_credits REAL,
            five_hour_used REAL, five_hour_cap REAL, five_hour_reset REAL,
            weekly_used REAL, weekly_cap REAL, weekly_reset REAL,
            window_limited INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active',
            status_reason TEXT NOT NULL DEFAULT '',
            resume_at REAL,
            last_error TEXT,
            last_used_at REAL,
            quota_updated_at REAL,
            created_at REAL,
            sort_order INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS catalog_models (
            slug TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            context TEXT,
            intelligence REAL,
            input_usd REAL, output_usd REAL,
            cache_read_usd REAL, cache_write_usd REAL,
            caps TEXT, note TEXT, deal TEXT,
            free INTEGER NOT NULL DEFAULT 0,
            sort_order INTEGER NOT NULL DEFAULT 0,
            updated_at REAL
        );
        CREATE TABLE IF NOT EXISTS catalog_meta (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE IF NOT EXISTS catalog_sync (
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, ok INTEGER,
            error TEXT, models INTEGER);
        """)
        c.commit()
        c.close()
        _POOL_INIT["done"] = True


def _meta_get(c, key, default=None):
    r = c.execute("SELECT value FROM catalog_meta WHERE key=?", (key,)).fetchone()
    if not r:
        return default
    try:
        return json.loads(r[0])
    except (TypeError, ValueError):
        return r[0]


def _meta_set(c, key, val):
    c.execute("INSERT INTO catalog_meta(key,value) VALUES(?,?) "
              "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
              (key, json.dumps(val, ensure_ascii=False)))


# ------------------------- outbound helpers ---------------------------

def _json_from_curl(args, timeout):
    """Run curl with -w '\\n%{http_code}' and split body/status."""
    cmd = [CURL, "-sS", "-m", str(timeout), "-w", "\n%{http_code}"] + args
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 8)
    out = p.stdout or ""
    body, _, code = out.rpartition("\n")
    try:
        code_i = int((code or "0").strip() or 0)
    except ValueError:
        code_i = 0
    data = None
    if body.strip():
        try:
            data = json.loads(body)
        except ValueError:
            data = None
    return code_i, data, body, (p.stderr or "")


def _api_get_json(path, api_key, timeout=15):
    code, data, body, err = _json_from_curl([
        "-H", "Authorization: Bearer " + api_key,
        "-H", "x-cli-environment: production",
        "-H", "x-command-code-version: " + VERSION,
        "-A", "cli",
        UPSTREAM + path], timeout)
    if code != 200 or not isinstance(data, dict):
        msg = ""
        if isinstance(data, dict):
            e = data.get("error")
            msg = (e.get("message") if isinstance(e, dict) else str(e)) if e else ""
        raise RuntimeError("API %s -> HTTP %s %s" % (path, code, (msg or body or err)[:160]))
    return data


def _fetch_url_text(url, timeout=30):
    code, _, body, err = _json_from_curl(["-sSL", "-A", BROWSER_UA, url], timeout)
    if code != 200:
        raise RuntimeError("fetch %s -> HTTP %s %s" % (url, code, (err or "")[:120]))
    return body


# ------------------------- catalog parsing ----------------------------

from html.parser import HTMLParser


class _GoModelsParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows = []
        self._in_row = False
        self._in_cell = False
        self._cells = None
        self._buf = []
        self._href = ""
        self._notes = []
        self._caps = ""

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "tr" and a.get("data-slot") == "table-row":
            self._in_row = True
            self._cells = []
            self._href = ""
            self._notes = []
            self._caps = ""
            self._buf = []
        elif self._in_row and tag == "td":
            self._in_cell = True
            self._buf = []
        elif self._in_row and self._in_cell:
            if tag == "a":
                href = a.get("href") or ""
                if href.startswith("/models/"):
                    self._href = href[len("/models/"):]
            elif tag == "button":
                label = a.get("aria-label") or a.get("title") or ""
                if label.startswith("Capabilities:"):
                    self._caps = label.split(":", 1)[1].strip()
                elif "peak" in label.lower() and label not in self._notes:
                    self._notes.append(label)

    def handle_data(self, data):
        if self._in_cell:
            self._buf.append(data)

    def handle_endtag(self, tag):
        if tag == "td" and self._in_cell:
            self._cells.append("".join(self._buf).strip())
            self._in_cell = False
        elif tag == "tr" and self._in_row:
            self._in_row = False
            if self._cells and len(self._cells) >= 8:
                self.rows.append((self._href, list(self._cells),
                                  list(self._notes), self._caps))


def _price_num(txt):
    m = re.search(r"\$\s*([0-9]+(?:\.[0-9]+)?)", txt or "")
    return float(m.group(1)) if m else None


def _intel_num(txt):
    t = (txt or "").strip()
    if not t or t in ("—", "-", "–"):
        return None
    m = re.search(r"-?\d+(?:\.\d+)?", t)
    return float(m.group(0)) if m else None


def parse_go_models(html_text):
    p = _GoModelsParser()
    p.feed(html_text)
    out = []
    for href, cells, notes, caps in p.rows:
        raw_name = cells[0]
        free = False
        extra = ""
        if "Free" in raw_name:
            i = raw_name.find("Free")
            name = raw_name[:i].strip()
            extra = raw_name[i + 4:].strip()
            free = True
        else:
            name = raw_name
        for marker in ("Off-peak shown", "Peak "):
            if marker in name:
                name = name.split(marker)[0].strip()
        if not name or not href:
            continue
        note_bits = list(dict.fromkeys(notes))
        if extra:
            note_bits.insert(0, "Free " + extra)
        out.append({
            "slug": href,
            "name": name.strip(),
            "context": (cells[1].strip() or None),
            "intelligence": _intel_num(cells[2]),
            "input_usd": _price_num(cells[3]),
            "output_usd": _price_num(cells[4]),
            "cache_read_usd": _price_num(cells[5]),
            "cache_write_usd": _price_num(cells[6]),
            "caps": caps or None,
            "note": " | ".join(note_bits) or None,
            "free": 1 if free or href.endswith("-free") else 0,
        })
    return out


def _page_lines(html_text):
    s = re.sub(r"<script.*?</script>", "", html_text, flags=re.S)
    s = re.sub(r"<style.*?</style>", "", s, flags=re.S)
    t = re.sub(r"<[^>]+>", "\n", s)
    t = t.replace("&amp;", "&").replace("&nbsp;", " ").replace("&#x27;", "'")
    return [l.strip() for l in t.splitlines() if l.strip()]


def parse_plan_limits(html_text):
    lines = _page_lines(html_text)
    try:
        idx = lines.index("Limits by plan.")
    except ValueError:
        idx = 0
    for i in range(idx, min(len(lines) - 5, idx + 60)):
        if lines[i] == "Go" and "$" in lines[i + 1]:
            def money(x):
                m = re.search(r"([0-9]+(?:\.[0-9]+)?)", x or "")
                return float(m.group(1)) if m else None
            return {"name": "Go", "price_usd": money(lines[i + 1]),
                    "monthly_usd": money(lines[i + 2]),
                    "five_hour_usd": money(lines[i + 3]),
                    "weekly_usd": money(lines[i + 4])}
    raise RuntimeError("计费页未找到 Go 套餐行（页面可能改版）")


def parse_deals(html_text):
    lines = _page_lines(html_text)
    out = []
    i = 0
    while i < len(lines):
        if lines[i] == "DEAL":
            slug = lines[i + 1] if i + 1 < len(lines) else ""
            k = i + 2
            desc = []
            while k < len(lines) and lines[k] != "DEAL" and not lines[k].startswith("How it works") \
                    and not lines[k].startswith("See usage limits") and len(desc) < 4:
                desc.append(lines[k])
                k += 1
            out.append({"slug": slug, "desc": " ".join(desc)[:240]})
            i = k
        elif out and lines[i].startswith("How it works"):
            break
        else:
            i += 1
    return out


def _norm_slug(s):
    return (s or "").strip().lower().replace(".", "-").replace(":", "-")


def sync_catalog():
    """Scrape the official Go-plan pages, store models + rules. Never raises."""
    init_pool_db()
    now = time.time()
    c = _db()
    _meta_set(c, "catalog_last_attempt", now)
    c.commit()
    try:
        models = parse_go_models(_fetch_url_text(CATALOG_MODELS_URL))
        if len(models) < 5:
            raise RuntimeError("只解析到 %d 个模型，页面结构可能已变" % len(models))
        plan = parse_plan_limits(_fetch_url_text(CATALOG_LIMITS_URL))
        deals = parse_deals(_fetch_url_text(CATALOG_PRICING_URL))
        dmap = {}
        for d in deals:
            ns = _norm_slug(d["slug"])
            if ns:
                dmap[ns] = d["desc"]
        ut = time.time()
        for i, m in enumerate(models):
            deal = dmap.get(_norm_slug(m["slug"])) or dmap.get(_norm_slug(m["slug"] + "-free"))
            m["deal"] = deal
            if deal and ("free" in deal.lower()):
                m["free"] = 1
        c.execute("DELETE FROM catalog_models")
        for i, m in enumerate(models):
            c.execute("INSERT INTO catalog_models(slug,name,context,intelligence,input_usd,"
                      "output_usd,cache_read_usd,cache_write_usd,caps,note,deal,free,"
                      "sort_order,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      (m["slug"], m["name"], m["context"], m["intelligence"], m["input_usd"],
                       m["output_usd"], m["cache_read_usd"], m["cache_write_usd"],
                       m["caps"], m["note"], m["deal"], m["free"], i, ut))
        _meta_set(c, "catalog_plan", plan)
        _meta_set(c, "catalog_deals", deals)
        _meta_set(c, "catalog_synced_at", ut)
        _meta_set(c, "catalog_last_error", None)
        c.execute("INSERT INTO catalog_sync(ts, ok, error, models) VALUES(?,?,?,?)",
                  (ut, 1, None, len(models)))
        c.commit()
        log("catalog synced: %d models, Go plan %s" % (len(models), plan))
        return {"ok": True, "models": len(models), "synced_at": ut}
    except Exception as e:  # noqa: BLE001
        err = _redact(str(e))[:300]
        try:
            _meta_set(c, "catalog_last_error", err)
            c.execute("INSERT INTO catalog_sync(ts, ok, error, models) VALUES(?,?,?,?)",
                      (time.time(), 0, err, 0))
            c.commit()
        except sqlite3.Error:
            pass
        log("catalog sync failed:", err)
        return {"ok": False, "error": err}
    finally:
        try:
            c.close()
        except sqlite3.Error:
            pass


def catalog_state():
    init_pool_db()
    c = _db()
    models = [dict(r) for r in c.execute(
        "SELECT * FROM catalog_models ORDER BY sort_order ASC, name ASC").fetchall()]
    plan = _meta_get(c, "catalog_plan") or {}
    deals = _meta_get(c, "catalog_deals") or []
    synced_at = _meta_get(c, "catalog_synced_at")
    last_error = _meta_get(c, "catalog_last_error")
    last_attempt = _meta_get(c, "catalog_last_attempt")
    c.close()
    return {"synced_at": synced_at, "last_attempt": last_attempt,
            "error": last_error, "ok": bool(synced_at) and not last_error,
            "plan": plan, "deals": deals, "models": models,
            "count": len(models),
            "sources": {"models": CATALOG_MODELS_URL,
                        "limits": CATALOG_LIMITS_URL,
                        "pricing": CATALOG_PRICING_URL}}


# ------------------------- accounts ----------------------------------

_POOL_BUSY = {}
_POOL_BUSY_LOCK = threading.Lock()


def _strip_user_key(raw):
    s = str(raw or "").strip().strip('"').strip("'")
    if s.lower().startswith("bearer "):
        s = s[7:].strip()
    return s


def _mask_key(k):
    k = k or ""
    if len(k) <= 14:
        return "…"
    return k[:7] + "…" + k[-4:]


def acct_label_of(r):
    if not r:
        return ""
    return (r["email"] or r["name"] or ("#%d" % r["id"])).strip()


def _ms_to_s(v):
    try:
        v = float(v or 0)
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    return v / 1000.0 if v > 1e11 else v


def _iso_to_ts(s):
    if not s:
        return None
    try:
        from calendar import timegm
        return float(timegm(time.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S")))
    except (ValueError, TypeError):
        return None


def public_account(r):
    r = dict(r)
    fh = {"used": r["five_hour_used"], "cap": r["five_hour_cap"],
          "reset_at": r["five_hour_reset"]}
    wk = {"used": r["weekly_used"], "cap": r["weekly_cap"],
          "reset_at": r["weekly_reset"]}
    if fh["cap"] is not None:
        fh["remaining"] = max(0.0, round((fh["cap"] or 0) - (fh["used"] or 0), 4))
    if wk["cap"] is not None:
        wk["remaining"] = max(0.0, round((wk["cap"] or 0) - (wk["used"] or 0), 4))
    return {
        "id": r["id"], "name": r["name"] or ("账号 #%d" % r["id"]),
        "email": r["email"], "key": _mask_key(r["api_key"]),
        "plan_id": r["plan_id"], "sub_status": r["sub_status"],
        "period_end": r["period_end"], "monthly_credits": r["monthly_credits"],
        "five_hour": fh, "weekly": wk,
        "window_limited": bool(r["window_limited"]),
        "status": r["status"], "status_reason": r["status_reason"],
        "resume_at": r["resume_at"], "last_error": r["last_error"],
        "last_used_at": r["last_used_at"], "quota_updated_at": r["quota_updated_at"],
        "created_at": r["created_at"], "sort_order": r["sort_order"],
    }


def refresh_account_quota(acct_id, timeout=15):
    """Fetch live credits + subscription for one account and reconcile its status."""
    init_pool_db()
    c = _db()
    row = c.execute("SELECT * FROM accounts WHERE id=?", (acct_id,)).fetchone()
    c.close()
    if not row:
        return None
    row = dict(row)
    key = row["api_key"]
    now = time.time()
    try:
        cr = _api_get_json("/v1/billing/credits", key, timeout)
        sub = _api_get_json("/v1/billing/subscriptions", key, timeout)
    except Exception as e:  # noqa: BLE001
        msg = _redact(str(e))[:200]
        c = _db()
        if "HTTP 401" in msg:
            c.execute("UPDATE accounts SET status='invalid', status_reason=?, last_error=?, "
                      "quota_updated_at=? WHERE id=?",
                      ("API key 失效（401）", msg, now, acct_id))
        else:
            c.execute("UPDATE accounts SET last_error=?, quota_updated_at=? WHERE id=?",
                      (msg, now, acct_id))
        c.commit()
        c.close()
        return dict(_db().execute("SELECT * FROM accounts WHERE id=?", (acct_id,)).fetchone())

    plan = (sub.get("data") or {}) if isinstance(sub.get("data"), dict) else {}
    plan_id = plan.get("planId") or row["plan_id"] or ""
    sub_status = plan.get("status") or row["sub_status"] or ""
    period_end = _iso_to_ts(plan.get("currentPeriodEnd")) or row["period_end"]
    cred = cr.get("credits") or {}
    monthly = cred.get("monthlyCredits")
    wl = cr.get("windowLimits") or {}
    fh = wl.get("fiveHour") or {}
    wk = wl.get("weekly") or {}
    fhu, fhc = float(fh.get("used") or 0), float(fh.get("cap") or 0)
    wku, wkc = float(wk.get("used") or 0), float(wk.get("cap") or 0)
    fhr, wkr = _ms_to_s(fh.get("resetAt")), _ms_to_s(wk.get("resetAt"))
    fh_ex = bool(fh.get("exceeded")) and (fhr is None or fhr > now)
    wk_ex = bool(wk.get("exceeded")) and (wkr is None or wkr > now)

    status, reason, resume = row["status"], row["status_reason"], row["resume_at"]
    if status not in ("disabled", "invalid"):
        if fh_ex:
            status, reason = "cooling", "5 小时窗口已达上限（$%g）" % fhc
            resume = fhr or (now + 5 * 3600)
        elif wk_ex:
            status, reason = "cooling", "每周窗口已达上限（$%g）" % wkc
            resume = wkr or (now + 7 * 86400)
        elif monthly is not None and float(monthly) < MIN_MONTHLY_CREDITS:
            status, reason = "depleted", "本月额度已用完"
            resume = period_end or (now + 3 * 86400)
        else:
            status, reason, resume = "active", "", None

    c = _db()
    c.execute("UPDATE accounts SET plan_id=?, sub_status=?, period_end=?, monthly_credits=?, "
              "five_hour_used=?, five_hour_cap=?, five_hour_reset=?, weekly_used=?, weekly_cap=?, "
              "weekly_reset=?, window_limited=?, status=?, status_reason=?, resume_at=?, "
              "last_error=NULL, quota_updated_at=? WHERE id=?",
              (plan_id, sub_status, period_end, monthly, fhu, fhc, fhr, wku, wkc, wkr,
               1 if wl.get("limited") else 0, status, reason, resume, now, acct_id))
    c.commit()
    out = dict(c.execute("SELECT * FROM accounts WHERE id=?", (acct_id,)).fetchone())
    c.close()
    return out


def import_account(raw_key):
    key = _strip_user_key(raw_key)
    if not key:
        return {"ok": False, "error": "空 key"}
    if not key.startswith("user_"):
        return {"ok": False, "error": "不是 Command Code API key（应以 user_ 开头）"}
    init_pool_db()
    c = _db()
    if c.execute("SELECT 1 FROM accounts WHERE api_key=?", (key,)).fetchone():
        c.close()
        return {"ok": False, "error": "这个 key 已在账户池里"}
    c.close()
    try:
        w = _api_get_json("/v1/whoami", key)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": "校验失败：" + _redact(str(e))[:160]}
    u = w.get("user") or {}
    name = (u.get("userName") or u.get("name") or "").strip()
    email = (u.get("email") or "").strip()
    c = _db()
    mo = c.execute("SELECT COALESCE(MAX(sort_order),0)+1 FROM accounts").fetchone()[0]
    c.execute("INSERT INTO accounts(name,email,api_key,created_at,sort_order,status) "
              "VALUES(?,?,?,?,?,'active')",
              (name, email, key, time.time(), mo))
    c.commit()
    aid = c.execute("SELECT last_insert_rowid()").fetchone()[0]
    c.close()
    row = refresh_account_quota(aid)
    return {"ok": True, "account": public_account(row)}


def list_accounts():
    init_pool_db()
    c = _db()
    rows = [dict(r) for r in c.execute("SELECT * FROM accounts ORDER BY sort_order, id")]
    agg = {}
    for r in c.execute(
            "SELECT account, COUNT(*), SUM(status<400), SUM(COALESCE(cost_usd,0)) "
            "FROM usage WHERE account IS NOT NULL GROUP BY account"):
        agg[r[0]] = {"requests": r[1] or 0, "ok": r[2] or 0,
                     "cost_usd": round(r[3] or 0.0, 6)}
    c.close()
    out = []
    for r in rows:
        pub = public_account(r)
        pub["usage"] = agg.get(acct_label_of(r), {"requests": 0, "ok": 0, "cost_usd": 0.0})
        out.append(pub)
    return out


def pool_has_enabled():
    init_pool_db()
    c = _db()
    n = c.execute("SELECT COUNT(*) FROM accounts WHERE status!='disabled'").fetchone()[0]
    c.close()
    return n


def pool_has_any():
    init_pool_db()
    c = _db()
    n = c.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
    c.close()
    return n


def next_available_hint():
    init_pool_db()
    c = _db()
    now = time.time()
    row = c.execute("SELECT MIN(NULLIF(resume_at,0)) FROM accounts WHERE status IN ('cooling','depleted') "
                    "AND resume_at IS NOT NULL AND resume_at > ?", (now,)).fetchone()
    c.close()
    return row[0] if row else None


def acquire_account(timeout=5.0):
    """Pick the first usable account in list order (fill-first), mark it busy.

    Returns None when the pool has no enabled accounts at all (legacy mode).
    Raises NoAccountAvailable when the pool has accounts but none can serve now.
    """
    deadline = time.monotonic() + timeout
    now = time.time()
    while True:
        c = _db()
        rows = [dict(r) for r in c.execute(
            "SELECT * FROM accounts WHERE status='active' ORDER BY sort_order, id")]
        c.close()
        def usable(d):
            if d["monthly_credits"] is not None and float(d["monthly_credits"]) < MIN_MONTHLY_CREDITS:
                return False
            if (d["five_hour_used"] is not None and d["five_hour_cap"]
                    and d["five_hour_used"] >= d["five_hour_cap"] - 1e-9
                    and (not d["five_hour_reset"] or d["five_hour_reset"] > now)):
                return False
            if (d["weekly_used"] is not None and d["weekly_cap"]
                    and d["weekly_used"] >= d["weekly_cap"] - 1e-9
                    and (not d["weekly_reset"] or d["weekly_reset"] > now)):
                return False
            return True

        pick = None
        with _POOL_BUSY_LOCK:
            # first pass: an idle account with headroom (fill-first)
            for d in rows:
                if usable(d) and not _POOL_BUSY.get(d["id"]):
                    pick = d
                    break
            # second pass: everyone is busy - still serve from the first one
            # with headroom (upstream concurrency is capped separately)
            if pick is None:
                for d in rows:
                    if usable(d):
                        pick = d
                        break
            if pick is not None:
                _POOL_BUSY[pick["id"]] = _POOL_BUSY.get(pick["id"], 0) + 1
        if pick:
            return pick
        if not rows:
            # all accounts cooling/depleted/invalid (but some enabled exist)
            nr = next_available_hint()
            if nr:
                msg = "账户池暂无可用账号（全部冷却或额度用完），最早 %s 恢复" % \
                      time.strftime("%H:%M", time.localtime(nr))
                raise NoAccountAvailable(msg, retry_after=nr)
            raise NoAccountAvailable("账户池暂无可用账号（全部失效或被停用）")
        raise NoAccountAvailable("账户池暂无可用账号（都在冷却中，额度已用完）",
                                 retry_after=next_available_hint())


def release_account(acct_id):
    with _POOL_BUSY_LOCK:
        n = _POOL_BUSY.get(acct_id, 0) - 1
        if n <= 0:
            _POOL_BUSY.pop(acct_id, None)
        else:
            _POOL_BUSY[acct_id] = n


def touch_account(acct_id):
    try:
        c = _db()
        c.execute("UPDATE accounts SET last_used_at=? WHERE id=?", (time.time(), acct_id))
        c.commit()
        c.close()
    except sqlite3.Error:
        pass


def mark_account_failure(acct, status, message):
    aid = acct["id"]
    msg = _redact(str(message))[:200]
    now = time.time()
    if status == 401:
        c = _db()
        c.execute("UPDATE accounts SET status='invalid', status_reason=?, last_error=? WHERE id=?",
                  ("API key 失效（401）", msg, aid))
        c.commit()
        c.close()
        return
    if status not in (402, 429):
        return
    try:
        refresh_account_quota(aid)
    except Exception:  # noqa: BLE001
        pass
    c = _db()
    row = c.execute("SELECT * FROM accounts WHERE id=?", (aid,)).fetchone()
    c.close()
    if not row or row["status"] != "active":
        return
    resume = now + (300 if status == 429 else 1800)
    c = _db()
    c.execute("UPDATE accounts SET status='cooling', status_reason=?, resume_at=?, last_error=? "
              "WHERE id=?",
              (("上游返回 402 额度/用量受限" if status == 402 else "上游返回 429 限流"), resume, msg, aid))
    c.commit()
    c.close()


def account_action(aid, action):
    init_pool_db()
    try:
        aid = int(aid)
    except (TypeError, ValueError):
        return {"ok": False, "error": "bad id"}
    c = _db()
    row = c.execute("SELECT * FROM accounts WHERE id=?", (aid,)).fetchone()
    if not row:
        c.close()
        return {"ok": False, "error": "账号不存在"}
    if action == "delete":
        c.execute("DELETE FROM accounts WHERE id=?", (aid,))
        c.commit()
        c.close()
        return {"ok": True, "deleted": aid}
    if action == "disable":
        c.execute("UPDATE accounts SET status='disabled', status_reason='手动停用', resume_at=NULL "
                  "WHERE id=?", (aid,))
        c.commit()
        c.close()
        return {"ok": True}
    if action == "enable":
        c.execute("UPDATE accounts SET status='active', status_reason='', resume_at=NULL, "
                  "last_error=NULL WHERE id=?", (aid,))
        c.commit()
        c.close()
        r = refresh_account_quota(aid)
        return {"ok": True, "account": public_account(r) if r else None}
    if action == "refresh":
        c.close()
        r = refresh_account_quota(aid)
        return {"ok": True, "account": public_account(r) if r else None}
    c.close()
    return {"ok": False, "error": "unknown action"}


def ensure_legacy_account():
    """Seed the pool with the existing CMD_CODE_TOKEN so single-account users keep working."""
    init_pool_db()
    c = _db()
    n = c.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]
    c.close()
    if n or not TOKEN:
        return
    res = import_account(TOKEN)
    if not res.get("ok"):
        c = _db()
        try:
            c.execute("INSERT OR IGNORE INTO accounts(name,email,api_key,created_at,sort_order,"
                      "status) VALUES(?,?,?,?,?, 'active')",
                      ("默认账号", "", TOKEN, time.time(), 1))
            c.commit()
        except sqlite3.Error:
            pass
        c.close()


def _background_tick():
    init_pool_db()
    now = time.time()
    c = _db()
    last = float(_meta_get(c, "catalog_last_attempt") or 0)
    c.close()
    if now - last >= CATALOG_TTL:
        sync_catalog()
    c = _db()
    rows = [dict(r) for r in c.execute(
        "SELECT * FROM accounts WHERE status NOT IN ('disabled','invalid')")]
    c.close()
    for r in rows:
        stale = (not r["quota_updated_at"]) or (now - r["quota_updated_at"] >= QUOTA_TTL)
        due = (r["status"] in ("cooling", "depleted") and r["resume_at"]
               and now >= r["resume_at"])
        if stale or due:
            try:
                refresh_account_quota(r["id"])
            except Exception as e:  # noqa: BLE001
                log("quota refresh error", r["id"], _redact(str(e))[:120])


def _pool_loop():
    while True:
        try:
            _background_tick()
        except Exception as e:  # noqa: BLE001
            log("pool tick error", repr(e)[:200])
        time.sleep(20)


def start_pool_worker():
    try:
        init_pool_db()
        ensure_legacy_account()
    except Exception as e:  # noqa: BLE001
        log("pool init error", repr(e)[:200])
    t = threading.Thread(target=_pool_loop, name="cc-pool", daemon=True)
    t.start()


# --------------------------------------------------------------------- server
DASHBOARD_HTML = """<!doctype html>
<html lang="zh-CN" data-color-scheme="light">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="light only">
<title>Command Code 控制台</title>
<style>
:root{
  --bg:#ffffff; --side:#f5f5f7; --card:#ffffff;
  --label:#1c1c1e; --label-2:rgba(60,60,67,.64); --label-3:rgba(60,60,67,.46);
  --sep:rgba(60,60,67,.14); --fill:rgba(118,118,128,.12); --fill-2:rgba(118,118,128,.08);
  --blue:#007aff; --blue-dark:#0a5bc4; --blue-bg:#dce7fa;
  --green:#248a3d; --green-bright:#34c759; --red:#d70015; --red-bright:#ff3b30;
  --orange:#a34f00; --orange-bright:#ff9500; --gray:#8e8e93;
  --radius:12px;
}
*{box-sizing:border-box;margin:0;padding:0}
[hidden]{display:none!important}
html{-webkit-text-size-adjust:100%}
body{background:var(--bg);color:var(--label);
  font:15px/1.5 -apple-system,BlinkMacSystemFont,"SF Pro Text","SF Pro Display","Helvetica Neue","Segoe UI",Roboto,"PingFang SC","Hiragino Sans GB","Microsoft YaHei",sans-serif;
  -webkit-font-smoothing:antialiased}
button,input,textarea{font-family:inherit}
.app{display:flex;min-height:100vh}
/* ---------- sidebar ---------- */
.sidebar{width:238px;flex:none;background:var(--side);border-right:1px solid var(--sep);
  display:flex;flex-direction:column;padding:18px 12px 14px;position:sticky;top:0;height:100vh;overflow:auto}
.brand{display:flex;align-items:center;gap:10px;padding:2px 8px 18px}
.logo{width:34px;height:34px;border-radius:9px;background:#1c1c1e;color:#fff;display:flex;align-items:center;justify-content:center;font-size:17px;font-weight:700;flex:none}
.brand-name{font-size:14.5px;font-weight:650;line-height:1.25}
.brand-sub{font-size:11.5px;color:var(--label-2)}
#nav{display:flex;flex-direction:column;gap:2px}
#nav button{display:flex;align-items:center;gap:10px;height:36px;padding:0 10px;border:0;border-radius:9px;
  background:transparent;font-size:14px;font-weight:500;color:var(--label);cursor:pointer;text-align:left;width:100%}
#nav button:hover{background:rgba(118,118,128,.1)}
#nav button.on{background:var(--blue-bg);color:var(--blue-dark)}
#nav svg{width:17px;height:17px;flex:none;stroke:currentColor;fill:none;stroke-width:1.7;stroke-linecap:round;stroke-linejoin:round}
.nav-dot{margin-left:auto;width:7px;height:7px;border-radius:50%;background:var(--orange-bright)}
.side-foot{margin-top:auto;padding:10px 8px 0;font-size:12px;color:var(--label-3);display:flex;flex-direction:column;gap:6px}
.side-status{display:flex;align-items:center;gap:6px;color:var(--label-2);font-size:12.5px}
.side-foot a{color:var(--label-2);text-decoration:none}
.side-foot a:hover{text-decoration:underline}
.dot{width:8px;height:8px;border-radius:50%;background:#c7c7cc;flex:none}
.dot.ok{background:var(--green-bright)}
.dot.err{background:var(--red-bright)}
/* ---------- main ---------- */
.main{flex:1;min-width:0;padding:26px 32px 56px;max-width:1240px}
.page-head{display:flex;align-items:flex-start;justify-content:space-between;gap:16px;margin-bottom:22px}
.page-head h1{font-size:28px;font-weight:700;line-height:1.2;letter-spacing:.005em}
.page-sub{font-size:13px;color:var(--label-2);margin-top:5px}
.head-actions{display:flex;align-items:center;gap:8px;flex:none;padding-top:4px;flex-wrap:wrap;justify-content:flex-end}
.btn{display:inline-flex;align-items:center;justify-content:center;height:34px;padding:0 14px;border-radius:100px;
  border:1px solid var(--sep);background:#fff;color:var(--label);font-size:13.5px;font-weight:500;cursor:pointer;white-space:nowrap}
.btn:hover{border-color:rgba(60,60,67,.3)}
.btn:active{background:var(--fill-2)}
.btn.primary{background:var(--blue);border-color:var(--blue);color:#fff}
.btn.primary:active{opacity:.85}
.btn.small{height:28px;padding:0 10px;font-size:12.5px}
.btn.danger{color:var(--red)}
.btn:disabled{opacity:.5;cursor:default}
.link{color:var(--blue);text-decoration:none}
.link:hover{text-decoration:underline}
code{font-family:"SF Mono",ui-monospace,Menlo,Consolas,monospace;font-size:12.5px;background:var(--fill-2);border-radius:5px;padding:1px 5px}
.mono{font-family:"SF Mono",ui-monospace,Menlo,Consolas,monospace}
.muted{color:var(--label-2)}
/* segmented + switch */
.segmented{display:inline-flex;background:var(--fill);border-radius:9px;padding:2px;gap:1px}
.segmented button{border:0;background:transparent;color:var(--label);font-size:13px;font-weight:500;padding:7px 13px;border-radius:7px;cursor:pointer;white-space:nowrap}
.segmented button.on{background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.12),0 0 0 .5px rgba(0,0,0,.04)}
.switch{display:inline-flex;align-items:center;gap:8px;font-size:13px;color:var(--label-2);cursor:pointer;user-select:none}
.switch input{position:absolute;opacity:0;pointer-events:none}
.switch .track{width:41px;height:25px;border-radius:100px;background:var(--fill);position:relative;transition:background .2s;flex:none}
.switch .knob{position:absolute;top:2px;left:2px;width:21px;height:21px;border-radius:50%;background:#fff;box-shadow:0 2px 4px rgba(0,0,0,.2);transition:transform .2s}
.switch input:checked + .track{background:var(--green-bright)}
.switch input:checked + .track .knob{transform:translateX(16px)}
/* KPI */
.kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-bottom:28px}
.kpi{background:var(--card);border:1px solid var(--sep);border-radius:var(--radius);padding:14px 16px 12px}
.kpi-label{font-size:12.5px;color:var(--label-2);margin-bottom:5px}
.kpi-value{font-size:26px;font-weight:650;letter-spacing:-.01em;font-variant-numeric:tabular-nums;line-height:1.2}
.kpi-value.ok{color:var(--green)} .kpi-value.warn{color:var(--orange)} .kpi-value.bad{color:var(--red)}
.kpi-sub{font-size:12px;color:var(--label-3);margin-top:3px;min-height:15px}
/* sections & cards & tables */
section{margin-bottom:26px}
.section-head{display:flex;align-items:baseline;justify-content:space-between;margin:0 2px 8px}
.section-head h2{font-size:18px;font-weight:650}
.section-head .hint{font-size:12.5px;color:var(--label-3)}
.card{background:var(--card);border:1px solid var(--sep);border-radius:var(--radius);overflow:hidden}
.card.pad{padding:16px 18px}
.table-scroll{overflow-x:auto;-webkit-overflow-scrolling:touch}
table{width:100%;border-collapse:collapse;font-size:14px}
th,td{padding:11px 14px;text-align:left;white-space:nowrap;vertical-align:middle}
th{font-size:12px;font-weight:600;color:var(--label-2);border-bottom:1px solid var(--sep);background:#fbfbfc}
td{border-bottom:1px solid var(--sep)}
tbody tr:last-child td{border-bottom:none}
tbody tr:hover td{background:rgba(0,122,255,.035)}
th.num,td.num{text-align:right;font-variant-numeric:tabular-nums}
td.danger{color:var(--red);font-weight:600}
td.err{color:var(--red);max-width:240px;overflow:hidden;text-overflow:ellipsis}
td .sub{display:block;font-size:11.5px;color:var(--label-3);margin-top:2px;line-height:1.35}
.empty{color:var(--label-3);text-align:center;padding:24px 14px}
.badge{display:inline-flex;align-items:center;gap:5px;font-weight:600;font-size:12.5px;padding:2px 8px 2px 6px;border-radius:100px;white-space:nowrap}
.badge::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor;flex:none}
.badge.ok{color:var(--green);background:rgba(52,199,89,.12)}
.badge.bad{color:var(--red);background:rgba(255,59,48,.1)}
.badge.warn{color:var(--orange);background:rgba(255,149,0,.13)}
.badge.gray{color:var(--gray);background:rgba(142,142,147,.14)}
.pill{display:inline-block;font-size:11px;font-weight:600;padding:1px 6px;border-radius:5px;border:1px solid var(--sep);color:var(--label-2);margin-left:4px;vertical-align:1px}
.pill.deal{color:var(--green);border-color:rgba(36,138,61,.35);background:rgba(52,199,89,.08)}
.pill.free{color:var(--blue-dark);border-color:rgba(0,122,255,.3);background:rgba(0,122,255,.08)}
/* catalog */
.sync-line{display:flex;align-items:center;flex-wrap:wrap;gap:6px 10px;font-size:13px;color:var(--label-2);margin-bottom:14px}
.sync-line .err-txt{color:var(--red)}
.rule-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin-bottom:12px}
.rule .rule-label{font-size:12px;color:var(--label-2);margin-bottom:2px}
.rule .rule-val{font-size:19px;font-weight:650;font-variant-numeric:tabular-nums}
.rule .rule-sub{font-size:11.5px;color:var(--label-3);margin-top:2px}
.rule-note{font-size:12.5px;color:var(--label-2);line-height:1.65}
.deal-list{display:flex;flex-direction:column;gap:6px}
.deal-row{display:flex;gap:8px;align-items:baseline;font-size:13px}
.deal-row b{font-family:"SF Mono",ui-monospace,Menlo,Consolas,monospace;font-weight:600;font-size:12.5px;flex:none}
/* pool */
.chips{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:14px}
.chip{display:inline-flex;align-items:center;gap:6px;font-size:13px;background:#fff;border:1px solid var(--sep);border-radius:100px;padding:4px 11px;color:var(--label-2)}
.chip b{color:var(--label);font-variant-numeric:tabular-nums}
.form-title{font-size:15px;font-weight:650;margin-bottom:4px}
.hint{font-size:12.5px;color:var(--label-2);line-height:1.6}
textarea{width:100%;min-height:74px;border:1px solid rgba(60,60,67,.22);border-radius:10px;padding:10px 12px;font-size:13.5px;line-height:1.5;color:var(--label);background:#fff;outline:none;resize:vertical;margin:10px 0}
textarea:focus{border-color:var(--blue);box-shadow:0 0 0 3.5px rgba(0,122,255,.18)}
input[type=text],input[type=password]{width:100%;height:42px;border-radius:10px;border:1px solid rgba(60,60,67,.22);padding:0 12px;font-size:14.5px;color:var(--label);background:#fff;outline:none}
input[type=text]:focus,input[type=password]:focus{border-color:var(--blue);box-shadow:0 0 0 3.5px rgba(0,122,255,.18)}
.form-row{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
.form-msg{font-size:12.5px;color:var(--label-2)}
.form-msg.ok{color:var(--green)} .form-msg.bad{color:var(--red)}
.ops{display:inline-flex;gap:6px}
.legend{display:flex;flex-direction:column;gap:7px;font-size:13px;color:var(--label-2);line-height:1.5}
.legend b{color:var(--label);font-family:"SF Mono",ui-monospace,Menlo,Consolas,monospace;font-weight:600;font-size:12.5px}
/* guide */
.step{display:flex;gap:14px}
.step .n{flex:none;width:26px;height:26px;border-radius:50%;background:var(--blue-bg);color:var(--blue-dark);font-weight:650;font-size:13px;display:flex;align-items:center;justify-content:center;margin-top:1px}
.step + .step{margin-top:16px}
.step h3{font-size:15px;font-weight:650;margin-bottom:4px}
.step p,.step li{font-size:13.5px;color:var(--label-2);line-height:1.7}
.step ul{margin:4px 0 0 18px}
.step li + li{margin-top:2px}
.kv{display:flex;gap:8px;font-size:13px;color:var(--label-2);margin-top:6px}
.kv b{color:var(--label);font-weight:600;flex:none}
/* footer */
footer{display:flex;flex-wrap:wrap;gap:6px 20px;align-items:center;color:var(--label-3);font-size:12.5px;padding:6px 2px 0}
/* login */
#login{position:fixed;inset:0;z-index:99;display:none;align-items:center;justify-content:center;padding:20px;
  background:rgba(255,255,255,.86);-webkit-backdrop-filter:saturate(180%) blur(20px);backdrop-filter:saturate(180%) blur(20px)}
.login-card{width:380px;max-width:100%;background:#fff;border:1px solid var(--sep);border-radius:20px;padding:32px 28px 28px;
  box-shadow:0 24px 60px rgba(0,0,0,.14),0 2px 8px rgba(0,0,0,.05)}
.login-card h2{font-size:22px;font-weight:700;margin-bottom:8px}
.login-card p{font-size:13.5px;color:var(--label-2);line-height:1.6;margin-bottom:18px}
.login-err{color:var(--red);font-size:12.5px;min-height:18px;margin:8px 2px 10px}
.btn-block{width:100%;height:44px;border:0;border-radius:10px;background:var(--blue);color:#fff;font-size:15px;font-weight:600;cursor:pointer}
.btn-block:active{opacity:.82}
@media (max-width:900px){
  .rule-grid{grid-template-columns:repeat(2,minmax(0,1fr))}
  .kpis{grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}
  .kpi-value{font-size:22px}
}
@media (max-width:760px){
  .app{flex-direction:column}
  .sidebar{width:auto;height:auto;position:static;flex-direction:row;align-items:center;gap:8px;padding:10px 12px;
    border-right:0;border-bottom:1px solid var(--sep);overflow-x:auto}
  .brand{padding:0 6px 0 2px;flex:none}
  .brand-sub,.side-foot{display:none}
  #nav{flex-direction:row;flex:none}
  #nav button{white-space:nowrap}
  .main{padding:20px 14px 40px}
  .page-head{flex-direction:column;gap:10px}
  .head-actions{padding-top:0}
  .kpis{grid-template-columns:repeat(2,minmax(0,1fr))}
  .kpi-value{font-size:24px}
}
</style>
</head>
<body>

<div id="login">
  <div class="login-card" role="dialog" aria-modal="true">
    <h2>需要网关密码</h2>
    <p>输入服务器 <code>/etc/cc-go-proxy.env</code> 里 <code>CMD_CODE_KEY</code> 的值。<br>密码只保存在本机浏览器。</p>
    <input type="password" id="lkey" placeholder="网关密码" autocomplete="off" spellcheck="false">
    <div class="login-err" id="lerr"></div>
    <button type="button" class="btn-block" id="login-btn">进入控制台</button>
  </div>
</div>

<div class="app">
  <aside class="sidebar">
    <div class="brand">
      <div class="logo">⌘</div>
      <div>
        <div class="brand-name">Command Code</div>
        <div class="brand-sub">Go 反代控制台</div>
      </div>
    </div>
    <nav id="nav">
      <button type="button" data-p="overview" class="on">
        <svg viewBox="0 0 24 24"><rect x="3.5" y="3.5" width="7" height="7" rx="1.6"/><rect x="13.5" y="3.5" width="7" height="7" rx="1.6"/><rect x="3.5" y="13.5" width="7" height="7" rx="1.6"/><rect x="13.5" y="13.5" width="7" height="7" rx="1.6"/></svg>
        概览
      </button>
      <button type="button" data-p="catalog">
        <svg viewBox="0 0 24 24"><path d="M4 6.5h16M4 12h16M4 17.5h16"/></svg>
        模型与计费
      </button>
      <button type="button" data-p="pool">
        <svg viewBox="0 0 24 24"><circle cx="9" cy="8" r="3.2"/><path d="M3.5 19c.6-3 3-4.6 5.5-4.6s4.9 1.6 5.5 4.6"/><circle cx="17" cy="9.5" r="2.4"/><path d="M15.8 14.6c2.3.1 4.1 1.6 4.7 4.4"/></svg>
        账户池
        <span class="nav-dot" id="pool-nav-dot" hidden></span>
      </button>
      <button type="button" data-p="guide">
        <svg viewBox="0 0 24 24"><path d="M5 4.5h11.5A2 2 0 0 1 18.5 6.5v12.8H7a2 2 0 0 1-2-2z"/><path d="M5 17.3V6.5a2 2 0 0 1 2-2"/><path d="M9 8.5h6M9 12h6"/></svg>
        导入与首登指引
      </button>
      <button type="button" data-p="requests">
        <svg viewBox="0 0 24 24"><path d="M12 7v5l3 2"/><circle cx="12" cy="12" r="8.5"/></svg>
        最近请求
      </button>
    </nav>
    <div class="side-foot">
      <div class="side-status"><span class="dot" id="dot"></span><span id="status">连接中…</span></div>
      <div id="updated">尚未更新</div>
      <div>v__APP_VERSION__</div>
      <div><a href="https://github.com/Nice9z/commandcode-go-proxy" target="_blank" rel="noopener">GitHub 仓库</a></div>
    </div>
  </aside>

  <main class="main">
    <header class="page-head">
      <div>
        <h1 id="page-title">概览</h1>
        <div class="page-sub" id="page-sub">实时用量与成本</div>
      </div>
      <div class="head-actions" id="head-actions"></div>
    </header>

    <!-- 概览 -->
    <section id="page-overview">
      <div id="overview-toolbar" style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;margin-bottom:18px">
        <div class="segmented" id="ranges" role="tablist" aria-label="时间范围">
          <button type="button" data-r="today">今天</button>
          <button type="button" data-r="24h">24 小时</button>
          <button type="button" data-r="7d">7 天</button>
          <button type="button" data-r="month">本月</button>
          <button type="button" data-r="lastmonth">上月</button>
          <button type="button" data-r="all" class="on">全部</button>
        </div>
        <label class="switch">
          <input type="checkbox" id="auto" checked>
          <span class="track"><span class="knob"></span></span>
          <span>自动刷新 · 5 秒</span>
        </label>
      </div>
      <section class="kpis" id="kpis" aria-live="polite"></section>
      <section>
        <div class="section-head"><h2>按模型</h2><span class="hint">按请求数从多到少</span></div>
        <div class="card table-scroll">
          <table id="models">
            <thead>
              <tr>
                <th>模型</th><th class="num">请求</th><th class="num">失败</th>
                <th class="num">输入</th><th class="num">输出</th>
                <th class="num">缓存命中</th><th class="num">推理</th><th class="num">成本</th>
              </tr>
            </thead>
            <tbody></tbody>
          </table>
        </div>
      </section>
    </section>

    <!-- 模型与计费 -->
    <section id="page-catalog" hidden>
      <div class="sync-line" id="cat-sync">加载中…</div>
      <section>
        <div class="section-head"><h2>Go 套餐计费规则</h2><span class="hint">官方文档抓取</span></div>
        <div class="card pad">
          <div class="rule-grid" id="cat-rules"></div>
          <div class="rule-note">
            额度按 credit 值计算，不按请求数；5 小时与每周窗口从首次请求起滚动计时，到点归零、不累积。
            用满窗口后：等窗口重置、购买额外额度（额外额度不受窗口限制）、或升级套餐。
          </div>
        </div>
      </section>
      <section>
        <div class="section-head"><h2>优惠与活动</h2><span class="hint">来自官方 Pricing &amp; Limits 页</span></div>
        <div class="card pad"><div class="deal-list" id="cat-deals"></div></div>
      </section>
      <section>
        <div class="section-head"><h2 id="cat-count-head">Go 套餐可用模型</h2><span class="hint">单价单位：美元 / 百万 tokens</span></div>
        <div class="card table-scroll">
          <table id="cat-table">
            <thead>
              <tr>
                <th>模型</th><th>上下文</th><th class="num">智能分</th>
                <th class="num">输入</th><th class="num">输出</th>
                <th class="num">缓存读</th><th class="num">缓存写</th><th>能力</th>
              </tr>
            </thead>
            <tbody></tbody>
          </table>
        </div>
      </section>
    </section>

    <!-- 账户池 -->
    <section id="page-pool" hidden>
      <div class="chips" id="pool-chips"></div>
      <div class="card pad" style="margin-bottom:20px">
        <div class="form-title">添加账号</div>
        <p class="hint">把账号的 API key（<code>user_</code> 开头）粘贴进来，可一次多行或空格分隔。系统会调用 <code>/v1/whoami</code>、<code>/v1/billing/credits</code> 校验身份与额度后才入池。怎么拿 key 见左侧「导入与首登指引」。</p>
        <textarea id="add-keys" placeholder="user_xxxxxxxxxxxxxxxxxxxxxxxx（每行一个）" spellcheck="false"></textarea>
        <div class="form-row">
          <button type="button" class="btn primary" id="add-btn">校验并加入账户池</button>
          <span class="form-msg" id="add-msg"></span>
        </div>
      </div>
      <section>
        <div class="section-head"><h2>池内账号</h2><span class="hint">按列表顺序调度：用完一个自动切下一个</span></div>
        <div class="card table-scroll">
          <table id="pool-table">
            <thead>
              <tr>
                <th>账号</th><th>状态</th><th class="num">月剩余</th>
                <th class="num">5 小时窗口</th><th class="num">每周窗口</th>
                <th>周期结束</th><th class="num">请求 / 失败</th><th>最近使用</th><th>操作</th>
              </tr>
            </thead>
            <tbody></tbody>
          </table>
        </div>
      </section>
      <section>
        <div class="section-head"><h2>错误码说明</h2><span class="hint">上游返回这些状态时账号池怎么处理</span></div>
        <div class="card pad">
          <div class="legend">
            <div><b>401 未授权</b> — API key 失效或被吊销。该账号标记「失效」，不再调度，需要重新登录生成新 key。</div>
            <div><b>402 额度不足</b> — 月额度用完或 5 小时 / 每周窗口超额。标记「额度用完」或「冷却中」，到恢复时间自动重新启用。</div>
            <div><b>403 禁止访问</b> — 套餐不支持或 CLI 版本过低（如 upgrade_required）。属于配置问题，不算账号故障，不切号。</div>
            <div><b>429 请求过多</b> — 被上游限流。该账号冷却 5 分钟后自动恢复，本次请求自动切下一个账号重试。</div>
            <div><b>5xx 上游故障 / 网络错误</b> — 非账号问题。请求自动重试（最多 2 次，仅在没有任何输出前），不会拉黑账号。</div>
          </div>
        </div>
      </section>
    </section>

    <!-- 导入指引 -->
    <section id="page-guide" hidden>
      <section>
        <div class="section-head"><h2>新 $1 账号从零导入</h2><span class="hint">约 2 分钟</span></div>
        <div class="card pad">
          <div class="step">
            <div class="n">1</div>
            <div>
              <h3>账号本人在自己的浏览器里登录官网（这是最自然的首次登录环境）</h3>
              <ul>
                <li>打开 <a class="link" href="https://commandcode.ai/studio" target="_blank" rel="noopener">commandcode.ai/studio</a>，用账号邮箱和密码登录（也支持 GitHub / Google）。</li>
                <li>首次登录请在本人常用电脑、常用浏览器、正常家宽或手机网络下完成，不要在数据中心服务器或陌生 IP 上首次登录。</li>
                <li>登录后页面会跳到 Studio 控制台，能正常看到 Usage 和账户信息就说明这次首登已经被官方正常记录。</li>
              </ul>
            </div>
          </div>
          <div class="step">
            <div class="n">2</div>
            <div>
              <h3>在 Studio 页面生成 API key</h3>
              <ul>
                <li>Studio 左侧菜单打开 <b>API keys</b> 页，点击 <b>Generate API key</b>。</li>
                <li>复制生成的 key：以 <code>user_</code> 开头的一长串。</li>
                <li>同一个账号重复生成多个 key 也可以，任意一个都能用。</li>
                <li>没有浏览器的环境（服务器 / CI）：也可以装官方 CLI 跑 <code>cmd login</code>，它会开浏览器回调 <code>http://127.0.0.1:&lt;port&gt;/callback</code> 并自动写入 <code>~/.commandcode/auth.json</code>，再取出 apiKey 即可。</li>
              </ul>
            </div>
          </div>
          <div class="step">
            <div class="n">3</div>
            <div>
              <h3>把 key 贴进「账户池」</h3>
              <ul>
                <li>回到本页左侧 <b>账户池</b>，把 key 粘贴进「添加账号」输入框（支持多行批量），点 <b>校验并加入账户池</b>。</li>
                <li>系统会自动查询 <code>/v1/whoami</code>（名称 / 邮箱）、<code>/v1/billing/subscriptions</code>（套餐与周期）、<code>/v1/billing/credits</code>（月剩余额度、5 小时 / 每周窗口）。</li>
                <li>校验通过后账号出现在列表里，状态「可用」，排在列表最后（新账号后使用）。</li>
              </ul>
            </div>
          </div>
          <div class="step">
            <div class="n">4</div>
            <div>
              <h3>确认生效</h3>
              <ul>
                <li>账户池里能看到该账号：状态「可用」、月剩余 ≈ $10、5 小时 / 每周已用为 0。</li>
                <li>在「最近请求」页发一条对话，看请求的「账号」列是否出现这个账号。</li>
                <li>点「全部刷新」可立即重新读取所有账号的实时额度。</li>
              </ul>
            </div>
          </div>
        </div>
      </section>
      <section>
        <div class="section-head"><h2>首次登录环境构成要素</h2><span class="hint">怎样让官方看到的是正常首登</span></div>
        <div class="card pad">
          <div class="legend">
            <div><b>真实浏览器</b> + 本人常用设备（有正常 Cookie、UA、时区、语言、屏幕分辨率等浏览器指纹）。</div>
            <div><b>出口网络</b> 用本人日常网络（家宽 / 手机），不要一上来就用 VPS 或机房 IP。</div>
            <div><b>登录顺序</b> 先浏览器登录官网 → 再进 Studio → 再生成 API key，跟普通用户一样；不要跳过网页直接拿 key 开跑。</div>
            <div><b>别并发登录</b> 同一个账号不要同时在多个 IP / 多台设备上登录。</div>
            <div><b>先正常用一下</b> 首登之后先在网页或官方 CLI 里正常聊两句，再放进池里高频调用。</div>
            <div><b>池内隔离</b> 每个账号走各自的 key、各自独立的设备上下文与会话 ID，互不串号。</div>
          </div>
          <p class="hint" style="margin-top:12px">说明：后台不代管账号密码，也不需要脚本自动登录；首次登录由账号主人本人在浏览器完成，这也是最安全、最不容易触发风控的方式。</p>
        </div>
      </section>
    </section>

    <!-- 最近请求 -->
    <section id="page-requests" hidden>
      <div class="card table-scroll">
        <table id="recent">
          <thead>
            <tr>
              <th>时间</th><th>账号</th><th>模型</th><th>状态</th><th>通道</th>
              <th class="num">输入</th><th class="num">输出</th><th class="num">缓存</th>
              <th class="num">延迟</th><th>错误</th>
            </tr>
          </thead>
          <tbody></tbody>
        </table>
      </div>
    </section>

    <footer>
      <span>接口 <code>/v1/chat/completions</code>（OpenAI 兼容）</span>
      <span>版本 v__APP_VERSION__</span>
      <span>更新时间 <span id="foot-upd">-</span></span>
    </footer>
  </main>
</div>

<script>
(function(){
  var STATE = {page:'overview', range:'all', auto:true, catalog:null, accounts:null};

  function $(s){ return document.querySelector(s); }
  function $$(s){ return Array.from(document.querySelectorAll(s)); }

  function authHeaders(){
    var k = localStorage.getItem('cc_key');
    return k ? {'Authorization':'Bearer ' + k} : {};
  }
  function esc(s){
    return String(s == null ? '' : s)
      .replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
  }
  function fmtN(n){
    if (n == null) return '-';
    n = Number(n);
    if (n >= 1e6) return (n / 1e6).toFixed(1) + 'M';
    if (n >= 1e4) return (n / 1e3).toFixed(1) + 'k';
    return n.toLocaleString();
  }
  function fmtC(c){
    if (c == null) return '-';
    if (c === 0) return '$0';
    return '$' + parseFloat(Number(c).toFixed(6)).toString();
  }
  function fmtP(p){
    if (p == null) return '—';
    var f = Number(p);
    return '$' + parseFloat(f.toFixed(4)).toString();
  }
  function pad2(x){ return (x < 10 ? '0' : '') + x; }
  function fmtTime(ts){
    if (!ts) return '—';
    var d = new Date(ts * 1000);
    return pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()) + ' ' + pad2(d.getHours()) + ':' + pad2(d.getMinutes()) + ':' + pad2(d.getSeconds());
  }
  function fmtHM(ts){
    if (!ts) return '';
    var d = new Date(ts * 1000);
    return pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()) + ' ' + pad2(d.getHours()) + ':' + pad2(d.getMinutes());
  }
  function fmtDate(ts){
    if (!ts) return '—';
    var d = new Date(ts * 1000);
    return d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate());
  }
  function countdown(ts){
    if (!ts) return '';
    var s = Math.max(0, Math.round(ts - Date.now() / 1000));
    if (s <= 0) return '即将恢复';
    if (s < 3600) return Math.round(s / 60) + ' 分钟后恢复';
    if (s < 86400) return Math.floor(s / 3600) + ' 小时 ' + Math.round((s % 3600) / 60) + ' 分后恢复';
    return Math.floor(s / 86400) + ' 天 ' + Math.round((s % 86400) / 3600) + ' 小时后恢复';
  }

  function setStatus(kind, text){
    var dot = $('#dot');
    dot.className = 'dot' + (kind === 'ok' ? ' ok' : kind === 'error' ? ' err' : '');
    $('#status').textContent = text;
  }
  function touchUpdated(){
    var now = new Date().toLocaleTimeString('zh-CN', {hour12:false});
    $('#updated').textContent = '更新于 ' + now;
    $('#foot-upd').textContent = now;
  }

  async function api(path, opts){
    opts = opts || {};
    opts.headers = Object.assign({}, authHeaders(), {'Content-Type':'application/json'}, opts.headers || {});
    var res = await fetch(path, opts);
    if (res.status === 401) { showLogin('密码不正确，请重新输入'); throw new Error('unauthorized'); }
    return res.json();
  }

  /* ---------- navigation ---------- */
  var PAGE_META = {
    overview: ['概览', '实时用量与成本'],
    catalog: ['模型与计费', '官方 Go 套餐价目表 · 定时同步，可手动刷新'],
    pool: ['账户池', '多个 $1 账号聚合，按顺序用完一个切下一个'],
    guide: ['导入与首登指引', '新 $1 账号从浏览器登录到进入账户池的完整步骤'],
    requests: ['最近请求', '最新 100 条请求明细']
  };
  function go(page){
    STATE.page = page;
    $$('#nav button').forEach(function(b){ b.classList.toggle('on', b.dataset.p === page); });
    ['overview','catalog','pool','guide','requests'].forEach(function(p){
      $('#page-' + p).hidden = (p !== page);
    });
    $('#page-title').textContent = PAGE_META[page][0];
    $('#page-sub').textContent = PAGE_META[page][1];
    var actions = '';
    if (page === 'catalog') actions = '<button type="button" class="btn" id="cat-refresh">立即刷新</button>';
    if (page === 'pool') actions = '<button type="button" class="btn" id="pool-refresh-all">全部刷新额度</button>';
    $('#head-actions').innerHTML = actions;
    if (page === 'catalog') { $('#cat-refresh').addEventListener('click', refreshCatalog); }
    if (page === 'pool') { $('#pool-refresh-all').addEventListener('click', refreshAllQuotas); }
    if (page === 'overview') loadOverview();
    if (page === 'catalog') loadCatalog();
    if (page === 'pool') loadPool();
    if (page === 'requests') loadRecent();
  }

  /* ---------- overview ---------- */
  function kpi(label, value, cls, sub){
    return '<div class="kpi"><div class="kpi-label">' + esc(label) + '</div>' +
      '<div class="kpi-value ' + (cls || '') + '">' + value + '</div>' +
      '<div class="kpi-sub">' + esc(sub || '') + '</div></div>';
  }
  async function loadOverview(){
    try {
      var s = await api('/api/stats?range=' + encodeURIComponent(STATE.range));
      var total = (s.success || 0) + (s.errors || 0);
      var rate = total ? Math.round(100 * s.success / total) : 100;
      var rateCls = rate >= 99 ? 'ok' : rate >= 90 ? 'warn' : 'bad';
      $('#kpis').innerHTML =
        kpi('请求数', fmtN(s.requests) || '0') +
        kpi('成功率', rate + '%', rateCls, total ? ('失败 ' + (s.errors || 0) + ' 次') : '') +
        kpi('平均延迟', (s.avg_latency_ms || 0) + ' ms') +
        kpi('总成本', fmtC(s.cost_usd)) +
        kpi('输入 tokens', fmtN(s.input_tokens)) +
        kpi('输出 tokens', fmtN(s.output_tokens)) +
        kpi('缓存命中率', s.cache_hit_rate == null ? '-' : s.cache_hit_rate + '%') +
        kpi('推理 tokens', fmtN(s.reasoning_tokens));
      $('#models tbody').innerHTML = (s.models || []).map(function(m){
        return '<tr>' +
          '<td class="mono">' + esc(m.model) + '</td>' +
          '<td class="num">' + fmtN(m.requests) + '</td>' +
          '<td class="num ' + (m.errors ? 'danger' : 'muted') + '">' + fmtN(m.errors) + '</td>' +
          '<td class="num">' + fmtN(m.input) + '</td>' +
          '<td class="num">' + fmtN(m.output) + '</td>' +
          '<td class="num">' + (m.cache_hit_rate == null ? '-' : m.cache_hit_rate + '%') + '</td>' +
          '<td class="num">' + fmtN(m.reasoning) + '</td>' +
          '<td class="num">' + fmtC(m.cost_usd) + '</td>' +
          '</tr>';
      }).join('') || '<tr><td colspan="8" class="empty">暂无数据</td></tr>';
      setStatus('ok', '运行中');
      touchUpdated();
    } catch (e) {
      setStatus('error', '连接失败');
    }
  }

  /* ---------- catalog ---------- */
  async function loadCatalog(){
    try {
      var c = await api('/api/catalog');
      STATE.catalog = c;
      renderCatalog(c);
      setStatus('ok', '运行中');
      touchUpdated();
    } catch (e) {
      setStatus('error', '连接失败');
    }
  }
  async function refreshCatalog(){
    var btn = $('#cat-refresh');
    if (btn) { btn.disabled = true; btn.textContent = '抓取中…'; }
    try {
      var r = await api('/api/catalog/refresh', {method:'POST', body:'{}'});
      if (r.catalog) { STATE.catalog = r.catalog; renderCatalog(r.catalog); }
      if (!r.result || !r.result.ok) { setStatus('error', '同步失败: ' + (r.result && r.result.error || '未知错误')); }
    } catch (e) { setStatus('error', '同步失败'); }
    if (btn) { btn.disabled = false; btn.textContent = '立即刷新'; }
  }
  function renderCatalog(c){
    var sync = $('#cat-sync');
    if (!c || !c.synced_at) {
      sync.innerHTML = '<span class="dot err"></span><span>尚未成功同步' +
        (c && c.error ? '：<span class="err-txt">' + esc(c.error) + '</span>' : '') + '</span>';
    } else {
      var html = '<span class="dot ' + (c.ok ? 'ok' : 'err') + '"></span>' +
        '<span>最近同步：<b>' + esc(fmtTime(c.synced_at)) + '</b></span>' +
        '<span>· 共 ' + c.count + ' 个模型</span>' +
        '<span>· 来源 <a class="link" href="' + esc(c.sources.models) + '" target="_blank" rel="noopener">docs/plans/go</a></span>';
      if (!c.ok && c.error) html += '<span class="err-txt">上次失败：' + esc(c.error) + '</span>';
      sync.innerHTML = html;
    }
    var p = c.plan || {};
    $('#cat-rules').innerHTML =
      '<div class="rule"><div class="rule-label">套餐价</div><div class="rule-val">' + fmtP(p.price_usd) + '<span style="font-size:12px;color:var(--label-2);font-weight:500"> / 月</span></div></div>' +
      '<div class="rule"><div class="rule-label">月额度</div><div class="rule-val">' + fmtP(p.monthly_usd) + '</div></div>' +
      '<div class="rule"><div class="rule-label">5 小时滚动窗口上限</div><div class="rule-val">' + fmtP(p.five_hour_usd) + '</div></div>' +
      '<div class="rule"><div class="rule-label">每周滚动窗口上限</div><div class="rule-val">' + fmtP(p.weekly_usd) + '</div></div>';

    var deals = c.deals || [];
    $('#cat-deals').innerHTML = deals.length ? deals.map(function(d){
      return '<div class="deal-row"><b>' + esc(d.slug) + '</b><span>' + esc(d.desc) + '</span></div>';
    }).join('') : '<span class="hint">当前无活动</span>';

    $('#cat-count-head').textContent = 'Go 套餐可用模型（' + c.count + '）';
    $('#cat-table tbody').innerHTML = (c.models || []).map(function(m){
      var badges = '';
      if (m.free) badges += '<span class="pill free">免费</span>';
      if (m.deal) badges += '<span class="pill deal">Deal</span>';
      var note = m.note ? '<span class="sub">' + esc(m.note) + '</span>' : '';
      var priceLit = m.free ? '免费' : fmtP(m.input_usd);
      return '<tr>' +
        '<td><span>' + esc(m.name) + '</span>' + badges + note + '</td>' +
        '<td>' + esc(m.context || '—') + '</td>' +
        '<td class="num">' + (m.intelligence == null ? '—' : m.intelligence) + '</td>' +
        '<td class="num">' + (m.free ? '免费' : fmtP(m.input_usd)) + '</td>' +
        '<td class="num">' + (m.free ? '免费' : fmtP(m.output_usd)) + '</td>' +
        '<td class="num">' + (m.free ? '免费' : fmtP(m.cache_read_usd)) + '</td>' +
        '<td class="num">' + (m.free ? '免费' : fmtP(m.cache_write_usd)) + '</td>' +
        '<td style="white-space:normal;max-width:230px;font-size:12.5px;color:var(--label-2)">' + esc(m.caps || '—') + '</td>' +
        '</tr>';
    }).join('') || '<tr><td colspan="8" class="empty">暂无数据，点右上角「立即刷新」</td></tr>';
  }

  /* ---------- pool ---------- */
  function statusBadge(a){
    var map = {
      active: ['ok', '可用'],
      cooling: ['warn', '冷却中'],
      depleted: ['bad', '额度用完'],
      invalid: ['bad', '失效'],
      disabled: ['gray', '已停用']
    };
    var it = map[a.status] || ['gray', a.status];
    var html = '<span class="badge ' + it[0] + '">' + it[1] + '</span>';
    var sub = '';
    if (a.status_reason) sub += esc(a.status_reason) + '<br>';
    if (a.status === 'cooling' && a.resume_at && a.resume_at * 1000 > Date.now()) sub += esc(countdown(a.resume_at));
    if (a.status === 'depleted' && a.resume_at) sub += '恢复 ' + esc(fmtHM(a.resume_at));
    if (sub) html += '<span class="sub">' + sub + '</span>';
    return html;
  }
  function windowCell(w){
    if (!w || w.cap == null) return '<span class="muted">—</span>';
    var used = w.used == null ? 0 : Number(w.used);
    var pct = w.cap ? Math.min(100, Math.round(100 * used / w.cap)) : 0;
    var html = '$' + parseFloat(used.toFixed(2)) + ' / $' + parseFloat(Number(w.cap).toFixed(2)) + '';
    var sub = '剩 $' + parseFloat(Number(w.remaining == null ? 0 : w.remaining).toFixed(2)) + ' · ' + pct + '%';
    if (w.reset_at && w.reset_at * 1000 > Date.now()) sub += '<br>重置 ' + esc(fmtHM(w.reset_at));
    return html + '<span class="sub">' + sub + '</span>';
  }
  async function loadPool(){
    try {
      var r = await api('/api/accounts');
      STATE.accounts = r.accounts || [];
      renderPool(r);
      setStatus('ok', '运行中');
      touchUpdated();
    } catch (e) {
      setStatus('error', '连接失败');
    }
  }
  function renderPool(r){
    var list = r.accounts || [];
    var cnt = {active:0, cooling:0, depleted:0, invalid:0, disabled:0};
    var nextResume = null;
    list.forEach(function(a){
      cnt[a.status] = (cnt[a.status] || 0) + 1;
      if ((a.status === 'cooling' || a.status === 'depleted') && a.resume_at && (!nextResume || a.resume_at < nextResume)) nextResume = a.resume_at;
    });
    $('#pool-nav-dot').hidden = !(cnt.cooling + cnt.depleted + cnt.invalid > 0);
    $('#pool-chips').innerHTML =
      '<span class="chip"><span class="dot ok"></span>可用 <b>' + cnt.active + '</b></span>' +
      '<span class="chip"><span class="dot" style="background:var(--orange-bright)"></span>冷却/用完 <b>' + (cnt.cooling + cnt.depleted) + '</b></span>' +
      '<span class="chip"><span class="dot err"></span>失效 <b>' + cnt.invalid + '</b></span>' +
      '<span class="chip">停用 <b>' + cnt.disabled + '</b></span>' +
      (nextResume ? '<span class="chip">最近恢复 <b>' + esc(fmtHM(nextResume)) + '</b></span>' : '');
    $('#pool-table tbody').innerHTML = list.map(function(a){
      var u = a.usage || {requests:0, ok:0};
      var fail = Math.max(0, (u.requests || 0) - (u.ok || 0));
      var fh = a.five_hour || {}, wk = a.weekly || {};
      var opBtn = a.status === 'disabled'
        ? '<button type="button" class="btn small" data-act="enable" data-id="' + a.id + '">启用</button>'
        : '<button type="button" class="btn small" data-act="disable" data-id="' + a.id + '">停用</button>';
      return '<tr>' +
        '<td><span>' + esc(a.name) + '</span>' +
          (a.plan_id ? '<span class="pill">' + esc(a.plan_id.replace('individual-', '')) + '</span>' : '') +
          '<span class="sub">' + esc(a.email || '无邮箱') + '</span>' +
          '<span class="sub mono">' + esc(a.key) + '</span></td>' +
        '<td>' + statusBadge(a) + '</td>' +
        '<td class="num">' + (a.monthly_credits == null ? '—' : '$' + parseFloat(Number(a.monthly_credits).toFixed(2))) +
          (a.quota_updated_at ? '<span class="sub">' + esc(fmtTime(a.quota_updated_at)) + '</span>' : '') + '</td>' +
        '<td class="num">' + windowCell(fh) + '</td>' +
        '<td class="num">' + windowCell(wk) + '</td>' +
        '<td>' + (a.period_end ? esc(fmtDate(a.period_end)) : '—') + '</td>' +
        '<td class="num">' + fmtN(u.requests) + (fail ? ' / <span style="color:var(--red)">' + fail + '</span>' : ' / 0') + '</td>' +
        '<td>' + (a.last_used_at ? esc(fmtTime(a.last_used_at)) : '<span class="muted">从未</span>') + '</td>' +
        '<td><span class="ops">' +
          '<button type="button" class="btn small" data-act="refresh" data-id="' + a.id + '">刷新</button>' +
          opBtn +
          '<button type="button" class="btn small danger" data-act="delete" data-id="' + a.id + '">删除</button>' +
        '</span></td>' +
        '</tr>';
    }).join('') || '<tr><td colspan="9" class="empty">还没有账号，按「导入与首登指引」拿一个 API key 加进来</td></tr>';
  }
  async function refreshAllQuotas(){
    var btn = $('#pool-refresh-all');
    if (btn) { btn.disabled = true; btn.textContent = '刷新中…'; }
    try {
      var r = await api('/api/accounts/refresh', {method:'POST', body:'{}'});
      if (r.accounts) { STATE.accounts = r.accounts; renderPool({accounts: r.accounts}); }
    } catch (e) { setStatus('error', '刷新失败'); }
    if (btn) { btn.disabled = false; btn.textContent = '全部刷新额度'; }
  }
  async function poolAction(id, act){
    if (act === 'delete' && !confirm('确定要从账户池删除这个账号？')) return;
    try {
      var res = await api('/api/accounts/action', {method:'POST', body: JSON.stringify({id: Number(id), action: act})});
      if (!res.result || !res.result.ok) { alert((res.result && res.result.error) || '操作失败'); }
      if (res.accounts) { STATE.accounts = res.accounts; renderPool({accounts: res.accounts}); }
    } catch (e) { setStatus('error', '操作失败'); }
  }
  async function addAccounts(){
    var btn = $('#add-btn'), msg = $('#add-msg');
    var raw = ($('#add-keys').value || '').trim();
    if (!raw) { msg.className = 'form-msg bad'; msg.textContent = '请先粘贴 API key'; return; }
    btn.disabled = true; btn.textContent = '校验中…';
    msg.className = 'form-msg'; msg.textContent = '';
    try {
      var r = await api('/api/accounts/import', {method:'POST', body: JSON.stringify({keys: raw})});
      var okN = 0, errs = [];
      (r.results || []).forEach(function(x){
        if (x.ok) okN++; else errs.push((x.key_tail ? '…' + x.key_tail + ' ' : '') + (x.error || '失败'));
      });
      if (r.accounts) { STATE.accounts = r.accounts; renderPool({accounts: r.accounts}); }
      if (errs.length) { msg.className = 'form-msg bad'; msg.textContent = '成功 ' + okN + ' 个；失败：' + errs.join('；'); }
      else { msg.className = 'form-msg ok'; msg.textContent = '已加入 ' + okN + ' 个账号'; $('#add-keys').value = ''; }
    } catch (e) {
      msg.className = 'form-msg bad'; msg.textContent = '请求失败';
    }
    btn.disabled = false; btn.textContent = '校验并加入账户池';
  }

  /* ---------- recent ---------- */
  async function loadRecent(){
    try {
      var r = await api('/api/recent?limit=100');
      $('#recent tbody').innerHTML = (r.rows || []).map(function(x){
        var t = new Date(x.ts * 1000).toLocaleString('zh-CN', {hour12:false});
        var ok = x.status < 400;
        return '<tr>' +
          '<td class="muted">' + esc(t) + '</td>' +
          '<td>' + esc(x.account || '—') + '</td>' +
          '<td class="mono">' + esc(x.model) + '</td>' +
          '<td><span class="badge ' + (ok ? 'ok' : 'bad') + '">' + esc(x.status) + '</span></td>' +
          '<td class="muted">' + (x.transport === 'cli' ? 'CLI' : 'HTTP') + '</td>' +
          '<td class="num">' + fmtN(x.input) + '</td>' +
          '<td class="num">' + fmtN(x.output) + '</td>' +
          '<td class="num">' + fmtN(x.cached) + '</td>' +
          '<td class="num muted">' + (x.latency_ms == null ? '-' : x.latency_ms + ' ms') + '</td>' +
          '<td class="err" title="' + esc(x.error) + '">' + esc(x.error || '') + '</td>' +
          '</tr>';
      }).join('') || '<tr><td colspan="10" class="empty">暂无请求</td></tr>';
      setStatus('ok', '运行中');
      touchUpdated();
    } catch (e) {
      setStatus('error', '连接失败');
    }
  }

  /* ---------- login & events ---------- */
  function showLogin(msg){
    $('#login').style.display = 'flex';
    $('#lerr').textContent = msg || '';
    setTimeout(function(){ $('#lkey').focus(); }, 40);
  }
  function hideLogin(){ $('#login').style.display = 'none'; $('#lerr').textContent = ''; }
  function doLogin(){
    var k = $('#lkey').value.trim();
    if (!k) { $('#lerr').textContent = '请输入网关密码'; return; }
    localStorage.setItem('cc_key', k);
    hideLogin(); go(STATE.page);
  }

  $$('#nav button').forEach(function(b){ b.addEventListener('click', function(){ go(b.dataset.p); }); });
  $$('#ranges button').forEach(function(b){
    b.addEventListener('click', function(){
      $$('#ranges button').forEach(function(x){ x.classList.remove('on'); });
      b.classList.add('on');
      STATE.range = b.dataset.r;
      loadOverview();
    });
  });
  $('#add-btn').addEventListener('click', addAccounts);
  $('#pool-table').addEventListener('click', function(ev){
    var btn = ev.target.closest('button[data-act]');
    if (btn) poolAction(btn.dataset.id, btn.dataset.act);
  });
  $('#login-btn').addEventListener('click', doLogin);
  $('#lkey').addEventListener('keydown', function(e){ if (e.key === 'Enter') doLogin(); });
  setInterval(function(){
    if (!$('#auto') || !$('#auto').checked || $('#login').style.display === 'flex') return;
    if (STATE.page === 'overview') loadOverview();
    else if (STATE.page === 'requests') loadRecent();
    else if (STATE.page === 'pool') loadPool();
  }, 5000);
  document.addEventListener('DOMContentLoaded', function(){
    if (!localStorage.getItem('cc_key')) showLogin('');
    else go('overview');
  });
  if (document.readyState !== 'loading') {
    if (!localStorage.getItem('cc_key')) showLogin('');
    else go('overview');
  }
})();
</script>
</body>
</html>
"""


def _chain_first(first, gen):
    """Yield the already-consumed first item, then the rest of the stream."""
    if first is not None:
        yield first
    yield from gen


def _cli_tokens_today():
    """Today's cli-transport token spend, cached for 60s."""
    day = time.strftime("%Y-%m-%d")
    now = time.time()
    if _cli_spend["day"] == day and now - _cli_spend["ts"] < 60:
        return _cli_spend["tok"]
    tok = 0
    try:
        c = sqlite3.connect(DB_PATH, timeout=5)
        start = time.mktime(time.strptime(day, "%Y-%m-%d"))
        row = c.execute(
            "SELECT COALESCE(SUM(COALESCE(input_tokens,0)+COALESCE(output_tokens,0)),0) "
            "FROM usage WHERE transport='cli' AND ts>=?", (start,)).fetchone()
        tok = int(row[0] or 0)
        c.close()
    except sqlite3.Error:
        tok = 0
    _cli_spend.update(day=day, tok=tok, ts=now)
    return tok


def pick_transport(body, auth_header):
    """Decide per request: 'cli' (real CLI) or 'http' (hand-built envelope).

    - requests carrying tools always go http (CLI cannot carry client tools)
    - CMD_CODE_TRANSPORT=http / cli force one path
    - auto: a deterministic share of tool-free requests, capped by daily tokens
    """
    if body.get("tools"):
        return "http"
    if TRANSPORT == "http":
        return "http"
    if TRANSPORT == "cli":
        return "cli"
    if CLI_SHARE <= 0:
        return "http"
    key = _keyhash16(auth_header) + "|" + "|".join(
        str(m.get("role")) + ":" + _text_of(m.get("content"))[:120]
        for m in (body.get("messages") or [])[-2:])
    bucket = int(hashlib.sha256(key.encode()).hexdigest()[:8], 16) % 1000
    if bucket >= int(CLI_SHARE * 1000):
        return "http"
    if CLI_DAILY_TOKENS > 0 and _cli_tokens_today() >= CLI_DAILY_TOKENS:
        return "http"
    with _INFLIGHT_LOCK:
        if CLI_MAX_INFLIGHT > 0 and CLI_INFLIGHT["n"] >= CLI_MAX_INFLIGHT:
            return "http"
    return "cli"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        log(fmt % args)

    def _json(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _key_ok(self):
        """Gateway key check (for VPS exposure). A client-supplied user_
        token always passes through as upstream auth instead."""
        if not PROXY_KEY:
            return True
        a = self.headers.get("Authorization", "")
        if a == "Bearer " + PROXY_KEY:
            return True
        if a.lower().startswith("bearer user_"):
            return True
        q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return q.get("key", [""])[0] == PROXY_KEY

    def _auth_and_acct(self):
        """Return (auth_header, pool_account_or_None).

        Pool mode: pick the first usable account (fill-first) and bind the
        request to it. Legacy mode (no enabled accounts): fall back to
        CMD_CODE_TOKEN, or pass a client-supplied user_ token through."""
        if POOL_ENABLED and pool_has_any():
            acct = acquire_account()
            return "Bearer " + acct["api_key"], acct
        if TOKEN:
            return "Bearer " + TOKEN, None
        a = self.headers.get("Authorization", "")
        return (a if a.lower().startswith("bearer user_") else ""), None

    def do_GET(self):
        p = urllib.parse.urlparse(self.path).path.rstrip("/") or "/"
        if p == "/dashboard":
            body = DASHBOARD_HTML.replace("__APP_VERSION__", APP_VERSION).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if p in ("/api/stats", "/api/recent", "/v1/models", "/models",
                 "/api/accounts", "/api/catalog",
                 "/healthz", "/v1/healthz"):
            # healthz from the machine itself is always allowed (monitoring)
            if p in ("/healthz", "/v1/healthz") and self.client_address[0] in ("127.0.0.1", "::1"):
                pass
            elif not self._key_ok():
                self._json(401, {"error": {"message":
                    "invalid gateway key (set CMD_CODE_KEY server-side; "
                    "send it as Bearer or ?key=)"}})
                return
            if p == "/api/stats":
                rng = urllib.parse.parse_qs(
                    urllib.parse.urlparse(self.path).query).get(
                    "range", ["all"])[0]
                self._json(200, REC.stats(
                    rng if rng in ("today", "24h", "7d", "month",
                                   "lastmonth", "all") else "all"))
            elif p == "/api/recent":
                try:
                    lim = int(urllib.parse.parse_qs(
                        urllib.parse.urlparse(self.path).query).get(
                        "limit", ["50"])[0])
                except ValueError:
                    lim = 50
                self._json(200, {"rows": REC.recent(max(1, min(lim, 500)))})
            elif p == "/api/accounts":
                self._json(200, {"accounts": list_accounts(), "now": time.time(),
                                 "pool_enabled": POOL_ENABLED,
                                 "min_monthly": MIN_MONTHLY_CREDITS})
            elif p == "/api/catalog":
                self._json(200, catalog_state())
            elif p in ("/v1/models", "/models"):
                now = int(time.time())
                self._json(200, {"object": "list", "data": [
                    {"id": m, "object": "model", "created": now,
                     "owned_by": "command-code"} for m in MODELS]})
            else:
                db_ok = True
                try:
                    _c = REC._conn()
                    _c.execute("SELECT 1 FROM usage LIMIT 1")
                    _c.close()
                except sqlite3.Error:
                    db_ok = False
                self._json(200, {"ok": True, "upstream": UPSTREAM,
                                 "version_header": VERSION,
                                 "app_version": APP_VERSION, "transport": TRANSPORT,
                                 "latest_version": latest_github_version(),
                                 "token_set": bool(TOKEN),
                                 "gateway_key_required": bool(PROXY_KEY),
                                 "db": DB_PATH, "db_writable": db_ok})
        else:
            self._json(404, {"error": {"message": "not found: " + p}})

    def _handle_admin_post(self, p):
        if not self._key_ok():
            self._json(401, {"error": {"message": "invalid gateway key"}})
            return
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
            if not isinstance(body, dict):
                body = {}
        except ValueError:
            self._json(400, {"error": {"message": "invalid JSON body"}})
            return
        if p == "/api/catalog/refresh":
            res = sync_catalog()
            self._json(200, {"result": res, "catalog": catalog_state()})
            return
        if p == "/api/accounts/import":
            keys = body.get("keys") or body.get("key") or ""
            items = [x for x in re.split(r"[\s,;]+", str(keys)) if x.strip()]
            if not items:
                self._json(400, {"error": {"message": "no key supplied"}})
                return
            results = []
            for k in items[:20]:
                r = import_account(k)
                r["key_tail"] = str(k).strip()[-4:]
                results.append(r)
            self._json(200, {"results": results, "accounts": list_accounts()})
            return
        if p == "/api/accounts/action":
            res = account_action(body.get("id"), str(body.get("action") or ""))
            self._json(200 if res.get("ok") else 400,
                       {"result": res, "accounts": list_accounts()})
            return
        if p == "/api/accounts/refresh":
            c = _db()
            ids = [r[0] for r in c.execute(
                "SELECT id FROM accounts WHERE status NOT IN ('disabled','invalid')").fetchall()]
            c.close()
            errs = []
            for i in ids:
                try:
                    refresh_account_quota(i)
                except Exception as e:  # noqa: BLE001
                    errs.append({"id": i, "error": _redact(str(e))[:120]})
            self._json(200, {"ok": True, "refreshed": len(ids), "errors": errs,
                             "accounts": list_accounts()})
            return
        self._json(404, {"error": {"message": "not found: " + p}})

    def do_POST(self):
        p = urllib.parse.urlparse(self.path).path.rstrip("/")
        if p.startswith("/api/"):
            self._handle_admin_post(p)
            return
        if p not in ("/v1/chat/completions", "/chat/completions"):
            self._json(404, {"error": {"message": "not found: " + p}})
            return
        if not self._key_ok():
            self._json(401, {"error": {"message":
                "invalid gateway key. Find yours on the server: cat /etc/cc-go-proxy.env (line CMD_CODE_KEY=...), then send header: Authorization: Bearer <gateway key>"}})
            return
        started = time.monotonic()
        client = self.client_address[0]
        ctx = {"model": "unknown", "label": None, "stream": False}

        def _record(status, finish=None, usage=None, cost=None,
                    error=None, session=None, rmodel=None):
            u = usage or {}
            REC.record(ts=time.time(), model=rmodel or ctx["model"], status=status,
                       stream=1 if ctx["stream"] else 0,
                       input_tokens=u.get("inputTokens"),
                       output_tokens=u.get("outputTokens"),
                       cached_tokens=u.get("cachedInputTokens"),
                       reasoning_tokens=u.get("reasoningTokens"),
                       cost_usd=cost,
                       latency_ms=int((time.monotonic() - started) * 1000),
                       finish=finish, error=(error or "")[:300] or None,
                       client=client, session=session,
                       transport=ROUTE["used"], account=ctx["label"])

        try:
            n = int(self.headers.get("Content-Length") or 0)
            raw_body = self.rfile.read(n) or b"{}"
            body = json.loads(raw_body)
            if not isinstance(body, dict):
                raise ValueError("body must be a JSON object")
        except ValueError:
            _record(400, error="invalid JSON body", rmodel="unknown")
            self._json(400, {"error": {"message": "invalid JSON body"}})
            return

        model = canonical_model(body.get("model") or DEFAULT_MODEL)
        body["model"] = model
        want_stream = bool(body.get("stream"))
        ctx["model"] = model
        ctx["stream"] = want_stream
        cid = "chatcmpl-" + uuid.uuid4().hex[:24]
        created = int(time.time())
        log("req", model, "stream=%s" % want_stream)

        acct = None
        attempts = 0
        first = None
        collected = None
        try:
            while True:
                try:
                    auth, acct = self._auth_and_acct()
                except NoAccountAvailable as e:
                    _record(503, error=str(e))
                    payload = json.dumps({"error": {"message": str(e),
                        "type": "no_account", "code": 503}}).encode()
                    wait = 60
                    if e.retry_after:
                        wait = max(1, int(e.retry_after - time.time()))
                    self.send_response(503)
                    self.send_header("Retry-After", str(min(wait, 3600)))
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                if not auth:
                    _record(401, error="no API key configured")
                    self._json(401, {"error": {"message":
                        "no API key: set CMD_CODE_TOKEN env or send "
                        "Authorization: Bearer user_..."}})
                    return
                ctx["label"] = acct_label_of(acct) if acct else "env"
                route = pick_transport(body, auth)
                ROUTE["used"] = route
                gen = (run_generate_cli(body, auth) if route == "cli"
                       else run_generate(body, auth))
                try:
                    if want_stream:
                        try:
                            first = next(gen)
                        except StopIteration:
                            first = ("done", {"toolcalls": {}, "usage": None,
                                              "finish": "stop"})
                    else:
                        collected = self._collect_buffered(gen)
                    break
                except UpstreamError as e:
                    can_retry = (acct is not None and attempts < POOL_FAILOVER_MAX
                                 and e.status in (401, 402, 429))
                    if acct is not None:
                        if e.status in (401, 402, 429):
                            mark_account_failure(acct, e.status, e.message)
                        release_account(acct["id"])
                        acct = None
                    if can_retry:
                        attempts += 1
                        log("pool failover status=%s attempt=%d" % (e.status, attempts))
                        continue
                    raise
                except BaseException:
                    if acct is not None:
                        release_account(acct["id"])
                        acct = None
                    raise
            try:
                if want_stream:
                    self._stream_response(gen, first, cid, created, model, _record)
                else:
                    self._send_buffered(collected, cid, created, model, _record)
            except UpstreamError as e:
                if acct is not None and e.status in (401, 402, 429):
                    mark_account_failure(acct, e.status, e.message)
                raise
            finally:
                if acct is not None:
                    touch_account(acct["id"])
                    release_account(acct["id"])
                    acct = None
        except UpstreamBusy as e:
            _record(503, error=str(e))
            self.send_response(503)
            self.send_header("Retry-After", "2")
            eb = json.dumps({"error": {"message": str(e),
                "type": "busy", "code": 503}}).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(eb)))
            self.end_headers()
            self.wfile.write(eb)
        except UpstreamError as e:
            _record(e.status if e.status >= 400 else 502, error=e.message)
            self._json(e.status if e.status >= 400 else 502,
                       {"error": {"message": e.message, "type": "upstream_error",
                                  "code": e.status}})
        except (BrokenPipeError, ConnectionResetError):
            log("client disconnected")
        except Exception as e:  # noqa: BLE001
            log("internal error:", repr(e))
            _record(500, error=repr(e))
            try:
                self._json(500, {"error": {"message": repr(e)}})
            except Exception:  # noqa: BLE001
                pass
        finally:
            if acct is not None:
                release_account(acct["id"])

    def _start_stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

    def _chunk(self, data: bytes):
        self.wfile.write(("%X\r\n" % len(data)).encode() + data + b"\r\n")
        self.wfile.flush()

    def _end_stream(self):
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def _sse(self, payload: dict):
        self._chunk(b"data: " + json.dumps(payload).encode() + b"\n\n")

    def _stream_response(self, gen, first, cid, created, model, rec):
        self._start_stream()
        base = {"id": cid, "object": "chat.completion.chunk",
                "created": created, "model": model}
        self._sse({**base, "choices": [{"index": 0,
                   "delta": {"role": "assistant", "content": ""},
                   "finish_reason": None}]})
        final = None
        for kind, item in _chain_first(first, gen):
            if kind == "text":
                self._sse({**base, "choices": [{"index": 0,
                           "delta": {"content": item}, "finish_reason": None}]})
            elif kind == "reasoning":
                self._sse({**base, "choices": [{"index": 0,
                           "delta": {"reasoning_content": item},
                           "finish_reason": None}]})
            elif kind == "tool_start":
                self._sse({**base, "choices": [{"index": 0, "delta": {
                    "tool_calls": [{"index": item["index"], "id": item["id"],
                                    "type": "function",
                                    "function": {"name": item["name"],
                                                 "arguments": ""}}]},
                    "finish_reason": None}]})
            elif kind == "done":
                final = item
                for tc in item["toolcalls"].values():
                    if tc["args"]:
                        self._sse({**base, "choices": [{"index": 0, "delta": {
                            "tool_calls": [{"index": tc["index"],
                                            "function": {"arguments": tc["args"]}}]},
                            "finish_reason": None}]})
        fr = (final or {}).get("finish", "stop")
        last = {**base, "choices": [{"index": 0, "delta": {},
                                     "finish_reason": "tool_calls"
                                     if fr == "tool-calls" else fr}]}
        u = openai_usage((final or {}).get("usage"))
        if u:
            last["usage"] = u
        self._sse(last)
        self._chunk(b"data: [DONE]\n\n")
        self._end_stream()
        rec(200, finish=fr, usage=(final or {}).get("usage"),
            cost=(final or {}).get("cost"),
            session=(final or {}).get("session"))
        log("done stream", model, fr)

    def _collect_buffered(self, gen):
        text, reasoning, final = [], [], None
        for kind, item in gen:
            if kind == "text":
                text.append(item)
            elif kind == "reasoning":
                reasoning.append(item)
            elif kind == "done":
                final = item
        return text, reasoning, final

    def _send_buffered(self, collected, cid, created, model, rec):
        text, reasoning, final = collected
        final = final or {"usage": None, "finish": "stop", "toolcalls": {},
                          "cost": None, "session": None}
        fr = final["finish"]
        msg = {"role": "assistant", "content": "".join(text)}
        if reasoning:
            msg["reasoning_content"] = "".join(reasoning)
        tool_calls = [{"id": tc["id"], "type": "function",
                       "function": {"name": tc["name"], "arguments": tc["args"]}}
                      for tc in final["toolcalls"].values()]
        if tool_calls:
            msg["tool_calls"] = tool_calls
        out = {"id": cid, "object": "chat.completion", "created": created,
               "model": model,
               "choices": [{"index": 0, "message": msg,
                            "finish_reason": "tool_calls"
                            if fr == "tool-calls" else fr}],
               "usage": openai_usage(final["usage"])
               or {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}}
        self._json(200, out)
        rec(200, finish=fr, usage=final.get("usage"), cost=final.get("cost"),
            session=final.get("session"))
        log("done buffered", model, fr)


if __name__ == "__main__":
    try:  # keep the usage DB private where the OS honors file modes
        os.chmod(DB_PATH, 0o600)
    except OSError:
        pass
    try:
        _c = REC._conn()
        _c.execute("INSERT INTO usage (ts, model, status) VALUES (?, 'startup-probe', 0)",
                   (time.time(),))
        _c.commit()
        _c.execute("DELETE FROM usage WHERE model='startup-probe'")
        _c.commit()
        _c.close()
        log("db write probe OK:", DB_PATH)
    except sqlite3.Error as e:
        log("!! DB NOT WRITABLE:", DB_PATH, "|", e)
        log("!! usage dashboard will stay EMPTY. Fix permissions or set CMD_CODE_DB.")
        sys.exit(1)
    if HOST == "0.0.0.0" and not PROXY_KEY:
        log("WARNING: binding 0.0.0.0 without CMD_CODE_KEY - the gateway is "
            "OPEN. Set CMD_CODE_KEY before exposing to the internet.")
    start_pool_worker()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    log("listening on http://%s:%d  (dashboard: /dashboard)  ->  %s/alpha/generate"
        % (HOST, PORT, UPSTREAM))
    log("api key %s | gateway key %s | version header %s | db %s | curl %s"
        % ("set" if TOKEN else "NOT SET",
           "required" if PROXY_KEY else "open",
           VERSION, DB_PATH, CURL))
    srv.serve_forever()
