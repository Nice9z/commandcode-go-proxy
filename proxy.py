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

APP_VERSION = "0.3.5"          # keep in sync with the latest GitHub Release tag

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


def run_generate_cli(openai_body, auth_header):
    """Same event contract as run_generate(), but the upstream is the real CLI."""
    model = canonical_model(openai_body.get("model"))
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
        try:
            c.execute("ALTER TABLE usage ADD COLUMN transport TEXT")
        except sqlite3.OperationalError:
            pass
        c.execute("CREATE INDEX IF NOT EXISTS ix_usage_ts ON usage(ts)")
        c.execute("CREATE INDEX IF NOT EXISTS ix_usage_model ON usage(model)")
        return c

    def record(self, **kw):
        cols = ("ts model status stream input_tokens output_tokens "
                "cached_tokens reasoning_tokens cost_usd latency_ms finish "
                "error client session transport").split()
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
                    "cost_usd, latency_ms, finish, error, client, transport "
                    "FROM usage ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
                c.close()
            return [{"ts": r[0], "model": r[1], "status": r[2],
                     "transport": r[13],
                     "stream": bool(r[3]), "input": r[4] or 0,
                     "output": r[5] or 0, "cached": r[6] or 0,
                     "reasoning": r[7] or 0,
                     "cost_usd": round(r[8], 6) if r[8] is not None else None,
                     "latency_ms": r[9], "finish": r[10],
                     "error": r[11], "client": r[12]} for r in rows]
        except sqlite3.Error as e:
            return [{"error": str(e)}]


REC = Recorder()


# --------------------------------------------------------------------- server
DASHBOARD_HTML = """<!doctype html>
<html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Command Code 看板</title>
<style>
:root{
  --md-primary:#6750A4;--md-on-primary:#fff;--md-primary-c:#EADDFF;
  --md-surface:#FEF7FF;--md-surface-c:#F3EDF7;--md-bg:#F7F2FA;
  --md-on:#1D1B20;--md-on-var:#49454F;--md-outline:#CAC4D0;
  --md-ok:#386A20;--md-ok-c:#B7F397;--md-err:#B3261E;--md-err-c:#F9DEDC;
  --md-radius:16px;
}
[data-theme="dark"]{
  --md-primary:#D0BCFF;--md-on-primary:#381E72;--md-primary-c:#4F378B;
  --md-surface:#1D1B20;--md-surface-c:#28242C;--md-bg:#141218;
  --md-on:#E6E0E9;--md-on-var:#CAC4D0;--md-outline:#49454F;
  --md-ok:#A6D385;--md-ok-c:#284C19;--md-err:#F2B8B5;--md-err-c:#601410;
}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--md-bg);color:var(--md-on);
  font:15px/1.5 "Roboto","Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
  padding:16px;max-width:1200px;margin:0 auto;
  transition:background .25s,color .25s}
.top{display:flex;align-items:center;gap:12px;margin-bottom:20px}
.top h1{font-size:22px;font-weight:500;letter-spacing:.2px}
.dot{width:10px;height:10px;border-radius:50%;background:var(--md-ok);
  display:inline-block;flex-shrink:0}
.dot.err{background:var(--md-err)}
#sub{color:var(--md-on-var);font-size:13px}
.spacer{flex:1}
.iconbtn{background:var(--md-surface-c);border:none;color:var(--md-on);
  width:44px;height:44px;border-radius:50%;cursor:pointer;display:flex;
  align-items:center;justify-content:center;transition:transform .15s}
.iconbtn:hover{transform:scale(1.08)}
.iconbtn svg{width:22px;height:22px}
.controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:16px}
.controls button{background:var(--md-surface-c);color:var(--md-on);
  border:1px solid transparent;border-radius:20px;padding:8px 16px;
  cursor:pointer;font-size:13.5px;transition:all .2s}
.controls button.on{background:var(--md-primary);color:var(--md-on-primary)}
.controls label{color:var(--md-on-var);font-size:13px;display:flex;
  gap:6px;align-items:center;margin-left:auto}
.kpis{display:grid;grid-template-columns:repeat(auto-fill,minmax(148px,1fr));
  gap:10px;margin-bottom:20px}
.kpi{background:var(--md-surface);border-radius:var(--md-radius);
  padding:14px 16px;box-shadow:0 1px 3px rgba(0,0,0,.12)}
.kpi .l{color:var(--md-on-var);font-size:12px;margin-bottom:4px}
.kpi .v{font-size:22px;font-weight:500;font-variant-numeric:tabular-nums}
.kpi .v.ok{color:var(--md-ok)}.kpi .v.ac{color:var(--md-primary)}
h2{font-size:15px;font-weight:500;color:var(--md-on-var);
  margin:4px 0 10px}
.card{background:var(--md-surface);border-radius:var(--md-radius);
  box-shadow:0 1px 3px rgba(0,0,0,.12);margin-bottom:20px;
  overflow-x:auto}
table{width:100%;border-collapse:collapse;font-size:13.5px;min-width:640px}
th,td{padding:11px 14px;text-align:left;white-space:nowrap}
th{color:var(--md-on-var);font-weight:500;font-size:12.5px;
  border-bottom:1px solid var(--md-outline)}
td{border-bottom:1px solid var(--md-surface-c)}
tr:last-child td{border-bottom:none}
th.num,td.num{text-align:right;font-variant-numeric:tabular-nums}
.st{display:inline-flex;align-items:center;gap:5px;font-weight:500}
.st.ok{color:var(--md-ok)}.st.bad{color:var(--md-err)}
.errtx{color:var(--md-err);font-size:12.5px;max-width:260px;
  overflow:hidden;text-overflow:ellipsis}
.muted{color:var(--md-on-var)}
.foot{color:var(--md-on-var);font-size:12.5px;padding:8px 4px 24px;
  display:flex;flex-wrap:wrap;gap:4px 16px;align-items:center}
.foot a{color:var(--md-primary);text-decoration:none;display:inline-flex;
  align-items:center;gap:6px}
#login{position:fixed;inset:0;background:var(--md-bg);display:none;
  align-items:center;justify-content:center;z-index:99}
#login .card{background:var(--md-surface);border-radius:28px;
  padding:36px 32px;width:340px;max-width:90vw;box-shadow:0 8px 32px rgba(0,0,0,.25)}
#login h3{font-size:20px;font-weight:500;margin-bottom:8px}
#login p{color:var(--md-on-var);font-size:13px;margin-bottom:20px;line-height:1.6}
#login code{background:var(--md-surface-c);border-radius:4px;padding:1px 5px;
  font-size:11.5px}
#login input{width:100%;background:var(--md-surface-c);border:none;
  border-bottom:2px solid var(--md-outline);color:var(--md-on);
  border-radius:8px 8px 0 0;padding:12px 14px;font-size:15px;outline:none}
#login input:focus{border-bottom-color:var(--md-primary)}
#login .err{color:var(--md-err);font-size:12.5px;margin-top:10px;min-height:18px}
#login button{width:100%;margin-top:12px;background:var(--md-primary);
  color:var(--md-on-primary);border:none;border-radius:100px;padding:13px;
  font-size:14.5px;font-weight:500;cursor:pointer;letter-spacing:.3px}
@media(max-width:640px){
  body{padding:12px}
  .top h1{font-size:18px}
  .kpis{grid-template-columns:repeat(2,1fr)}
  .kpi .v{font-size:19px}
  .controls label{margin-left:0}
}
@media(prefers-color-scheme:dark){
  :root:not([data-theme="light"]){--md-primary:#D0BCFF;--md-on-primary:#381E72;
    --md-primary-c:#4F378B;--md-surface:#1D1B20;--md-surface-c:#28242C;
    --md-bg:#141218;--md-on:#E6E0E9;--md-on-var:#CAC4D0;--md-outline:#49454F;
    --md-ok:#A6D385;--md-ok-c:#284C19;--md-err:#F2B8B5;--md-err-c:#601410}
}
</style></head><body>
<div class="top">
  <span class="dot" id="dot"></span>
  <h1>Command Code 看板</h1>
  <span id="sub" class="muted">连接中…</span>
  <span class="spacer"></span>
  <button class="iconbtn" id="theme" title="切换深浅色">
    <svg id="themeIcon" viewBox="0 0 24 24" fill="currentColor"><path d="M12 3a9 9 0 1 0 9 9c0-.46-.04-.92-.1-1.36a5.39 5.39 0 0 1-4.4 2.26 5.4 5.4 0 0 1-3.14-9.8c-.44-.06-.9-.1-1.36-.1z"/></svg>
  </button>
  <a class="iconbtn" href="https://github.com/Nice9z/commandcode-go-proxy"
     target="_blank" rel="noopener" title="GitHub 仓库">
    <svg viewBox="0 0 16 16" fill="currentColor"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z"/></svg>
  </a>
</div>
<div class="controls">
  <button data-r="today">今天</button>
  <button data-r="24h">24小时</button>
  <button data-r="7d">7天</button>
  <button data-r="month">本月</button>
  <button data-r="lastmonth">上月</button>
  <button data-r="all" class="on">全部</button>
  <label><input type="checkbox" id="auto" checked> 自动刷新(5s)</label>
</div>
<div class="kpis" id="kpis"></div>
<h2>按模型</h2>
<div class="card"><table id="models"><thead><tr>
<th>模型</th><th class="num">请求</th><th class="num">成功</th>
<th class="num">失败</th><th class="num">输入</th><th class="num">输出</th>
<th class="num">缓存读</th><th class="num">命中率</th><th class="num">推理</th>
<th class="num">成本 USD</th>
</tr></thead><tbody></tbody></table></div>
<h2>最近请求</h2>
<div class="card"><table id="recent"><thead><tr>
<th>时间</th><th>模型</th><th>通道</th><th>状态</th><th class="num">输入</th>
<th class="num">输出</th><th class="num">缓存</th><th class="num">推理</th>
<th class="num">成本 USD</th><th class="num">延迟</th><th>错误</th>
</tr></thead><tbody></tbody></table></div>
<div class="foot">
  <span>接口 <code>/v1/chat/completions</code>（OpenAI 兼容）</span>
  <span>更新时间 <span id="upd">-</span></span>
  <span>版本 v__APP_VERSION__</span>
  <a href="https://github.com/Nice9z/commandcode-go-proxy" target="_blank">GitHub 仓库</a>
</div>
<script>
/* theme */
(function(){
  const saved=localStorage.getItem('cc_theme');
  if(saved)document.documentElement.setAttribute('data-theme',saved);
})();
document.getElementById('theme').onclick=()=>{
  const cur=document.documentElement.getAttribute('data-theme')||
    (matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light');
  const next=cur==='dark'?'light':'dark';
  document.documentElement.setAttribute('data-theme',next);
  localStorage.setItem('cc_theme',next);
  paintTheme();
};
function paintTheme(){
  const dark=(document.documentElement.getAttribute('data-theme')||
    (matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light'))==='dark';
  document.getElementById('themeIcon').innerHTML=dark
    ?'<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M4.9 4.9l1.4 1.4m11.4 11.4 1.4 1.4M2 12h2m16 0h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4" stroke="currentColor" stroke-width="2" fill="none" stroke-linecap="round"/>'
    :'<path d="M12 3a9 9 0 1 0 9 9c0-.46-.04-.92-.1-1.36a5.39 5.39 0 0 1-4.4 2.26 5.4 5.4 0 0 1-3.14-9.8c-.44-.06-.9-.1-1.36-.1z"/>';
}
paintTheme();
/* data */
let RANGE='all';
const $=s=>document.querySelector(s);
function authHeaders(){const k=localStorage.getItem('cc_key');
  return k?{'Authorization':'Bearer '+k}:{}}
function fmtN(n){if(n==null||n===undefined)return'-';if(n>=1e6)return(n/1e6).toFixed(1)+'M';
  if(n>=1e4)return(n/1e3).toFixed(1)+'k';return n.toLocaleString()}
function fmtC(c){if(c==null)return'-';if(c===0)return'0';
  return'$'+parseFloat(c.toFixed(6)).toString()}
function kpi(l,v,cls){return '<div class="kpi"><div class="l">'+l+'</div>'+
  '<div class="v '+(cls||'')+'">'+v+'</div></div>'}
function esc(s){return (s||'').replace(/"/g,'&quot;').replace(/</g,'&lt;')}
async function load(){
  try{
    let s=await fetch('/api/stats?range='+RANGE,{headers:authHeaders()});
    if(s.status===401){
      document.getElementById('login').style.display='flex';
      document.getElementById('lerr').textContent='密码不正确，请重新输入';
      $('#dot').className='dot err';$('#sub').textContent='未授权';
      return;
    }
    s=await s.json();
    const r=await fetch('/api/recent?limit=50',{headers:authHeaders()}).then(x=>x.json());
    $('#dot').className='dot';
    $('#sub').textContent='运行中';
    const sr=(s.success||0)+(s.errors||0);
    const rate=sr?Math.round(100*s.success/sr):100;
    $('#kpis').innerHTML=
      kpi('请求数',fmtN(s.requests))+
      kpi('成功率',rate+'%','ok')+
      kpi('输入 tokens',fmtN(s.input_tokens))+
      kpi('输出 tokens',fmtN(s.output_tokens),'ac')+
      kpi('缓存命中率',s.cache_hit_rate==null?'-':s.cache_hit_rate+'%','ok')+
      kpi('推理 tokens',fmtN(s.reasoning_tokens))+
      kpi('平均延迟',(s.avg_latency_ms||0)+' ms');
    $('#models tbody').innerHTML=(s.models||[]).map(m=>
      '<tr><td>'+esc(m.model)+'</td><td class="num">'+m.requests+'</td>'+
      '<td class="num" style="color:var(--md-ok)">'+m.success+'</td>'+
      '<td class="num" style="color:'+(m.errors?'var(--md-err)':'inherit')+'">'+m.errors+'</td>'+
      '<td class="num">'+fmtN(m.input)+'</td><td class="num">'+fmtN(m.output)+'</td>'+
      '<td class="num">'+fmtN(m.cached)+'</td>'+
      '<td class="num">'+(m.cache_hit_rate==null?'-':m.cache_hit_rate+'%')+'</td>'+
      '<td class="num">'+fmtN(m.reasoning)+'</td>'+
      '<td class="num">'+fmtC(m.cost_usd)+'</td></tr>').join('')
      ||'<tr><td colspan="10" class="muted">暂无数据</td></tr>';
    $('#recent tbody').innerHTML=(r.rows||[]).map(x=>{
      const d=new Date(x.ts*1000);
      const st=x.status<400?'<span class="st ok">✓ '+x.status+'</span>'
        :'<span class="st bad">✗ '+x.status+'</span>';
      return '<tr><td class="muted">'+d.toLocaleString('zh-CN',{hour12:false})+'</td>'+
      '<td>'+esc(x.model)+'</td>'+
      '<td class="muted">'+(x.transport==='cli'?'CLI':'HTTP')+'</td><td>'+st+'</td>'+
      '<td class="num">'+fmtN(x.input)+'</td><td class="num">'+fmtN(x.output)+'</td>'+
      '<td class="num">'+fmtN(x.cached)+'</td><td class="num">'+fmtN(x.reasoning)+'</td>'+
      '<td class="num">'+fmtC(x.cost_usd)+'</td>'+
      '<td class="num muted">'+(x.latency_ms==null?'-':x.latency_ms+'ms')+'</td>'+
      '<td class="errtx" title="'+esc(x.error)+'">'+esc(x.error||'')+'</td>'+
      '</tr>'}).join('')
      ||'<tr><td colspan="11" class="muted">暂无请求</td></tr>';
    $('#upd').textContent=new Date().toLocaleTimeString('zh-CN',{hour12:false});
  }catch(e){
    $('#dot').className='dot err';$('#sub').textContent='连接失败';
  }
}
document.querySelectorAll('button[data-r]').forEach(b=>b.onclick=()=>{
  document.querySelectorAll('button[data-r]').forEach(x=>x.classList.remove('on'));
  b.classList.add('on');RANGE=b.dataset.r;load();});
setInterval(()=>{if($('#auto').checked && document.getElementById('login').style.display!=='flex')load()},5000);
window.addEventListener('DOMContentLoaded',()=>{
  if(!localStorage.getItem('cc_key')){
    document.getElementById('login').style.display='flex';
    setTimeout(()=>document.getElementById('lkey').focus(),50);
  }else{load();}
});
document.getElementById('lkey').addEventListener('keydown',e=>{
  if(e.key==='Enter')doLogin();});
function doLogin(){
  const k=document.getElementById('lkey').value.trim();
  if(!k){document.getElementById('lerr').textContent='请输入网关密码';return;}
  localStorage.setItem('cc_key',k);
  document.getElementById('login').style.display='none';
  document.getElementById('lerr').textContent='';
  load();
}
</script>
<div id="login" style="display:none">
  <div class="card">
    <h3>Command Code 看板</h3>
    <p>此面板需要网关密码。在服务器上执行
    <code>cat /etc/cc-go-proxy.env</code> 查看 <code>CMD_CODE_KEY=</code> 后面的值。</p>
    <input type="password" id="lkey" placeholder="输入网关密码" autocomplete="off">
    <div class="err" id="lerr"></div>
    <button onclick="doLogin()">进入面板</button>
  </div>
</div>
</body></html>"""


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

    def _auth(self):
        if TOKEN:
            return "Bearer " + TOKEN
        a = self.headers.get("Authorization", "")
        return a if a.lower().startswith("bearer user_") else ""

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

    def do_POST(self):
        p = urllib.parse.urlparse(self.path).path.rstrip("/")
        if p not in ("/v1/chat/completions", "/chat/completions"):
            self._json(404, {"error": {"message": "not found: " + p}})
            return
        if not self._key_ok():
            self._json(401, {"error": {"message":
                "invalid gateway key. Find yours on the server: cat /etc/cc-go-proxy.env (line CMD_CODE_KEY=...), then send header: Authorization: Bearer <that key>"}})
            return
        started = time.monotonic()
        client = self.client_address[0]

        def _record(status, finish=None, usage=None, cost=None,
                    error=None, session=None, rmodel="unknown"):
            u = usage or {}
            REC.record(ts=time.time(), model=rmodel, status=status,
                       stream=0,
                       input_tokens=u.get("inputTokens"),
                       output_tokens=u.get("outputTokens"),
                       cached_tokens=u.get("cachedInputTokens"),
                       reasoning_tokens=u.get("reasoningTokens"),
                       cost_usd=cost,
                       latency_ms=int((time.monotonic() - started) * 1000),
                       finish=finish, error=(error or "")[:300] or None,
                       client=client, session=session,
                       transport=ROUTE["used"])

        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            _record(400, error="invalid JSON body")
            self._json(400, {"error": {"message": "invalid JSON body"}})
            return

        auth = self._auth()
        if not auth:
            _record(401, error="no API key configured")
            self._json(401, {"error": {"message":
                "no API key: set CMD_CODE_TOKEN env or send "
                "Authorization: Bearer user_..."}})
            return

        model = canonical_model(body.get("model") or DEFAULT_MODEL)
        body["model"] = model
        want_stream = bool(body.get("stream"))
        cid = "chatcmpl-" + uuid.uuid4().hex[:24]
        created = int(time.time())
        log("req", model, "stream=%s" % want_stream)

        def _record(status, finish=None, usage=None, cost=None,
                    error=None, session=None, rmodel=None):
            u = usage or {}
            REC.record(ts=time.time(), model=rmodel or model, status=status,
                       stream=1 if want_stream else 0,
                       input_tokens=u.get("inputTokens"),
                       output_tokens=u.get("outputTokens"),
                       cached_tokens=u.get("cachedInputTokens"),
                       reasoning_tokens=u.get("reasoningTokens"),
                       cost_usd=cost,
                       latency_ms=int((time.monotonic() - started) * 1000),
                       finish=finish, error=(error or "")[:300] or None,
                       client=client, session=session,
                       transport=ROUTE["used"])

        try:
            # cli transport cannot carry client-defined tools (the official CLI
            # has its own tool layer), so tool-bearing requests fall back to the
            # http envelope path instead of silently dropping them.
            route = pick_transport(body, auth)
            ROUTE["used"] = route
            gen = (run_generate_cli(body, auth) if route == "cli"
                   else run_generate(body, auth))
            if want_stream:
                # PRIME the generator first: run_generate now resolves the
                # upstream's first event before yielding, so a pre-stream
                # upstream error (401/402/...) raises HERE - before the 200 -
                # and the except below can answer with a clean JSON error.
                # Never send a second HTTP response into an open chunked body.
                try:
                    first = next(gen)
                except StopIteration:
                    first = ("done", {"toolcalls": {}, "usage": None,
                                      "finish": "stop"})
                self._stream_response(gen, first, cid, created, model, _record)
            else:
                self._buffered_response(gen, cid, created, model, _record)
        except UpstreamBusy as e:
            _record(503, error=str(e))
            self.send_response(503)
            self.send_header("Retry-After", "2")
            body = json.dumps({"error": {"message": str(e),
                "type": "busy", "code": 503}}).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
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

    def _buffered_response(self, gen, cid, created, model, rec):
        text, reasoning, final = [], [], None
        for kind, item in gen:
            if kind == "text":
                text.append(item)
            elif kind == "reasoning":
                reasoning.append(item)
            elif kind == "done":
                final = item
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
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    log("listening on http://%s:%d  (dashboard: /dashboard)  ->  %s/alpha/generate"
        % (HOST, PORT, UPSTREAM))
    log("api key %s | gateway key %s | version header %s | db %s | curl %s"
        % ("set" if TOKEN else "NOT SET",
           "required" if PROXY_KEY else "open",
           VERSION, DB_PATH, CURL))
    srv.serve_forever()
