#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = ["mcp[cli]>=1.9,<2", "uvicorn", "textual>=8,<9"]
# ///
"""quick-local: a small MCP server that gives an AWS Quick agent files + shell inside ONE folder.

Run:   uv run quick_local.py [folder]        (folder defaults to the current one)
It downloads cloudflared on first run, opens a tunnel by itself and prints the one URL to paste
into AWS Quick (Customize -> Connectors -> Create -> Cloud connector -> Model Context Protocol,
authentication: "No authentication" - the secret token is part of the URL).

In a terminal it opens a TUI: status, endpoint (c copies it), live tool calls, HTTP log, background jobs,
and a mode switch (m): auto / ask (you approve every write and command) / read-only. QUICK_MODE sets the start mode.

Flags: --no-tunnel (local only / expose the port yourself), --ssh (skip cloudflare, use localhost.run),
--plain (no TUI, plain log lines; also used automatically when the output is not a terminal),
--update (only update the installed copy and exit), --no-update (skip the update check).
The copy installed by install.ps1 / install.sh (~/.cache/quick-local) updates itself on every start.
Stable URL: set QUICK_CF_TUNNEL_TOKEN (named Cloudflare tunnel -> http://127.0.0.1:QUICK_PORT) and
QUICK_PUBLIC_URL=https://your.host, or set only QUICK_PUBLIC_URL with --no-tunnel (ngrok, Tailscale...).

Safety: every path is resolved inside QUICK_ROOT; requests without the token get 404; commands run
with a timeout (AWS Quick aborts any call after 5 minutes); everything is logged to quick_local.log.
"""
import os, sys, re, base64, queue, functools, secrets, subprocess, time, uuid, logging, pathlib, platform, threading, urllib.request, tarfile, shutil, signal
import anyio
from mcp.server.fastmcp import FastMCP

ARGS = [a for a in sys.argv[1:] if not a.startswith("--")]
ROOT = pathlib.Path(ARGS[0] if ARGS else os.environ.get("QUICK_ROOT", os.getcwd())).expanduser().resolve()
if not ROOT.is_dir():
    sys.exit(f"  folder not found: {ROOT}")
PORT = int(os.environ.get("QUICK_PORT", "8766"))
TOKEN_FILE = pathlib.Path.home() / ".quick_local_token"
TOKEN = os.environ.get("QUICK_TOKEN") or (TOKEN_FILE.read_text().strip() if TOKEN_FILE.exists() else "")
if not TOKEN:
    TOKEN = secrets.token_urlsafe(32)
    TOKEN_FILE.write_text(TOKEN); TOKEN_FILE.chmod(0o600)
MAX_OUT = 60_000
MAX_RUN_S = 240  # AWS Quick fails any MCP call after 300 s with HTTP 424; leave room for the reply
WIN = os.name == "nt"
SKIP_DIRS = {".git", "node_modules", ".godot", "Library", "__pycache__", ".venv", "venv", ".idea", ".vs"}
DEFAULT_SHELL = os.environ.get("QUICK_SHELL") or ("powershell" if WIN else "bash")
PWSH = shutil.which("pwsh") or shutil.which("powershell") or "powershell"
logging.basicConfig(filename=str(ROOT / "quick_local.log"), level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("quick-local")

try:  # the tunnel sends its own Host header; the secret path is the guard instead
    from mcp.server.transport_security import TransportSecuritySettings
    mcp = FastMCP("quick-local", stateless_http=True,
                  transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
except ImportError:
    mcp = FastMCP("quick-local", stateless_http=True)
JOBS: dict[str, dict] = {}
RUNNING: set[subprocess.Popen] = set()  # foreground `run` commands, killed on exit


def _p(path: str) -> pathlib.Path:
    p = (ROOT / path).resolve()
    if p != ROOT and ROOT not in p.parents:
        raise ValueError(f"path outside {ROOT}: {path}")
    return p


def _cut(s: str) -> str:
    return s if len(s) <= MAX_OUT else s[:MAX_OUT // 2] + "\n...[cut]...\n" + s[-MAX_OUT // 2:]


def _read(p: pathlib.Path) -> str:
    with open(p, encoding="utf-8", errors="replace", newline="") as f:
        return f.read()


def _write(p: pathlib.Path, s: str):
    with open(p, "w", encoding="utf-8", newline="") as f:
        f.write(s)


def _shell(command: str, shell: str = ""):
    """argv (or a raw command line on Windows cmd) for the chosen shell, with UTF-8 output."""
    shell = (shell or DEFAULT_SHELL).lower()
    if shell in ("powershell", "pwsh"):
        pre = "[Console]::OutputEncoding=[Text.Encoding]::UTF8;$OutputEncoding=[Text.Encoding]::UTF8;$ProgressPreference='SilentlyContinue';"
        enc = base64.b64encode((pre + command).encode("utf-16-le")).decode()
        return [PWSH, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-EncodedCommand", enc]
    if shell == "cmd":  # a string, so Python does not escape quotes the way cmd cannot read
        return f'cmd /d /s /c "chcp 65001>nul & {command}"'
    return ["bash", "-lc", command] if shutil.which("bash") else ["sh", "-c", command]


def _popen(command: str, cwd: str, shell: str, **kw) -> subprocess.Popen:
    extra = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if WIN else {"start_new_session": True}
    return subprocess.Popen(_shell(command, shell), cwd=_p(cwd), stdin=subprocess.DEVNULL,
                            env={**os.environ, "PYTHONIOENCODING": "utf-8"}, **extra, **kw)


def _kill_tree(proc: subprocess.Popen):
    if proc.poll() is not None:
        return
    if WIN:
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True)
    else:
        try: os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError: pass


EVENTS: "queue.Queue[tuple[str, dict]]" = queue.Queue()
MODES = ("auto", "ask", "read-only")
STATE = {"mode": os.environ.get("QUICK_MODE", "auto") if os.environ.get("QUICK_MODE") in MODES else "auto",
         "tui": False, "requests": 0, "calls": 0, "last_req": 0.0}
GUARDED = {"write_file", "edit_file", "run", "start_job", "stop_job"}  # what "ask" and "read-only" stop
ASK_TIMEOUT = 60


def emit(kind: str, **d):
    """Send an event to the TUI, or print it in plain mode."""
    if STATE["tui"]:
        return EVENTS.put((kind, d))
    if kind == "say":
        print(d["text"], end=d.get("end", "\n"), flush=True)
    elif kind == "http":
        print(f"  {d['t']}  {d['method']} {d['path']} -> {d['status']}", flush=True)
    elif kind == "tool":
        res = "ok" if d["ok"] else "ERROR"
        print(f"  {d['t']}  {d['name']}  {d['arg']}  {res} {d['detail']}  {d['dur']:.1f}s", flush=True)
    elif kind == "tunnel_down":
        print("\n  [tunnel disconnected - restart quick-local]", flush=True)


def say(text: str = "", end: str = "\n"):
    emit("say", text=text, end=end)


def _brief(kw: dict) -> str:
    v = next((kw[k] for k in ("command", "path", "pattern", "glob", "job_id") if kw.get(k)), "")
    return str(v).replace("\r", " ").replace("\n", " ")[:160]


def _summary(name: str, r) -> str:
    if name == "start_job":
        return f"job {r}"
    if isinstance(r, dict) and "exit_code" in r:
        return "timed out" if r.get("timed_out") else f"exit {r['exit_code']}"
    return ""


def _ask(name: str, kw: dict) -> bool:
    ev, box = threading.Event(), {"ok": False}
    EVENTS.put(("ask", {"name": name, "args": kw, "ev": ev, "box": box}))
    ev.wait(ASK_TIMEOUT * 3)
    return box["ok"]


def _guarded(name: str, fn, kw: dict):
    t0, now, arg = time.time(), time.strftime("%H:%M:%S"), _brief(kw)
    STATE["calls"] += 1
    try:
        if name in GUARDED and STATE["mode"] == "read-only":
            raise PermissionError("quick-local is in read-only mode; ask the user to switch the mode on their computer")
        if name in GUARDED and STATE["mode"] == "ask" and STATE["tui"]:
            if not _ask(name, kw):
                raise PermissionError("the user declined this call on their computer")
            if "timeout_seconds" in kw:  # the wait for approval counts toward AWS Quick's 5-minute limit
                kw["timeout_seconds"] = min(kw["timeout_seconds"], max(10, int(MAX_RUN_S - (time.time() - t0))))
        r = fn(**kw)
        emit("tool", t=now, name=name, arg=arg, ok=True, detail=_summary(name, r), dur=time.time() - t0)
        return r
    except Exception as e:
        emit("tool", t=now, name=name, arg=arg, ok=False, detail=str(e)[:300], dur=time.time() - t0)
        raise


def tool(fn):
    """Register an MCP tool that runs in a worker thread, so a long command blocks neither the server nor the TUI."""
    @functools.wraps(fn)
    async def wrapper(**kw):
        return await anyio.to_thread.run_sync(functools.partial(_guarded, fn.__name__, fn, kw))
    return mcp.tool()(wrapper)


@tool
def info() -> dict:
    """Root folder, OS, default shell and which dev tools exist on this machine. Call this first."""
    tools = ["git", "rg", "node", "npm", "python", "python3", "uv", "cargo", "go", "dotnet", "java", "cmake", "make", "docker", "godot"]
    return {"root": str(ROOT), "os": platform.platform(), "default_shell": DEFAULT_SHELL,
            "max_run_seconds": MAX_RUN_S, "tools": {t: bool(shutil.which(t)) for t in tools}}


@tool
def list_dir(path: str = ".", depth: int = 1) -> str:
    """List files under path (relative to root) up to depth levels, with sizes. Skips .git, node_modules, venvs."""
    base = _p(path); out = []
    for dirpath, dirs, files in os.walk(base):
        rel = pathlib.Path(dirpath).relative_to(base)
        level = 0 if str(rel) == "." else len(rel.parts)
        dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS)
        out += [f"{(rel / d).as_posix()}/" for d in dirs]
        out += [f"{(rel / f).as_posix()}\t{os.path.getsize(os.path.join(dirpath, f))}" for f in sorted(files)]
        if level + 1 >= depth:
            dirs[:] = []
        if len(out) > 5000:
            out.append("...[more than 5000 entries, use a smaller depth]"); break
    return _cut("\n".join(sorted(out)) or "(empty)")


@tool
def read_file(path: str, start_line: int = 1, end_line: int = 0) -> str:
    """Read a UTF-8 text file with line numbers; optional 1-based inclusive line range (end_line=0 means to the end)."""
    lines = _read(_p(path)).splitlines()
    sel = lines[start_line - 1:(end_line or len(lines))]
    return _cut("\n".join(f"{i}\t{l}" for i, l in enumerate(sel, start_line)) or "(empty file)")


@tool
def write_file(path: str, content: str) -> str:
    """Create or overwrite a UTF-8 text file (parent folders are created)."""
    p = _p(path); p.parent.mkdir(parents=True, exist_ok=True); _write(p, content)
    log.info("write %s (%d chars)", p, len(content)); return f"wrote {len(content)} chars to {path}"


@tool
def edit_file(path: str, old: str, new: str, replace_all: bool = False) -> str:
    """Replace exact text in a file. Fails if old is missing, or appears more than once without replace_all."""
    p = _p(path); s = _read(p)
    if old not in s and "\r\n" in s:  # the model usually sends \n; the file may use CRLF
        old, new = old.replace("\r\n", "\n").replace("\n", "\r\n"), new.replace("\r\n", "\n").replace("\n", "\r\n")
    n = s.count(old)
    if n == 0: raise ValueError("old text not found; read_file the exact text first")
    if n > 1 and not replace_all: raise ValueError(f"old text found {n} times; pass replace_all or more context")
    _write(p, s.replace(old, new) if replace_all else s.replace(old, new, 1))
    log.info("edit %s (%d replacements)", p, n if replace_all else 1); return f"replaced {n if replace_all else 1}"


@tool
def search(pattern: str, path: str = ".", glob: str = "", ignore_case: bool = False) -> str:
    """Regex search in file contents (ripgrep, or a built-in fallback). glob filters file names, e.g. *.py."""
    base = _p(path)
    if shutil.which("rg"):
        cmd = ["rg", "-n", "--no-heading", "--max-columns", "300", "--max-count", "50"]
        cmd += (["-i"] if ignore_case else []) + (["-g", glob] if glob else []) + ["--", pattern, str(base)]
        r = subprocess.run(cmd, capture_output=True, encoding="utf-8", errors="replace", timeout=60)
        out = r.stdout.replace(str(ROOT) + os.sep, "")
    else:
        rx, hits = re.compile(pattern, re.I if ignore_case else 0), []
        files = [base] if base.is_file() else (f for f in base.rglob(glob or "*") if f.is_file() and not SKIP_DIRS & set(f.parts))
        for f in files:
            try:
                for i, line in enumerate(_read(f).splitlines(), 1):
                    if rx.search(line): hits.append(f"{f.relative_to(ROOT).as_posix()}:{i}:{line[:300]}")
            except OSError:
                continue
            if len(hits) > 2000: break
        out = "\n".join(hits)
    return _cut(out or "(no matches)")


@tool
def find_files(glob: str, path: str = ".") -> str:
    """Find files by name pattern, e.g. **/*.cs or *config*. Paths are relative to root."""
    base = _p(path)
    hits = [f.relative_to(ROOT).as_posix() for f in base.glob(glob) if not SKIP_DIRS & set(f.relative_to(base).parts)]
    return _cut("\n".join(sorted(hits)[:3000]) or "(nothing found)")


@tool
def run(command: str, cwd: str = ".", timeout_seconds: int = 120, shell: str = "") -> dict:
    """Run a shell command in cwd (relative to root) and wait for it, at most 240 s (AWS Quick limit).
    shell: "" = default from info(), or "powershell", "cmd", "bash". For builds, servers or anything
    long use start_job + job_output instead. For long scripts, write_file a script and run it."""
    timeout_seconds = max(1, min(timeout_seconds, MAX_RUN_S))
    log.info("run [%s] (%s) %s", cwd, shell or DEFAULT_SHELL, command)
    proc = _popen(command, cwd, shell, stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8", errors="replace")
    RUNNING.add(proc)
    try:
        out, err = proc.communicate(timeout=timeout_seconds)
        return {"exit_code": proc.returncode, "stdout": _cut(out), "stderr": _cut(err)}
    except subprocess.TimeoutExpired:
        _kill_tree(proc)
        try: out, err = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired: out, err = "", ""
        return {"exit_code": None, "timed_out": True, "hint": "use start_job for long commands",
                "stdout": _cut(out or ""), "stderr": _cut(err or "")}
    finally:
        RUNNING.discard(proc)


@tool
def start_job(command: str, cwd: str = ".", shell: str = "") -> str:
    """Start a long command in the background (a build, a dev server, the app itself). Returns a job id for job_output."""
    jid = uuid.uuid4().hex[:8]; logf = ROOT / f".quick_job_{jid}.log"
    fh = open(logf, "w", encoding="utf-8")
    proc = _popen(command, cwd, shell, stdout=fh, stderr=subprocess.STDOUT)
    JOBS[jid] = {"proc": proc, "fh": fh, "log": logf, "cmd": command, "started": time.time()}
    log.info("job %s [%s] %s", jid, cwd, command); return jid


def _job(job_id: str) -> dict:
    if job_id not in JOBS:
        raise ValueError(f"unknown job {job_id}; known: {', '.join(JOBS) or 'none'}")
    return JOBS[job_id]


@tool
def job_output(job_id: str, tail_chars: int = 20000, wait_seconds: int = 0) -> dict:
    """Status and the tail of a background job's output. wait_seconds (max 200) waits for the job to finish first."""
    j = _job(job_id)
    if wait_seconds > 0:
        try: j["proc"].wait(timeout=min(wait_seconds, 200))
        except subprocess.TimeoutExpired: pass
    rc = j["proc"].poll()
    return {"running": rc is None, "exit_code": rc, "seconds": round(time.time() - j["started"]),
            "output": j["log"].read_text(encoding="utf-8", errors="replace")[-tail_chars:]}


@tool
def list_jobs() -> list[dict]:
    """All background jobs started in this session."""
    return [{"job_id": k, "command": j["cmd"], "running": j["proc"].poll() is None,
             "exit_code": j["proc"].poll(), "seconds": round(time.time() - j["started"])} for k, j in JOBS.items()]


@tool
def stop_job(job_id: str) -> str:
    """Stop a background job and everything it started."""
    _kill_tree(_job(job_id)["proc"]); return "stopped"


CACHE = pathlib.Path.home() / ".cache" / "quick-local"
UPDATE_URLS = [os.environ["QUICK_LOCAL_URL"]] if os.environ.get("QUICK_LOCAL_URL") else [
    "https://npocmu.tech/quick-local/quick_local.py",
    "https://raw.githubusercontent.com/npukolno/npocmu.tech/main/quick-local/quick_local.py"]
CF_BASE = "https://github.com/cloudflare/cloudflared/releases/latest/download/"


def cloudflared_path() -> str:
    """cloudflared from PATH, else download the official binary for this OS once."""
    found = shutil.which("cloudflared")
    if found:
        return found
    arch = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(platform.machine().lower(), "amd64")
    sysname = platform.system()
    CACHE.mkdir(parents=True, exist_ok=True)
    exe = CACHE / ("cloudflared.exe" if WIN else "cloudflared")
    if exe.exists():
        return str(exe)
    say("  downloading cloudflared (one time)...")
    if sysname == "Darwin":
        tgz = CACHE / "cf.tgz"; urllib.request.urlretrieve(CF_BASE + f"cloudflared-darwin-{arch}.tgz", tgz)
        with tarfile.open(tgz) as t: t.extract("cloudflared", CACHE)
        tgz.unlink()
    elif sysname == "Windows":
        urllib.request.urlretrieve(CF_BASE + f"cloudflared-windows-{arch}.exe", exe)
    else:
        urllib.request.urlretrieve(CF_BASE + f"cloudflared-linux-{arch}", exe)
    exe.chmod(0o755)
    return str(exe)


def _drain_and_watch(proc, tail: list[str], started_evt: threading.Event, state: dict, pattern: str, fail_marker: str | None = None):
    for line in proc.stdout:
        tail.append(line.rstrip()); del tail[:-15]
        if fail_marker and fail_marker in line and "url" not in state:
            state["api_fail"] = True
        m = re.search(pattern, line)
        if m and "url" not in state:
            state["url"] = m.group(0)
            started_evt.set()
    if started_evt.is_set() and not state.get("stopping"):
        emit("tunnel_down")


def _wait_tunnel(cmd: list[str], pattern: str, wait_s: int, fail_marker: str | None = None):
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
                            stdin=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW if WIN else 0)
    state, tail, started_evt = {}, [], threading.Event()
    threading.Thread(target=_drain_and_watch, args=(proc, tail, started_evt, state, pattern, fail_marker), daemon=True).start()
    for i in range(wait_s * 2):
        if "url" in state:
            say(); return state["url"], (proc, state), tail, False
        if state.get("api_fail") or proc.poll() is not None:
            break
        if i % 4 == 0:
            say(".", end="")
        time.sleep(0.5)
    state["stopping"] = True
    proc.terminate(); say()
    return None, None, tail, bool(state.get("api_fail"))


def _try_tunnel(port: int, protocol: str, wait_s: int):
    # An empty config: a ~/.cloudflared/config.yml with its own ingress rules (e.g. a catch-all
    # http_status:404) would otherwise hijack the quick tunnel and never reach this server.
    CACHE.mkdir(parents=True, exist_ok=True)
    empty = CACHE / "empty-config.yml"; empty.write_text("{}\n")
    cmd = [cloudflared_path(), "tunnel", "--config", str(empty), "--no-autoupdate", "--protocol", protocol,
           "--url", f"http://127.0.0.1:{port}"]
    # Exclude api.trycloudflare.com which appears in cloudflared error logs on failure.
    return _wait_tunnel(cmd, r"https://(?!api\.)[a-z0-9-]+\.trycloudflare\.com", wait_s, fail_marker="failed to request quick Tunnel")


def _try_named_tunnel(token: str, public_url: str, wait_s: int = 30):
    """A named Cloudflare tunnel (fixed hostname, set up in the Cloudflare dashboard)."""
    say("  opening named cloudflare tunnel", end="")
    cmd = [cloudflared_path(), "tunnel", "--no-autoupdate", "run", "--token", token]
    url, proc, tail, _ = _wait_tunnel(cmd, r"Registered tunnel connection", wait_s)
    if not url:
        say("  named tunnel failed. Last output:\n" + "\n".join("    " + l for l in tail))
        return None, None
    return public_url, proc


def _try_localhost_run(port: int, wait_s: int = 20):
    ssh = shutil.which("ssh")
    if not ssh and WIN:
        win_ssh = pathlib.Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "OpenSSH" / "ssh.exe"
        if win_ssh.exists():
            ssh = str(win_ssh)
    if not ssh:
        return None, None, ["ssh not found in PATH"]
    CACHE.mkdir(parents=True, exist_ok=True)
    known = CACHE / "known_hosts"
    cmd = [ssh, "-T", "-o", "StrictHostKeyChecking=no", "-o", f"UserKnownHostsFile={known}", "-o", "ConnectTimeout=10",
           "-o", "BatchMode=yes", "-o", "ServerAliveInterval=30", "-o", "ServerAliveCountMax=3",
           "-o", "ExitOnForwardFailure=yes", "-R", f"80:127.0.0.1:{port}", "nokey@localhost.run"]
    url, proc, tail, _ = _wait_tunnel(cmd, r"https://[a-z0-9-]+\.(?:app\.)?lhr\.life", wait_s)
    return url, proc, tail


def start_tunnel(port: int):
    """Open a public HTTPS tunnel (Cloudflare quick tunnel, falling back to localhost.run over SSH)."""
    tail = []
    if "--ssh" not in sys.argv:
        for protocol in ("auto", "http2"):
            say(f"  opening https tunnel (cloudflare {protocol})", end="")
            url, proc, tail, api_fail = _try_tunnel(port, protocol, 20)
            if url:
                return url, proc, "cloudflare quick tunnel"
            if api_fail:
                say("  cloudflare quick-tunnel API unreachable, falling back to ssh...")
                break
    say("  opening https tunnel (localhost.run ssh)", end="")
    url, proc, lr_tail = _try_localhost_run(port, 25)
    if url:
        return url, proc, "localhost.run"
    say("\n  could not open a public tunnel. Last output:\n")
    say("\n".join("    " + l for l in (lr_tail or tail)))
    say(f"\n  Check internet/VPN, or run with --no-tunnel and expose port {port} yourself (Tailscale Funnel, ngrok).\n")
    return None, None, ""


class Tunnel:
    """The public address of this server; can be (re)started from the TUI."""

    def __init__(self, port: int, public_url: str, cf_token: str, no_tunnel: bool):
        self.port, self.public_url, self.cf_token, self.no_tunnel = port, public_url, cf_token, no_tunnel
        self.url, self.kind, self.status, self._t = "", "", "starting", None

    def endpoint(self, token: str = TOKEN) -> str:
        return f"{self.url}/{token}/mcp" if self.url else ""

    def start(self) -> str:
        self.stop(); self.url, self.status = "", "starting"; emit("status")
        if self.cf_token:
            url, t = _try_named_tunnel(self.cf_token, self.public_url); kind = "cloudflare named tunnel"
        elif self.no_tunnel:
            url, t, kind = self.public_url, None, "your own tunnel" if self.public_url else "local only"
        else:
            url, t, kind = start_tunnel(self.port)
        self.url, self._t, self.kind = url or "", t, kind
        self.status = "online" if url else ("local" if self.no_tunnel else "failed")
        emit("status")
        return self.url

    def stop(self):
        if self._t:
            proc, state = self._t
            state["stopping"] = True
            if proc.poll() is None:
                proc.terminate()
        self._t = None


def self_update() -> bool:
    """Replace the installed copy with the published one if they differ. True if it was replaced."""
    me = pathlib.Path(__file__).resolve()
    if me.parent != CACHE.resolve() or "--no-update" in sys.argv or os.environ.get("QUICK_NO_UPDATE"):
        return False  # a dev copy, or updates are off
    for url in UPDATE_URLS:
        try:
            with urllib.request.urlopen(url, timeout=4) as r:
                new = r.read()
        except Exception:
            continue
        if b"def self_update" not in new or new == me.read_bytes():
            return False
        tmp = me.with_suffix(".new"); tmp.write_bytes(new); os.replace(tmp, me)
        return True
    return False


def free_port(start: int) -> int:
    """First port from start that nothing listens on (an old copy may still hold it)."""
    import socket
    for port in range(start, start + 50):
        with socket.socket() as sk:
            try:
                sk.bind(("127.0.0.1", port)); return port
            except OSError:
                continue
    raise RuntimeError("no free port")


def build_app():
    from starlette.applications import Starlette
    from starlette.routing import Mount
    from contextlib import asynccontextmanager
    streamable = mcp.streamable_http_app()          # POST /mcp   (what AWS Quick prefers)
    sse = mcp.sse_app()                             # GET /sse + POST /messages/
    inner = Starlette(routes=list(streamable.routes) + list(sse.routes))

    @asynccontextmanager
    async def lifespan(_):
        async with mcp.session_manager.run():
            yield
    app = Starlette(routes=[Mount(f"/{TOKEN}", app=inner)], lifespan=lifespan)

    async def show_requests(scope, receive, send):
        """Report every request so you can see whether AWS Quick reaches this computer."""
        if scope["type"] != "http":
            return await app(scope, receive, send)
        path, ok = scope["path"], TOKEN in scope["path"]
        shown = path.replace(TOKEN, "<token>") if ok else path + "  (no token: refused)"

        async def send_wrap(msg):
            if msg["type"] == "http.response.start":
                STATE["requests"] += 1
                if ok: STATE["last_req"] = time.time()
                emit("http", t=time.strftime("%H:%M:%S"), method=scope["method"], path=shown, status=msg["status"], ok=ok)
            await send(msg)
        try:
            return await app(scope, receive, send_wrap)
        except RuntimeError as e:  # SSE stream closed by the client: harmless
            if "after response already completed" not in str(e):
                raise
    return show_requests


def copy_text(s: str) -> bool:
    """Copy to the OS clipboard (the TUI also sends OSC 52 for terminals over SSH)."""
    cmd = (["clip"] if WIN else ["pbcopy"] if shutil.which("pbcopy") else ["wl-copy"] if shutil.which("wl-copy")
           else ["xclip", "-selection", "clipboard"] if shutil.which("xclip") else None)
    try:
        return bool(cmd) and subprocess.run(cmd, input=s, text=True, timeout=5).returncode == 0
    except OSError:
        return False


def open_path(p: pathlib.Path):
    if WIN: os.startfile(p)
    else: subprocess.Popen(["open" if sys.platform == "darwin" else "xdg-open", str(p)])


def run_tui(tunnel: Tunnel, run: bool = True):
    from collections import deque
    from rich.table import Table
    from rich.text import Text
    from textual import work
    from textual.app import App
    from textual.binding import Binding
    from textual.containers import Horizontal, Vertical, VerticalScroll
    from textual.screen import ModalScreen
    from textual.widgets import Button, DataTable, Footer, Header, Label, RichLog, Static, TabbedContent, TabPane

    MODE_STYLE = {"auto": "bold green", "ask": "bold yellow", "read-only": "bold red"}
    MODE_HELP = {"auto": "the agent reads, writes and runs commands freely",
                 "ask": "you approve every write and every command",
                 "read-only": "the agent can only read and search"}
    STATUS = {"starting": ("yellow", "connecting..."), "online": ("green", "online"), "local": ("cyan", "local only"),
              "down": ("red", "tunnel lost - press r"), "failed": ("red", "no tunnel - press r")}

    def ago(t: float) -> str:
        s = int(time.time() - t)
        return f"{s}s ago" if s < 60 else f"{s // 60}m ago" if s < 3600 else f"{s // 3600}h ago"

    class Ask(ModalScreen[bool]):
        BINDINGS = [Binding("y", "answer(True)", "Allow"), Binding("n,escape", "answer(False)", "Deny"),
                    Binding("m", "app.mode", "Mode")]

        def __init__(self, name: str, args: dict):
            super().__init__(); self.tool, self.args, self.done = name, args, False

        def compose(self):
            body = Text()
            for k, v in self.args.items():
                if v in ("", None) or (k == "cwd" and v == "."):
                    continue
                v = str(v); v = v if len(v) <= 3000 else v[:3000] + "\n...[cut]"
                body.append(f"{k}: ", "bold"); body.append(v + "\n")
            with Vertical(id="ask"):
                yield Label(Text.assemble("AWS Quick wants to call ", (self.tool, "bold yellow"),
                                          (f"   (auto-deny in {ASK_TIMEOUT}s)", "dim")))
                with VerticalScroll(id="ask-body"):
                    yield Static(body)
                with Horizontal(id="ask-buttons"):
                    yield Button("Allow (y)", variant="success", id="yes")
                    yield Button("Deny (n)", variant="error", id="no")

        def on_mount(self):
            self.set_timer(ASK_TIMEOUT, lambda: self.action_answer(False))

        def on_button_pressed(self, e: Button.Pressed):
            self.action_answer(e.button.id == "yes")

        def action_answer(self, ok: bool):
            if not self.done:
                self.done = True; self.dismiss(ok)

    class QuickTUI(App):
        TITLE = "quick-local by eq | for Valency Labs"
        SUB_TITLE = ""
        CSS = """
        #info { height: auto; padding: 0 1; margin: 0 1; border: round $accent; }
        TabbedContent { height: 1fr; margin: 0 1; }
        TabPane { padding: 0; }
        #jobtable { width: 2fr; }
        #jobout { width: 3fr; border-left: solid $panel-lighten-2; }
        Ask { align: center middle; }
        #ask { width: 90; max-width: 95%; height: auto; max-height: 85%; padding: 1 2; border: thick $warning; background: $surface; }
        #ask-body { height: auto; max-height: 24; margin: 1 0; }
        #ask-buttons { height: auto; align-horizontal: right; }
        #ask-buttons Button { margin-left: 2; }
        """
        BINDINGS = [
            Binding("c", "copy", "Copy URL"),
            Binding("s", "secret", "Show token"),
            Binding("m", "mode", "Mode"),
            Binding("r", "reconnect", "Reconnect"),
            Binding("o", "open_folder", "Open folder"),
            Binding("k", "kill_job", "Stop job"),
            Binding("q", "quit", "Quit"),
            Binding("ctrl+c", "quit", "Quit", show=False, priority=True),
        ]

        def __init__(self):
            super().__init__()
            self.show_token, self.asks, self.asking = False, deque(), False
            self.job_rows, self.job_sel, self.job_seen = set(), None, (None, -1)

        def compose(self):
            yield Header(show_clock=True)
            yield Static(id="info")
            with TabbedContent():
                with TabPane("Activity", id="activity"):
                    yield RichLog(id="log", wrap=True)
                with TabPane("HTTP", id="http"):
                    yield RichLog(id="httplog", wrap=True)
                with TabPane("Jobs", id="jobs"):
                    with Horizontal():
                        yield DataTable(id="jobtable", cursor_type="row")
                        yield RichLog(id="jobout", wrap=True)
            yield Footer()

        def on_mount(self):
            t = self.query_one("#jobtable", DataTable)
            for col in ("id", "state", "time", "command"):
                t.add_column(col, key=col)
            self.syslog(f"serving {ROOT}", "default")
            self.set_interval(0.1, self.drain)
            self.set_interval(1, self.tick)
            self.refresh_info(); self.connect()

        @work(thread=True, exclusive=True, group="tunnel")
        def connect(self):
            tunnel.start()

        def on_unmount(self):
            for d in self.asks:
                d["ev"].set()

        def put(self, log_id: str, text: Text):
            self.query_one(log_id, RichLog).write(text, width=max(40, self.size.width - 4))

        def syslog(self, text: str, style: str = "yellow"):
            self.put("#log", Text.assemble(
                (time.strftime("%H:%M:%S") + "  ", "dim"), ("quick-local".ljust(12), "bold magenta"), (text, style)))

        def endpoint_text(self) -> Text:
            if not tunnel.url:
                return Text(f"http://127.0.0.1:{tunnel.port}/<token>/mcp   (not reachable from AWS Quick)", "dim")
            return Text.assemble((tunnel.url + "/", "bold"), (TOKEN if self.show_token else "•" * 12, "bold" if self.show_token else "dim"),
                                 ("/mcp", "bold"), ("   c copy · s show token", "dim"))

        def refresh_info(self):
            color, label = STATUS[tunnel.status]
            running = sum(1 for j in list(JOBS.values()) if j["proc"].poll() is None)
            seen = f"last request {ago(STATE['last_req'])}" if STATE["last_req"] else "no requests yet"
            g = Table.grid(padding=(0, 2)); g.add_column(style="dim", justify="right"); g.add_column()
            g.add_row("status", Text.assemble(("● " + label, color), (f"   {tunnel.kind}" if tunnel.kind not in ("", label) else "", "dim")))
            g.add_row("folder", str(ROOT))
            g.add_row("endpoint", self.endpoint_text())
            g.add_row("auth", Text("AWS Quick: Customize > Connectors > Create > Cloud connector > MCP, auth: No authentication", "dim"))
            g.add_row("mode", Text.assemble((STATE["mode"].upper(), MODE_STYLE[STATE["mode"]]), ("   " + MODE_HELP[STATE["mode"]], "dim"),
                                            ("   m change", "dim")))
            g.add_row("activity", f"{seen} · {STATE['requests']} requests · {STATE['calls']} tool calls · {running} jobs running")
            self.query_one("#info", Static).update(g)

        def drain(self):
            changed = False
            while True:
                try:
                    kind, d = EVENTS.get_nowait()
                except queue.Empty:
                    break
                changed = True
                if kind == "say":
                    text = d["text"].strip().strip(".").strip()
                    if text: self.syslog(text, "dim")
                elif kind == "http":
                    st = d["status"]; style = "green" if st < 300 else "yellow" if st < 500 and d["ok"] else "red"
                    self.put("#httplog", Text.assemble(
                        (d["t"] + "  ", "dim"), (d["method"].ljust(7), "bold"), (str(st) + "  ", style), d["path"]))
                elif kind == "tool":
                    width = max(30, self.size.width - 60)
                    arg = d["arg"] if len(d["arg"]) <= width else d["arg"][:width - 1] + "…"
                    warn = d["ok"] and (d["detail"] == "timed out" or (d["detail"].startswith("exit ") and d["detail"] != "exit 0"))
                    self.put("#log", Text.assemble(
                        (d["t"] + "  ", "dim"), (d["name"].ljust(12), "bold cyan"), arg + "  ",
                        ("ok" if d["ok"] else "error", "green" if d["ok"] else "bold red"),
                        (f" {d['detail']}" if d["detail"] else "", "yellow" if warn else "dim" if d["ok"] else "red"),
                        (f"  {d['dur']:.1f}s", "dim")))
                elif kind == "ask":
                    self.asks.append(d)
                elif kind == "tunnel_down":
                    tunnel.status = "down"; self.syslog("tunnel disconnected - press r to reconnect", "bold red"); self.bell()
                elif kind == "status" and tunnel.status == "online":
                    self.syslog("endpoint ready - press c to copy it and paste into AWS Quick", "bold green")
                    if tunnel.kind == "cloudflare quick tunnel":
                        self.syslog("a new trycloudflare address can take 1-2 minutes to start resolving", "dim")
                        self.syslog("this address changes on every start; set QUICK_PUBLIC_URL for a fixed one", "dim")
            if changed:
                self.refresh_info()
            self.next_ask()

        def next_ask(self):
            if self.asking or not self.asks:
                return
            d = self.asks.popleft()
            if d["ev"].is_set():
                return
            if STATE["mode"] != "ask":  # the mode was changed while the call was waiting
                d["box"]["ok"] = STATE["mode"] == "auto"; d["ev"].set(); return
            self.asking = True; self.bell()

            def done(ok: bool | None):
                d["box"]["ok"] = bool(ok); d["ev"].set(); self.asking = False
                self.syslog(f"{'allowed' if ok else 'denied'} {d['name']}", "green" if ok else "red")
            self.push_screen(Ask(d["name"], d["args"]), done)

        def tick(self):
            self.refresh_info()
            t = self.query_one("#jobtable", DataTable)
            for jid, j in list(JOBS.items()):
                rc = j["proc"].poll()
                if rc is not None and "ended" not in j:
                    j["ended"] = time.time()
                secs = f"{int(j.get('ended', time.time()) - j['started'])}s"
                state = Text("running", "yellow") if rc is None else Text(f"exit {rc}", "green" if rc == 0 else "red")
                if jid in self.job_rows:
                    t.update_cell(jid, "state", state); t.update_cell(jid, "time", secs)
                else:
                    self.job_rows.add(jid); t.add_row(jid, state, secs, j["cmd"][:80], key=jid)
                    if self.job_sel is None: self.job_sel = jid
            j = JOBS.get(self.job_sel)
            if j and j["log"].exists():
                size = j["log"].stat().st_size
                if self.job_seen != (self.job_sel, size):
                    self.job_seen = (self.job_sel, size)
                    out = self.query_one("#jobout", RichLog); out.clear()
                    out.write(Text(j["log"].read_text(encoding="utf-8", errors="replace")[-20000:]))

        def on_data_table_row_highlighted(self, e: DataTable.RowHighlighted):
            self.job_sel = e.row_key.value if e.row_key else None

        def action_copy(self):
            if not tunnel.url:
                return self.notify("No public URL yet", severity="warning")
            self.copy_to_clipboard(tunnel.endpoint()); copy_text(tunnel.endpoint())
            self.notify("Endpoint copied - paste it into AWS Quick as the MCP server endpoint")

        def action_secret(self):
            self.show_token = not self.show_token; self.refresh_info()

        def action_mode(self):
            STATE["mode"] = MODES[(MODES.index(STATE["mode"]) + 1) % len(MODES)]
            if STATE["mode"] != "ask" and isinstance(self.screen, Ask):  # answer the open question by the new mode
                self.screen.action_answer(STATE["mode"] == "auto")
            self.syslog(f"mode: {STATE['mode']} - {MODE_HELP[STATE['mode']]}", MODE_STYLE[STATE["mode"]])
            self.refresh_info()

        def action_reconnect(self):
            if tunnel.status == "starting":
                return self.notify("Already connecting...")
            self.syslog("reconnecting the tunnel (the address may change)"); self.connect()

        def action_open_folder(self):
            open_path(ROOT)

        def action_kill_job(self):
            j = JOBS.get(self.job_sel)
            if not j or j["proc"].poll() is not None:
                return self.notify("Select a running job in the Jobs tab", severity="warning")
            _kill_tree(j["proc"]); self.syslog(f"stopped job {self.job_sel}")

    app = QuickTUI()
    return app.run() if run else app


def run_plain(tunnel: Tunnel, server_thread: threading.Thread):
    print(f"\n  quick-local: folder = {ROOT}")
    url = tunnel.start()
    if tunnel.status == "failed":
        return 1
    if not url:
        print(f"  local only: http://127.0.0.1:{PORT}/{TOKEN}/mcp")
    else:
        print("\n  AWS Quick -> Customize -> Connectors -> Create -> Cloud connector -> Model Context Protocol (MCP)")
        print("  MCP server endpoint (authentication: No authentication):")
        print(f"\n      {tunnel.endpoint()}\n")
        if not tunnel.public_url:
            print("  A new address can take 1-2 minutes to start resolving. It changes on every start;")
            print("  for a fixed one see QUICK_PUBLIC_URL in the script header.")
        print("  Keep it secret: it gives shell access to this computer. Ctrl+C to stop.")
        print("  Requests from AWS Quick will show up below:\n")
    while server_thread.is_alive():
        server_thread.join(0.5)


def main():
    global PORT
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True, encoding="utf-8", errors="replace")
    updated = self_update()
    if "--update" in sys.argv:
        sys.exit(print("  quick-local: " + ("updated" if updated else "already up to date")))
    if updated:  # start the new version; uv installs any new dependencies
        print("  quick-local: updated, restarting...")
        uv = shutil.which("uv")
        cmd = ([uv, "run", __file__] if uv else [sys.executable, __file__]) + sys.argv[1:] + ["--no-update"]
        try:
            sys.exit(subprocess.call(cmd))
        except KeyboardInterrupt:
            sys.exit(0)
    public_url = os.environ.get("QUICK_PUBLIC_URL", "").rstrip("/")
    cf_token = os.environ.get("QUICK_CF_TUNNEL_TOKEN", "")
    if cf_token and not public_url:
        sys.exit("  QUICK_CF_TUNNEL_TOKEN needs QUICK_PUBLIC_URL (the hostname routed to this tunnel)")
    if "QUICK_PORT" not in os.environ and not cf_token:  # a named tunnel points at a fixed port
        p = free_port(PORT)
        if p != PORT:
            print(f"\n  port {PORT} is busy (another program or an old quick-local), using port {p} instead")
        PORT = p
    tui = sys.stdout.isatty() and sys.stdin.isatty() and "--plain" not in sys.argv
    if tui:
        try:
            import textual  # noqa: F401
        except ImportError:
            tui = False
    import uvicorn
    server = uvicorn.Server(uvicorn.Config(build_app(), host="127.0.0.1", port=PORT, log_level="warning", log_config=None))
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    for _ in range(100):
        if server.started or not th.is_alive():
            break
        time.sleep(0.05)
    if not server.started:
        sys.exit(f"  could not start the server on 127.0.0.1:{PORT} (see quick_local.log)")
    tunnel = Tunnel(PORT, public_url, cf_token, "--no-tunnel" in sys.argv)
    code = 0
    try:
        if tui:
            STATE["tui"] = True
            run_tui(tunnel)
        else:
            code = run_plain(tunnel, th) or 0
    except KeyboardInterrupt:
        pass
    finally:
        server.should_exit = True
        for proc in [j["proc"] for j in JOBS.values()] + list(RUNNING):
            _kill_tree(proc)
        tunnel.stop()
        th.join(3)
        logging.shutdown(); sys.stdout.flush()
        os._exit(code)  # worker threads may still wait on a command or an approval; do not hang on exit


if __name__ == "__main__":
    main()
