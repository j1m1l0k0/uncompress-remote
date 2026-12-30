#!/usr/bin/env python3
"""Servidor HTTP local compatível com o modo --serve do unrar-remote (Rust).

Expõe uma pasta para o cliente Rust/GUI continuar baixando sem alterações:
  - GET /                 -> índice HTML dos arquivos de control.hash
  - GET /control.hash     -> manifesto em texto puro (sha256  tamanho  caminho)
  - GET /<caminho>        -> arquivo com Range (206), HEAD e streaming

Uso:
  python server.py --server --path "E:\\Jogos\\gta6\\game"
  python server.py --server --path "E:\\Jogos\\gta6\\game" --port 8080
"""

from __future__ import annotations

import argparse
import hashlib
import html
import os
import re
import signal
import sys
import threading
import time
import urllib.parse
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

CONTROL_HASH_NAME = "control.hash"
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
BAR_WIDTH = 24
MAX_FILE_ROWS = 5
MAX_NAME_CHARS = 60


def human_bytes(num: int) -> str:
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    value = float(num)
    idx = 0
    while value >= 1024.0 and idx < len(units) - 1:
        value /= 1024.0
        idx += 1
    return f"{value:.2f} {units[idx]}" if idx else f"{num} B"


def encode_rel_path(relative: str) -> str:
    """Mesmo percent-encoding por segmento do protocol.rs (UTF-8, '/')."""
    out = []
    for byte in relative.encode("utf-8"):
        ch = chr(byte)
        if ch.isascii() and (ch.isalnum() or ch in "-._~/"):
            out.append(ch)
        else:
            out.append(f"%{byte:02X}")
    return "".join(out)


def safe_relative_parts(name: str) -> list[str] | None:
    """Valida caminho relativo como o safe_relative + decode_rel_path do Rust."""
    if name.startswith("/") or name.startswith("\\"):
        return None
    parts: list[str] = []
    for raw in name.replace("\\", "/").split("/"):
        if raw == "" or raw == ".":
            continue
        if raw == ".." or ":" in raw:
            return None
        parts.append(raw)
    return parts if parts else None


def decode_request_path(url_path: str) -> list[str] | None:
    """Decodifica o path HTTP (percent-encoding UTF-8) em segmentos seguros."""
    segments = [s for s in url_path.split("/") if s != ""]
    decoded: list[str] = []
    for seg in segments:
        try:
            text = urllib.parse.unquote_to_bytes(seg).decode("utf-8")
        except UnicodeDecodeError:
            return None
        decoded.append(text)
    return safe_relative_parts("/".join(decoded))


def no_symlink_components(root: Path, parts: list[str]) -> bool:
    current = root
    for part in parts:
        current = current / part
        try:
            if current.is_symlink():
                return False
        except OSError:
            return False
    return True


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            block = fh.read(1024 * 1024)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def parse_control_hash(plain: bytes) -> list[tuple[str, int, str]]:
    try:
        text = plain.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("control.hash não é UTF-8 válido") from exc
    entries: list[tuple[str, int, str]] = []
    seen: set[str] = set()
    for line in text.splitlines():
        line = line.rstrip("\r")
        if not line:
            continue
        pieces = line.split("  ")
        if len(pieces) < 3:
            raise ValueError("linha inválida em control.hash")
        sha, size_text, path = pieces[0], pieces[1], "  ".join(pieces[2:])
        if not SHA256_RE.match(sha):
            raise ValueError("SHA-256 inválido em control.hash")
        if not size_text.isdigit():
            raise ValueError("tamanho inválido em control.hash")
        if safe_relative_parts(path) is None:
            raise ValueError(f"caminho inseguro em control.hash: {path}")
        if path in seen:
            raise ValueError(f"arquivo duplicado em control.hash: {path}")
        seen.add(path)
        entries.append((sha.lower(), int(size_text), path))
    return entries


def generate_control_hash(root: Path) -> tuple[bytes, list[tuple[str, int, str]], int]:
    entries: list[tuple[str, int, str]] = []
    skipped = 0

    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        current = Path(dirpath)
        # Não segue diretórios que sejam links simbólicos (mesma regra do Rust).
        dirnames[:] = [
            d for d in dirnames
            if not (current / d).is_symlink() and not os.path.islink(os.path.join(dirpath, d))
        ]
        for name in filenames:
            if current == root and (
                name.lower() == CONTROL_HASH_NAME
                or name.startswith(".control.hash.tmp-")
                or name.startswith(".unrar-remote-")
            ):
                continue
            full = current / name
            try:
                if full.is_symlink():
                    skipped += 1
                    continue
                if not full.is_file():
                    skipped += 1
                    continue
                rel = full.relative_to(root).as_posix()
                if "\n" in rel or "\r" in rel or safe_relative_parts(rel) is None:
                    skipped += 1
                    continue
                entries.append((sha256_file(full), full.stat().st_size, rel))
            except OSError as exc:
                print(f"aviso: não foi possível ler {full}: {exc}", file=sys.stderr)
                skipped += 1

    entries.sort(key=lambda e: e[2])
    text = "".join(f"{sha}  {size}  {path}\n" for sha, size, path in entries)
    plain = text.encode("utf-8")
    tmp = root / f".control.hash.tmp-{os.getpid()}-{time.time_ns()}"
    with tmp.open("wb") as fh:
        fh.write(plain)
        fh.flush()
        os.fsync(fh.fileno())
    dest = root / CONTROL_HASH_NAME
    if dest.exists():
        dest.unlink()
    os.replace(tmp, dest)
    return plain, entries, skipped


def load_or_generate_control_hash(
    root: Path, refresh: bool
) -> tuple[bytes, list[tuple[str, int, str]], bool]:
    dest = root / CONTROL_HASH_NAME
    if not refresh and dest.exists():
        plain = dest.read_bytes()
        entries = parse_control_hash(plain)
        return plain, entries, False
    plain, entries, _ = generate_control_hash(root)
    return plain, entries, True


def parse_range(header: str | None, total: int) -> tuple[int, int] | None:
    if header is None:
        return None
    text = header.strip()
    if not text.startswith("bytes="):
        return None
    spec = text[len("bytes="):].strip()
    if "," in spec:
        return None
    start_text, sep, end_text = spec.partition("-")
    if not sep:
        return None
    try:
        if start_text == "":
            suffix = int(end_text)
            if suffix <= 0 or total == 0:
                return None
            return max(0, total - suffix), total - 1
        start = int(start_text)
        if end_text == "":
            if start < 0 or start >= total:
                return None
            return start, total - 1
        end = int(end_text)
        if start < 0 or end < start or start >= total:
            return None
        return start, min(end, total - 1)
    except ValueError:
        return None


class ServerTracker:
    """Agrega as transferências por arquivo com o tamanho real de cada um."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.active: dict[int, dict] = {}
        self.files: dict[str, list[int]] = {}  # path -> [sent, total, order]
        self.next_order = 0
        self.next_id = 1

    def begin(self, path: str, start: int, end: int, total: int) -> int:
        with self.lock:
            fresh = not any(d["path"] == path for d in self.active.values())
            if fresh:
                order = self.files[path][2] if path in self.files else self.next_order
                if path not in self.files:
                    self.next_order += 1
                self.files[path] = [0, total, order]
            elif path in self.files:
                self.files[path][1] = total
            transfer_id = self.next_id
            self.next_id += 1
            self.active[transfer_id] = {
                "path": path, "start": start, "end": end, "sent": 0, "total": total,
            }
            return transfer_id

    def update(self, transfer_id: int, sent: int) -> None:
        with self.lock:
            item = self.active.get(transfer_id)
            if item is None:
                return
            delta = max(0, sent - item["sent"])
            item["sent"] = sent
            if delta > 0 and item["path"] in self.files:
                totals = self.files[item["path"]]
                totals[0] = min(totals[0] + delta, totals[1])

    def finish(self, transfer_id: int) -> None:
        with self.lock:
            self.active.pop(transfer_id, None)

    def file_progress(self) -> list[tuple[str, int, int, int, int]]:
        with self.lock:
            chunks = Counter(d["path"] for d in self.active.values())
            rows = []
            for path, (sent, total, order) in self.files.items():
                active_chunks = chunks.get(path, 0)
                if sent > 0 or active_chunks > 0:
                    rows.append((path, min(sent, total), total, active_chunks, order))
            rows.sort(key=lambda row: (row[3] == 0, row[4]))
            return rows


class TermView:
    def __init__(self, quiet: bool) -> None:
        self.quiet = quiet
        self.tty = not quiet and sys.stderr.isatty()
        self.drawn_lines = 0
        self.last_draw = 0.0
        self.last_text = ""

    def erase(self, err) -> None:
        n = self.drawn_lines
        if not self.tty or n == 0:
            return
        for _ in range(n):
            err.write("\r\x1b[K\n")
        err.write(f"\x1b[{n}A\r")
        self.drawn_lines = 0

    def draw(self, lines: list[str], force: bool = False) -> None:
        if self.quiet or not lines:
            return
        now = time.monotonic()
        gap = 0.08 if self.tty else 0.20
        if not force and self.last_draw and now - self.last_draw < gap:
            return
        text = "\n".join(lines)
        if not self.tty and not force and text == self.last_text:
            return
        self.last_draw = now
        self.last_text = text
        err = sys.stderr
        self.erase(err)
        if self.tty:
            for i, line in enumerate(lines):
                err.write(f"{line}\x1b[K")
                if i + 1 < len(lines):
                    err.write("\n")
            up = len(lines) - 1
            if up > 0:
                err.write(f"\x1b[{up}A")
            err.write("\r")
            self.drawn_lines = len(lines)
        else:
            for line in lines:
                err.write(f"{line}\n")
        err.flush()


def progress_bar(pct: float) -> str:
    pct = min(100.0, max(0.0, pct))
    filled = round((pct / 100.0) * BAR_WIDTH)
    return "#" * filled + "-" * (BAR_WIDTH - filled)


def truncate_name(name: str, max_chars: int) -> str:
    return name if len(name) <= max_chars else name[: max_chars - 3] + "..."


def server_status_lines(files: list[tuple[str, int, int, int, int]]) -> list[str]:
    sent = sum(min(row[1], row[2]) for row in files)
    total = sum(row[2] for row in files)
    pct = min(100.0, (sent / total * 100.0)) if total > 0 else 0.0
    active = sum(1 for row in files if row[3] > 0)
    bar = progress_bar(pct)
    lines = [
        f"Servidor [{bar}] {pct:5.1f}%  {active} ativo(s) - {human_bytes(sent)} transferidos"
    ]
    for path, file_sent, file_total, _chunks, _order in files[:MAX_FILE_ROWS]:
        lines.append(
            f"  -> {truncate_name(path, MAX_NAME_CHARS)}  "
            f"({human_bytes(min(file_sent, file_total))} / {human_bytes(file_total)})"
        )
    return lines


class RemoteHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False

    def __init__(self, address, folder: Path, tracker: ServerTracker, manifest: bytes):
        self.folder = folder
        self.tracker = tracker
        self.manifest = manifest
        super().__init__(address, RemoteHandler)


class RemoteHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: RemoteHTTPServer

    def log_message(self, fmt: str, *args) -> None:
        pass  # O painel de progresso substitui o log de requisições.

    def handle_one_request(self) -> None:
        try:
            super().handle_one_request()
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError):
            # Cliente fechou a conexão durante um chunk; não interrompe o servidor.
            self.close_connection = True

    def _empty(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _handle(self, head_only: bool) -> None:
        try:
            path = urllib.parse.urlsplit(self.path).path
        except ValueError:
            self._empty(400)
            return
        if path in ("/", ""):
            body = self.index_html().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not head_only:
                self.wfile.write(body)
            return
        if path == f"/{CONTROL_HASH_NAME}":
            body = self.server.manifest
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not head_only:
                self.wfile.write(body)
            return

        parts = decode_request_path(path)
        if parts is None or not no_symlink_components(self.server.folder, parts):
            self._empty(404)
            return
        full = self.server.folder.joinpath(*parts)
        try:
            st = full.stat()
            if not os.path.isfile(full) or full.is_symlink():
                self._empty(404)
                return
        except OSError:
            self._empty(404)
            return
        total = st.st_size
        start, end = 0, max(0, total - 1)
        partial = False
        rng = self.headers.get("Range")
        if rng is not None:
            parsed = parse_range(rng, total)
            if parsed is None:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{total}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            start, end = parsed
            partial = True
        length = 0 if total == 0 else end - start + 1
        self.send_response(206 if partial else 200)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        if partial:
            self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
        self.end_headers()
        if head_only or length == 0:
            return

        rel = "/".join(parts)
        transfer_id = self.server.tracker.begin(rel, start, end, total)
        try:
            with full.open("rb") as fh:
                fh.seek(start)
                sent = 0
                while sent < length:
                    block = fh.read(min(64 * 1024, length - sent))
                    if not block:
                        break
                    self.wfile.write(block)
                    sent += len(block)
                    self.server.tracker.update(transfer_id, sent)
                self.wfile.flush()
        except OSError:
            # Cliente desconectou: o servidor continua atendendo os demais.
            self.close_connection = True
        finally:
            self.server.tracker.finish(transfer_id)

    def index_html(self) -> str:
        out = [
            "<!doctype html><html><head><meta charset=\"utf-8\"><title>Arquivos</title></head><body>\n",
            "<h1>Arquivos compartilhados</h1>\n",
            "<p><a href=\"/control.hash\">control.hash</a> (SHA-256 / tamanho / caminho)</p>\n<ul>\n",
        ]
        for sha, size, path in parse_control_hash(self.server.manifest):
            out.append(
                f'<li><a href="/{encode_rel_path(path)}">{html.escape(path, quote=True)}</a>'
                f" ({size} bytes)</li>\n"
            )
        out.append("</ul></body></html>\n")
        return "".join(out)

    def do_GET(self) -> None:
        self._handle(False)

    def do_HEAD(self) -> None:
        self._handle(True)

    def do_POST(self) -> None:
        self._empty(405)

    def do_PUT(self) -> None:
        self._empty(405)

    def do_DELETE(self) -> None:
        self._empty(405)


class ProgressReporter:
    def __init__(self, tracker: ServerTracker, quiet: bool) -> None:
        self.tracker = tracker
        self.view = TermView(quiet)
        self.quiet = quiet
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        if not self.quiet:
            self.thread.start()

    def _run(self) -> None:
        while not self.stop_event.is_set():
            self.view.draw(server_status_lines(self.tracker.file_progress()))
            self.stop_event.wait(0.05)

    def stop(self) -> int:
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(timeout=1.0)
        self.view.erase(sys.stderr)
        sys.stderr.flush()
        return sum(row[1] for row in self.tracker.file_progress())


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Servidor HTTP compatível com o cliente unrar-remote (Rust/GUI)."
    )
    parser.add_argument(
        "--server", action="store_true", help="Inicia o servidor HTTP (padrão quando --path é dado)."
    )
    parser.add_argument("--path", required=True, help="Pasta cujos arquivos serão compartilhados")
    parser.add_argument("--port", type=int, default=8080, help="Porta local (padrão: 8080, 0 = livre)")
    parser.add_argument("--host", default="127.0.0.1", help="Endereço de bind (padrão: 127.0.0.1)")
    parser.add_argument(
        "--update-hash", action="store_true", help="Recria control.hash mesmo se já existir"
    )
    parser.add_argument("--quiet", action="store_true", help="Não mostra o painel de progresso")
    args = parser.parse_args()

    if not 0 <= args.port <= 65535:
        parser.error("--port deve estar entre 0 e 65535")
    root = Path(args.path).expanduser().resolve()
    if not root.is_dir():
        print(f"pasta não encontrada: {root}", file=sys.stderr)
        return 1

    try:
        manifest, entries, regenerated = load_or_generate_control_hash(root, args.update_hash)
    except (OSError, ValueError) as exc:
        print(f"control.hash inválido ({exc}); use --update-hash para recriar", file=sys.stderr)
        return 1

    total = sum(size for _sha, size, _path in entries)
    if not args.quiet:
        label = (
            "control.hash ready"
            if regenerated
            else "reusing existing control.hash (use --update-hash to recreate)"
        )
        print(f"{label}: {len(entries)} file(s) ({human_bytes(total)}) in {root}")

    tracker = ServerTracker()
    try:
        httpd = RemoteHTTPServer((args.host, args.port), root, tracker, manifest)
    except OSError as exc:
        print(f"Servidor HTTP falhou: {exc}", file=sys.stderr)
        return 1
    addr = httpd.server_address
    host, port = addr[0], addr[1]
    if not args.quiet:
        print(f"listening on http://{host}:{port} (plain HTTP file server)")
        print(f"expose with: cloudflared tunnel --url http://{host}:{port}")

    reporter = ProgressReporter(tracker, args.quiet)
    reporter.start()

    def handle_sigint(_signum, _frame):
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, handle_sigint)
    try:
        httpd.serve_forever(poll_interval=0.1)
    except KeyboardInterrupt:
        pass
    finally:
        transferred = reporter.stop()
        httpd.server_close()
        if not args.quiet:
            print(f"total transferido pelo servidor: {human_bytes(transferred)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
