"""Bounded streaming log writer, generic error-anchor summaries, and safe log reader."""

from __future__ import annotations

import codecs
import hashlib
import fcntl
import os
import re
import stat
import threading
from collections import deque
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO, Iterator

from agy_bus import db

DEFAULT_MAX_LOG_BYTES = 10 * 1024 * 1024
SERVICE_LOG_FILENAMES: tuple[str, ...] = (
    "mcp_server.log",
    "worker.launchd.stdout.log",
    "worker.launchd.stderr.log",
)
DEFAULT_SERVICE_LOG_MAX_BYTES = 512 * 1024
SERVICE_LOG_WARN_TOTAL_BYTES = 5 * 1024 * 1024
MAX_LINE_PARSE_BYTES = 16 * 1024
SUCCESS_SUMMARY_CHARS = 1500
FAILURE_SUMMARY_CHARS = 3800
SCAN_BYTES = 1024 * 1024

HEAD_LINE_LIMIT = 20
TAIL_LINE_LIMIT = 80
LINE_CHAR_CAP = 400
ANCHOR_BEFORE = 3
ANCHOR_AFTER = 10
MAX_RECENT_ANCHORS = 5
MAX_WINDOWS_IN_SUMMARY = 3

ANSI = re.compile(r"\x1b\[[0-9;:?]*[ -/]*[@-~]")
CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
HEADER_COMMAND_PREVIEW_CHARS = 4096
ANCHOR_RE = re.compile(
    r"(?:"
    r"AssertionError"
    r"|\b\w*Error:"
    r"|\bException\b"
    r"|\bFAIL\b"
    r"|^\s*(?:✖|not ok)\s"
    r"|^\s*\d+:\d+\s+error\b"
    r"|Traceback \(most recent call last\)"
    r"|\bpanic:"
    r"|\berror\[E\d+\]"
    r"|\bERR_[A-Z_]+"
    r"|^\s*fatal:"
    r"|^\s*error:"
    r")"
)
FOOTER = re.compile(
    rb"\n--- RESULT ---\n"
    rb"finished_at: [^\n]+\n"
    rb"status: \w+\n"
    rb"exit_code: (?:-?\d+|None)\n"
    rb"(?:note: [^\n]+\n)?"
    rb"(?:output_lines: \d+\n)?"
    rb"(?:log_bytes: \d+\n)?"
    rb"(?:log_capped: (?:true|false)\n)?"
    rb"(?:token_usage: [^\n]+\n)?"
    rb"(?:denied_actions: [^\n]+\n)?"
    rb"(?:\n--- GIT DIFF STAT ---\n[\s\S]*)?"
    rb"\Z"
)


def _sanitize_header_value(value: str, limit: int | None = None) -> str:
    cleaned = CONTROL_CHARS_RE.sub(" ", value.replace("\r", " ").replace("\n", " ").replace("\t", " "))
    if limit is not None and len(cleaned) > limit:
        return cleaned[: max(0, limit - 1)] + "…"
    return cleaned


def _sanitize_summary_text(text: str) -> str:
    return CONTROL_CHARS_RE.sub("", ANSI.sub("", text))


def _cap_line(text: str, limit: int = LINE_CHAR_CAP) -> str:
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)] + "…"


def _format_window(win: dict[str, Any]) -> str:
    header = f"[lines {win['start_line']}-{win['end_line']}]"
    body = [line for _, line in win["lines"]]
    return "\n".join([header, *body])


class BoundedLogWriter:
    """Thread-safe streaming writer enforcing a disk cap while maintaining bounded evidence buffers."""

    def __init__(
        self,
        task_id: str,
        log_path: Path,
        cwd: str,
        workspace_key: str,
        command: str,
        max_log_bytes: int = DEFAULT_MAX_LOG_BYTES,
    ) -> None:
        self.task_id = task_id
        self.log_path = log_path
        self.max_log_bytes = max(0, int(max_log_bytes))
        self.log_bytes = 0
        self.log_capped = False
        self.log_failed = False
        self.output_lines = 0
        self._disk_lines = 0
        self._disk_partial = False
        self._lock = threading.Lock()
        self._closed = False
        self._fh: BinaryIO | None = None

        self._pending_line = bytearray()
        self._pending_has_data = False
        self._pending_overflow = False

        self._full_decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._full_chunks: list[str] = []
        self._full_chars = 0
        self._full_overflow = False

        self._head_lines: list[tuple[int, str]] = []
        self._tail_lines: deque[tuple[int, str]] = deque(maxlen=TAIL_LINE_LIMIT)
        self._prev_lines: deque[tuple[int, str]] = deque(maxlen=ANCHOR_BEFORE)
        self._first_anchor: dict[str, Any] | None = None
        self._recent_anchors: deque[dict[str, Any]] = deque(maxlen=MAX_RECENT_ANCHORS)

        self._open_and_write_header(cwd=cwd, workspace_key=workspace_key, command=command)

    def _open_and_write_header(self, cwd: str, workspace_key: str, command: str) -> None:
        fd: int | None = None
        try:
            parent = self.log_path.parent
            if parent.is_symlink():
                self.log_failed = True
                return
            parent.mkdir(parents=True, exist_ok=True)
            if parent.is_symlink():
                self.log_failed = True
                return
            try:
                os.chmod(parent, 0o700)
            except OSError:
                pass
            fd = os.open(
                str(self.log_path),
                os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                0o600,
            )
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                os.close(fd)
                fd = None
                self.log_failed = True
                return
            os.ftruncate(fd, 0)
            self._fh = os.fdopen(fd, "wb")
            fd = None
            safe_tid = _sanitize_header_value(self.task_id)
            safe_cwd = _sanitize_header_value(cwd)
            safe_ws = _sanitize_header_value(workspace_key)
            safe_cmd = _sanitize_header_value(command, limit=HEADER_COMMAND_PREVIEW_CHARS)
            header = "\n".join(
                [
                    f"=== agy-bus task: {safe_tid} ===",
                    f"started_at: {db.utc_now_iso()}",
                    f"cwd: {safe_cwd}",
                    f"workspace_key: {safe_ws}",
                    f"command: {safe_cmd}",
                    "",
                    "--- STREAM OUTPUT ---",
                    "",
                ]
            ).encode("utf-8", errors="replace")
            self._fh.write(header)
            self._fh.flush()
        except OSError:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            self.log_failed = True
            self._close_fh_locked()

    def _close_fh_locked(self) -> None:
        if self._fh is not None:
            try:
                self._fh.close()
            except OSError:
                self.log_failed = True
            finally:
                self._fh = None

    def _record_disk_lines_locked(self, chunk: bytes) -> None:
        if not chunk:
            return
        newlines = chunk.count(b"\n")
        if newlines:
            self._disk_lines += newlines
            self._disk_partial = not chunk.endswith(b"\n")
        else:
            self._disk_partial = True

    def _feed_verbatim_locked(self, data: bytes) -> None:
        if self._full_overflow:
            return
        if self.log_capped:
            self._full_overflow = True
            self._full_chunks.clear()
            return
        decoded = self._full_decoder.decode(data, final=False)
        if not decoded:
            return
        if self._full_chars + len(decoded) > FAILURE_SUMMARY_CHARS:
            self._full_overflow = True
            self._full_chunks.clear()
            return
        self._full_chunks.append(decoded)
        self._full_chars += len(decoded)

    def _flush_verbatim_decoder_locked(self) -> None:
        if self._full_overflow:
            return
        tail = self._full_decoder.decode(b"", final=True)
        if not tail:
            return
        if self._full_chars + len(tail) > FAILURE_SUMMARY_CHARS:
            self._full_overflow = True
            self._full_chunks.clear()
            return
        self._full_chunks.append(tail)
        self._full_chars += len(tail)

    def _feed_analysis_bytes_locked(self, data: bytes) -> None:
        start = 0
        total = len(data)
        while start < total:
            nl_idx = data.find(b"\n", start)
            if nl_idx < 0:
                piece = data[start:]
                if piece:
                    self._pending_has_data = True
                    if not self._pending_overflow:
                        room = MAX_LINE_PARSE_BYTES - len(self._pending_line)
                        if room > 0:
                            self._pending_line.extend(piece[:room])
                        if len(piece) > room:
                            self._pending_overflow = True
                break

            piece = data[start:nl_idx]
            if piece and not self._pending_overflow:
                room = MAX_LINE_PARSE_BYTES - len(self._pending_line)
                if room > 0:
                    self._pending_line.extend(piece[:room])
                if len(piece) > room:
                    self._pending_overflow = True
            self._finish_line_locked(bytes(self._pending_line), truncated_line=self._pending_overflow)
            self._pending_line.clear()
            self._pending_has_data = False
            self._pending_overflow = False
            start = nl_idx + 1

    def _finish_line_locked(self, raw_line: bytes, truncated_line: bool = False) -> None:
        self.output_lines += 1
        lineno = self.output_lines
        decoded = raw_line.decode("utf-8", "replace")
        if decoded.endswith("\r"):
            decoded = decoded[:-1]
        clean_for_display = _sanitize_summary_text(decoded)
        display = _cap_line(clean_for_display + ("…" if truncated_line and len(clean_for_display) < LINE_CHAR_CAP else ""))

        if len(self._head_lines) < HEAD_LINE_LIMIT:
            self._head_lines.append((lineno, display))
        self._tail_lines.append((lineno, display))

        # Feed open trailing context for preserved windows.
        seen_ids: set[int] = set()
        if self._first_anchor is not None:
            seen_ids.add(id(self._first_anchor))
            if lineno <= self._first_anchor["target_end"] and lineno > self._first_anchor["end_line"]:
                self._first_anchor["lines"].append((lineno, display))
                self._first_anchor["end_line"] = lineno
        for win in self._recent_anchors:
            if id(win) in seen_ids:
                continue
            if lineno <= win["target_end"] and lineno > win["end_line"]:
                win["lines"].append((lineno, display))
                win["end_line"] = lineno

        clean_for_match = ANSI.sub("", decoded)
        if ANCHOR_RE.search(clean_for_match):
            last_target = self._recent_anchors[-1]["target_end"] if self._recent_anchors else 0
            if lineno > last_target:
                context_before = list(self._prev_lines)
                start_line = context_before[0][0] if context_before else lineno
                win: dict[str, Any] = {
                    "anchor_line": lineno,
                    "start_line": start_line,
                    "end_line": lineno,
                    "target_end": lineno + ANCHOR_AFTER,
                    "lines": [*context_before, (lineno, display)],
                }
                if self._first_anchor is None:
                    self._first_anchor = win
                self._recent_anchors.append(win)

        self._prev_lines.append((lineno, display))

    def write_bytes(self, data: bytes) -> None:
        """Persist body bytes up to max_log_bytes and feed bounded in-memory line analyzers."""
        if not data:
            return
        with self._lock:
            if self._closed:
                return
            if self._fh is not None and not self.log_failed and not self.log_capped:
                remaining = self.max_log_bytes - self.log_bytes
                if remaining <= 0:
                    self.log_capped = True
                else:
                    chunk = data[:remaining]
                    try:
                        self._fh.write(chunk)
                        self._fh.flush()
                        self.log_bytes += len(chunk)
                        self._record_disk_lines_locked(chunk)
                    except OSError:
                        self.log_failed = True
                    if len(chunk) < len(data):
                        self.log_capped = True

            self._feed_verbatim_locked(data)
            self._feed_analysis_bytes_locked(data)

    def persisted_lines(self) -> int:
        with self._lock:
            return self._disk_lines + (1 if self._disk_partial else 0)

    def finalize(
        self,
        status: str,
        exit_code: int | None,
        note: str | None = None,
        extra_footer_lines: list[str] | None = None,
    ) -> None:
        """Flush unterminated trailing line, append RESULT footer, and close log file."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._flush_verbatim_decoder_locked()
            if self._pending_has_data:
                self._finish_line_locked(bytes(self._pending_line), truncated_line=self._pending_overflow)
                self._pending_line.clear()
                self._pending_has_data = False
                self._pending_overflow = False

            if self._fh is not None and not self.log_failed:
                footer_lines = [
                    "",
                    "--- RESULT ---",
                    f"finished_at: {db.utc_now_iso()}",
                    f"status: {status}",
                    f"exit_code: {exit_code}",
                ]
                if note:
                    safe_note = note.replace("\r", " ").replace("\n", " ")
                    footer_lines.append(f"note: {safe_note}")
                footer_lines.append(f"output_lines: {self.output_lines}")
                footer_lines.append(f"log_bytes: {self.log_bytes}")
                footer_lines.append(f"log_capped: {'true' if self.log_capped else 'false'}")
                if extra_footer_lines:
                    footer_lines.extend(extra_footer_lines)
                footer_lines.append("")
                try:
                    self._fh.write("\n".join(footer_lines).encode("utf-8", errors="replace"))
                    self._fh.flush()
                except OSError:
                    self.log_failed = True
            self._close_fh_locked()

    def _select_windows_locked(self) -> list[dict[str, Any]]:
        candidates: list[dict[str, Any]] = []
        seen_starts: set[int] = set()
        ordered: list[dict[str, Any]] = []
        if self._first_anchor is not None:
            ordered.append(self._first_anchor)
        ordered.extend(self._recent_anchors)
        for win in ordered:
            start = win["start_line"]
            if start in seen_starts:
                continue
            seen_starts.add(start)
            candidates.append(win)
        if len(candidates) <= MAX_WINDOWS_IN_SUMMARY:
            return candidates
        # Preserve first anchor for root cause plus the latest distinct anchors.
        return [candidates[0], *candidates[-(MAX_WINDOWS_IN_SUMMARY - 1) :]]

    def _head_tail_text(self, room: int) -> tuple[str, str]:
        if room <= 0:
            return "", ""
        head_budget = int(room * 0.3)
        tail_budget = room - head_budget

        head_parts: list[str] = []
        used_head = 0
        for _, line in self._head_lines:
            piece = line + "\n"
            if head_parts and used_head + len(piece) > head_budget:
                break
            if not head_parts and len(piece) > head_budget:
                head_parts.append(line[:head_budget])
                used_head = len(head_parts[0])
                break
            head_parts.append(piece)
            used_head += len(piece)

        tail_rev: list[str] = []
        used_tail = 0
        for _, line in reversed(self._tail_lines):
            piece = line + "\n"
            if tail_rev and used_tail + len(piece) > tail_budget:
                break
            if not tail_rev and len(piece) > tail_budget:
                tail_rev.append(line[-tail_budget:])
                used_tail = len(tail_rev[0])
                break
            tail_rev.append(piece)
            used_tail += len(piece)
        tail_parts = list(reversed(tail_rev))
        return "".join(head_parts).rstrip("\n"), "".join(tail_parts).rstrip("\n")

    def build_summary(
        self,
        status: str,
        exit_code: int | None,
        reason: str = "",
    ) -> tuple[str, bool, dict[str, Any] | None]:
        """Build a bounded character-budgeted summary with optional structured evidence."""
        del exit_code  # Reason already carries exit details when relevant.
        budget = SUCCESS_SUMMARY_CHARS if status == "done" else FAILURE_SUMMARY_CHARS
        with self._lock:
            log_warn = "Log unavailable or incomplete.\n" if self.log_failed else ""
            cap_warn = (
                f"[log capped at {self.log_bytes} bytes; {self._disk_lines + (1 if self._disk_partial else 0)} readable lines on disk]\n"
                if self.log_capped
                else ""
            )
            prefix = log_warn + cap_warn + (f"{reason}\n" if reason else "")
            readable_lines = self._disk_lines + (1 if self._disk_partial else 0)
            can_read_back = not self.log_failed and readable_lines > 0

            if not self.log_capped and not self._full_overflow:
                verbatim = _sanitize_summary_text("".join(self._full_chunks))
                if not verbatim and not prefix:
                    return "(no output)", False, None
                if not verbatim:
                    return prefix.rstrip("\n")[:budget], False, None
                combined = prefix + verbatim
                if len(combined) <= budget:
                    return combined, False, None

            marker = (
                "\n...[truncated; use read_task_output]\n"
                if can_read_back
                else "\n...[truncated]\n"
            )
            if len(prefix) + len(marker) >= budget:
                trimmed_marker = marker.strip("\n")
                head_room = max(0, budget - len(trimmed_marker))
                text = (prefix[:head_room].rstrip() + trimmed_marker)[:budget]
                return text, True, None

            room = budget - len(prefix) - len(marker)

            if status == "done":
                head_text, tail_text = self._head_tail_text(room)
                summary = (prefix + head_text + marker + tail_text)[:budget]
                evidence = (
                    {
                        "next_read": {
                            "task_id": self.task_id,
                            "start_line": max(1, readable_lines - 60),
                            "end_line": readable_lines,
                        }
                    }
                    if can_read_back
                    else None
                )
                return summary, True, evidence

            windows = self._select_windows_locked()
            if not windows:
                head_text, tail_text = self._head_tail_text(room)
                summary = (prefix + head_text + marker + tail_text)[:budget]
                evidence = (
                    {
                        "next_read": {
                            "task_id": self.task_id,
                            "start_line": max(1, readable_lines - 60),
                            "end_line": readable_lines,
                        }
                    }
                    if can_read_back
                    else None
                )
                return summary, True, evidence

            # Reserve space for trailing tail lines if they do not overlap the last anchor window.
            last_win_end = max(w["end_line"] for w in windows)
            extra_tail_lines = [(ln, txt) for ln, txt in self._tail_lines if ln > last_win_end][-12:]
            tail_block = ""
            if extra_tail_lines:
                tail_budget = min(700, room // 4)
                chosen: list[str] = []
                used = 0
                for _, txt in reversed(extra_tail_lines):
                    cost = len(txt) + 1
                    if chosen and used + cost > tail_budget:
                        break
                    if not chosen and cost > tail_budget:
                        chosen.append(txt[-tail_budget:])
                        break
                    chosen.append(txt)
                    used += cost
                tail_block = "\n".join(reversed(chosen))

            tail_cost = len(tail_block) + (1 if tail_block else 0)
            windows_budget = max(0, room - tail_cost)
            rendered_windows: list[str] = []
            used_windows = 0
            selected_meta: list[dict[str, int]] = []
            for win in windows:
                block = _format_window(win)
                sep = 2 if rendered_windows else 0
                if used_windows + sep + len(block) <= windows_budget:
                    rendered_windows.append(block)
                    used_windows += sep + len(block)
                    selected_meta.append(
                        {
                            "start_line": win["start_line"],
                            "end_line": win["end_line"],
                            "anchor_line": win["anchor_line"],
                        }
                    )
                elif not rendered_windows:
                    clipped = block[: max(0, windows_budget)].rstrip("\n")
                    if clipped:
                        rendered_windows.append(clipped)
                        selected_meta.append(
                            {
                                "start_line": win["start_line"],
                                "end_line": win["end_line"],
                                "anchor_line": win["anchor_line"],
                            }
                        )
                    break

            body_parts: list[str] = []
            if rendered_windows:
                body_parts.append("\n\n".join(rendered_windows))
            if tail_block:
                body_parts.append(tail_block)
            summary = (prefix + marker.join([body_parts[0], body_parts[1]]) if len(body_parts) == 2 else prefix + (body_parts[0] if body_parts else "") + marker)
            summary = summary[:budget]

            evidence = None
            if can_read_back and selected_meta:
                in_disk_meta = [m for m in selected_meta if m["start_line"] <= readable_lines]
                if in_disk_meta:
                    clamped_meta = [
                        {
                            "start_line": m["start_line"],
                            "end_line": min(m["end_line"], readable_lines),
                            "anchor_line": min(m["anchor_line"], readable_lines),
                        }
                        for m in in_disk_meta
                    ]
                    primary = clamped_meta[0]
                    next_start = max(1, primary["start_line"] - 10)
                    next_end = max(next_start, min(primary["end_line"] + 40, readable_lines))
                    evidence = {
                        "windows": clamped_meta,
                        "next_read": {
                            "task_id": self.task_id,
                            "start_line": next_start,
                            "end_line": next_end,
                        },
                    }
                else:
                    evidence = {
                        "next_read": {
                            "task_id": self.task_id,
                            "start_line": max(1, readable_lines - 60),
                            "end_line": readable_lines,
                        },
                    }
            elif can_read_back:
                evidence = {
                    "next_read": {
                        "task_id": self.task_id,
                        "start_line": max(1, readable_lines - 60),
                        "end_line": readable_lines,
                    }
                }
            return summary, True, evidence


def _bounds(fh: BinaryIO, task_id: str, size: int, live: bool) -> tuple[int, int, bool]:
    if fh.readline(256) != f"=== agy-bus task: {task_id} ===\n".encode():
        raise ValueError
    for _ in range(6):
        if fh.readline(SCAN_BYTES) == b"--- STREAM OUTPUT ---\n":
            break
    else:
        raise ValueError
    start = fh.tell()
    if start > size:
        raise ValueError
    fh.seek(max(start, size - 65536))
    base = fh.tell()
    tail = fh.read(size - base)
    if not live:
        marker = tail.rfind(b"\n--- RESULT ---\n")
        if marker >= 0 and FOOTER.match(tail, marker):
            return start, base + marker, False
        return start, size, False
    while b"\n" not in tail and base > start:
        previous = max(start, base - 65536)
        fh.seek(previous)
        tail = fh.read(base - previous)
        base = previous
    nl_pos = tail.rfind(b"\n")
    if nl_pos < 0:
        # Live task has output bytes but no newline yet; surface partial bytes safely.
        return start, size, size > start
    return start, base + nl_pos + 1, False


def _trim_incomplete_utf8_tail(data: bytes) -> bytes:
    n = len(data)
    if n == 0:
        return data
    for back in range(1, min(4, n) + 1):
        b = data[n - back]
        if b < 0x80:
            return data
        if b >= 0xC0:
            if b < 0xC2 or b > 0xF4:
                return data
            if b < 0xE0:
                needed = 2
            elif b < 0xF0:
                needed = 3
            else:
                needed = 4
            return data if back >= needed else data[: n - back]
    return data


def _decode_chunk(raw: bytes, complete: bool) -> tuple[str, int]:
    usable = raw if complete else _trim_incomplete_utf8_tail(raw)
    return usable.decode("utf-8", "replace"), len(usable)


def _utf8_span_error_handler(exc: UnicodeError) -> tuple[str, int]:
    if not isinstance(exc, UnicodeDecodeError):
        raise exc
    return (chr(0xD800 + (exc.end - exc.start)), exc.end)


codecs.register_error("agybus_utf8_span", _utf8_span_error_handler)


def _byte_offset_for_chars(raw: bytes, char_count: int) -> int:
    if char_count <= 0:
        return 0
    decoded = raw.decode("utf-8", "replace")
    if char_count >= len(decoded):
        return len(raw)
    try:
        raw.decode("utf-8")
        return len(decoded[:char_count].encode("utf-8"))
    except UnicodeDecodeError:
        prefix = raw.decode("utf-8", "agybus_utf8_span")[:char_count]
        return sum(
            (ord(ch) - 0xD800) if "\ud800" <= ch <= "\udfff" else len(ch.encode("utf-8"))
            for ch in prefix
        )


def _open_log(path: str, flags: int) -> int:
    return os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)


@contextmanager
def open_regular_log_readonly(
    path: Path,
    *,
    mode: str = "rb",
    expected_dir: Path | None = None,
    encoding: str | None = None,
    errors: str | None = None,
) -> Iterator[tuple[Any, os.stat_result]]:
    """Open a regular log file safely with O_NOFOLLOW | O_NONBLOCK and S_ISREG fstat verification."""
    if expected_dir is not None and expected_dir.is_symlink():
        raise OSError(f"Refusing symlinked logs directory: {expected_dir}")
    kwargs: dict[str, Any] = {"opener": _open_log}
    if "b" not in mode:
        kwargs["encoding"] = encoding or "utf-8"
        kwargs["errors"] = errors or "replace"
    with open(path, mode, **kwargs) as fh:
        info = os.fstat(fh.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise OSError(f"Refusing non-regular log file: {path}")
        yield fh, info


def _pread_all(fd: int, offset: int, length: int) -> bytes:
    chunks: list[bytes] = []
    remaining = length
    pos = offset
    while remaining > 0:
        chunk = os.pread(fd, remaining, pos)
        if not chunk:
            break
        chunks.append(chunk)
        pos += len(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _pwrite_all(fd: int, offset: int, data: bytes) -> None:
    view = memoryview(data)
    written_total = 0
    total = len(view)
    while written_total < total:
        written = os.pwrite(fd, view[written_total:], offset + written_total)
        if written <= 0:
            raise OSError("Short write (0 bytes written) while truncating service log")
        written_total += written


def inspect_service_logs(bus_dir: Path) -> dict[str, Any]:
    """Read-only size audit of whitelisted MCP/LaunchAgent service logs without following symlinks."""
    try:
        logs_dir = db.get_logs_dir(bus_dir)
    except (OSError, RuntimeError):
        return {
            "logs_dir_unsafe": True,
            "logs_dir_exists": False,
            "files": {},
            "total_bytes": 0,
            "skipped_unsafe": [],
        }

    try:
        dir_st = os.lstat(logs_dir)
    except FileNotFoundError:
        return {
            "logs_dir_unsafe": False,
            "logs_dir_exists": False,
            "files": {},
            "total_bytes": 0,
            "skipped_unsafe": [],
        }
    except OSError:
        return {
            "logs_dir_unsafe": True,
            "logs_dir_exists": False,
            "files": {},
            "total_bytes": 0,
            "skipped_unsafe": [],
        }

    if stat.S_ISLNK(dir_st.st_mode) or not stat.S_ISDIR(dir_st.st_mode):
        return {
            "logs_dir_unsafe": True,
            "logs_dir_exists": True,
            "files": {},
            "total_bytes": 0,
            "skipped_unsafe": [],
        }

    files: dict[str, int] = {}
    skipped_unsafe: list[str] = []
    total_bytes = 0
    for fname in SERVICE_LOG_FILENAMES:
        fpath = logs_dir / fname
        try:
            st = os.lstat(fpath)
        except FileNotFoundError:
            continue
        except OSError:
            skipped_unsafe.append(fname)
            continue
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
            skipped_unsafe.append(fname)
            continue
        size = int(st.st_size)
        files[fname] = size
        total_bytes += size

    return {
        "logs_dir_unsafe": False,
        "logs_dir_exists": True,
        "files": files,
        "total_bytes": total_bytes,
        "skipped_unsafe": skipped_unsafe,
    }


def _compute_service_log_tail(fd: int, before_bytes: int, max_bytes: int) -> bytes:
    offset = before_bytes - max_bytes
    tail = _pread_all(fd, offset, max_bytes)
    if len(tail) != max_bytes:
        raise OSError("Service log changed while reading; retry")
    if offset > 0 and os.pread(fd, 1, offset - 1) == b"\n":
        return tail
    nl_idx = tail.find(b"\n")
    if nl_idx >= 0 and nl_idx + 1 < len(tail):
        return tail[nl_idx + 1 :]
    return tail


def clean_service_logs(
    bus_dir: Path,
    *,
    max_bytes: int = DEFAULT_SERVICE_LOG_MAX_BYTES,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Safely inspect or truncate whitelisted service logs in place (preserving inodes, never unlinking)."""
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0:
        raise ValueError(f"max_bytes must be a non-negative integer, got: {max_bytes!r}")

    logs_dir = db.get_logs_dir(bus_dir)
    try:
        dir_st = os.lstat(logs_dir)
    except FileNotFoundError:
        return {
            "files_checked": 0,
            "files_cleaned": 0,
            "freed_bytes": 0,
            "would_reclaim_bytes": 0,
            "skipped_unsafe": [],
            "errors": {},
            "max_bytes": max_bytes,
            "dry_run": bool(dry_run),
            "details": {},
        }
    if stat.S_ISLNK(dir_st.st_mode):
        raise OSError(f"Refusing symlinked logs directory: {logs_dir}")
    if not stat.S_ISDIR(dir_st.st_mode):
        raise OSError(f"Logs path is not a directory: {logs_dir}")

    dir_fd = os.open(str(logs_dir), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fdir_st = os.fstat(dir_fd)
        if (fdir_st.st_dev, fdir_st.st_ino) != (dir_st.st_dev, dir_st.st_ino):
            raise OSError(f"Logs directory changed while opening: {logs_dir}")

        files_checked = 0
        files_cleaned = 0
        total_freed = 0
        skipped_unsafe: list[str] = []
        details: dict[str, dict[str, int]] = {}
        errors: dict[str, str] = {}
        open_flags = (os.O_RDONLY if dry_run else os.O_RDWR) | os.O_NOFOLLOW | os.O_NONBLOCK

        for fname in SERVICE_LOG_FILENAMES:
            try:
                lst = os.lstat(fname, dir_fd=dir_fd)
            except FileNotFoundError:
                continue
            except OSError:
                skipped_unsafe.append(fname)
                continue
            if not stat.S_ISREG(lst.st_mode) or lst.st_nlink != 1:
                skipped_unsafe.append(fname)
                continue

            try:
                fd = os.open(fname, open_flags, dir_fd=dir_fd)
            except OSError:
                skipped_unsafe.append(fname)
                continue
            try:
                fcntl.flock(fd, fcntl.LOCK_SH if dry_run else fcntl.LOCK_EX)
                fst = os.fstat(fd)
                if not stat.S_ISREG(fst.st_mode) or fst.st_nlink != 1:
                    skipped_unsafe.append(fname)
                    continue
                cur_dir_st = os.lstat(logs_dir)
                if stat.S_ISLNK(cur_dir_st.st_mode) or (cur_dir_st.st_dev, cur_dir_st.st_ino) != (
                    fdir_st.st_dev,
                    fdir_st.st_ino,
                ):
                    raise OSError(f"Logs directory changed during service log maintenance: {logs_dir}")
                cur_lst = os.lstat(fname, dir_fd=dir_fd)
                if not stat.S_ISREG(cur_lst.st_mode) or (cur_lst.st_dev, cur_lst.st_ino) != (
                    fst.st_dev,
                    fst.st_ino,
                ):
                    skipped_unsafe.append(fname)
                    continue

                if dry_run and not os.access(fname, os.W_OK, dir_fd=dir_fd, follow_symlinks=False):
                    skipped_unsafe.append(fname)
                    continue
                before_bytes = int(fst.st_size)
                files_checked += 1

                if max_bytes == 0:
                    after_bytes = 0
                    if not dry_run:
                        if stat.S_IMODE(fst.st_mode) != 0o600:
                            os.fchmod(fd, 0o600)
                        if before_bytes > 0:
                            os.ftruncate(fd, 0)
                elif before_bytes > max_bytes:
                    kept = _compute_service_log_tail(fd, before_bytes, max_bytes)
                    after_bytes = len(kept)
                    if not dry_run:
                        if stat.S_IMODE(fst.st_mode) != 0o600:
                            os.fchmod(fd, 0o600)
                        current = os.fstat(fd)
                        if current.st_size != before_bytes or current.st_mtime_ns != fst.st_mtime_ns:
                            raise OSError("Service log changed during cleanup; retry")
                        _pwrite_all(fd, 0, kept)
                        os.ftruncate(fd, len(kept))
                else:
                    after_bytes = before_bytes
                    if not dry_run and stat.S_IMODE(fst.st_mode) != 0o600:
                        os.fchmod(fd, 0o600)

                freed = max(0, before_bytes - after_bytes)
                if freed > 0:
                    files_cleaned += 1
                    total_freed += freed
                details[fname] = {
                    "before_bytes": before_bytes,
                    "after_bytes": after_bytes,
                    "freed_bytes": freed,
                }
            except OSError as exc:
                errors[fname] = str(exc)
            finally:
                os.close(fd)

        return {
            "files_checked": files_checked,
            "files_cleaned": files_cleaned,
            "freed_bytes": total_freed,
            "would_reclaim_bytes": total_freed if dry_run else 0,
            "skipped_unsafe": skipped_unsafe,
            "errors": errors,
            "max_bytes": max_bytes,
            "dry_run": bool(dry_run),
            "details": details,
        }
    finally:
        os.close(dir_fd)


_MODE_TO_CODE = {
    "range": "r",
    "search": "s",
    "evidence_window": "e",
}
_CODE_TO_MODE = {code: mode for mode, code in _MODE_TO_CODE.items()}


def _cursor_fingerprint(
    task_id: str,
    dev: int,
    ino: int,
    start_line: int,
    end_line: int,
    search: str,
    context_lines: int,
    mode_code: str,
    resolved_start: int,
    resolved_end: int,
    limit: int,
    pos: int,
    line: int,
    col: int,
    through: int,
) -> str:
    query = (
        task_id,
        dev,
        ino,
        start_line,
        end_line,
        search,
        context_lines,
        mode_code,
        resolved_start,
        resolved_end,
        limit,
        pos,
        line,
        col,
        through,
    )
    return hashlib.sha256(repr(query).encode()).hexdigest()[:24]


def read_output(
    task_id: str,
    start_line: int = 0,
    end_line: int = 0,
    search: str = "",
    context_lines: int = 3,
    max_chars: int = 4000,
    cursor: str = "",
) -> dict[str, Any]:
    """Read bounded slices of a task's persisted stream output without spawning a shell."""
    if (
        not db.validate_task_id(task_id)
        or isinstance(start_line, bool)
        or isinstance(end_line, bool)
        or isinstance(context_lines, bool)
        or isinstance(max_chars, bool)
        or start_line < 0
        or end_line < 0
        or (start_line > 0 and end_line and end_line < start_line)
        or not isinstance(search, str)
        or len(search) > 256
        or "\n" in search
        or "\r" in search
        or not 0 <= context_lines <= 10
        or not 256 <= max_chars <= 8000
        or not isinstance(cursor, str)
    ):
        return {"error": "invalid_parameters"}
    try:
        search_bytes = search.encode("utf-8") if search else b""
    except UnicodeEncodeError:
        return {"error": "invalid_parameters"}

    task = db.get_task(task_id)
    if not task:
        return {"error": "task_not_found"}

    live = task["status"] in ("pending", "running")
    effective_start = start_line
    effective_end = end_line
    view_mode = "search" if search else "range"

    if not cursor:
        if start_line == 0:
            if not live and not search and task["status"] in ("failed", "timed_out", "cancelled"):
                nr = (task.get("evidence") or {}).get("next_read")
                if isinstance(nr, dict) and isinstance(nr.get("start_line"), int) and nr["start_line"] >= 1:
                    effective_start = nr["start_line"]
                    if effective_end == 0 and isinstance(nr.get("end_line"), int) and nr["end_line"] >= effective_start:
                        effective_end = nr["end_line"]
                    view_mode = "evidence_window"
                else:
                    effective_start = 1
            else:
                effective_start = 1

        if effective_end and effective_end < effective_start:
            return {"error": "invalid_parameters"}

    logs = db.get_logs_dir()
    if logs.is_symlink():
        return {"error": "log_unavailable"}
    try:
        path = db.derive_log_path(task_id)
    except ValueError:
        return {"error": "invalid_parameters"}

    try:
        with open_regular_log_readonly(path, mode="rb", expected_dir=logs) as (fh, info):
            start, end, is_partial = _bounds(fh, task_id, info.st_size, live)
            current_end = end
            pos, line, col, through = start, 1, 0, 0
            if cursor:
                try:
                    parts = cursor.split(":")
                    if len(parts) != 9:
                        raise ValueError
                    key, mode_code, *num_fields = parts
                    if mode_code not in _CODE_TO_MODE:
                        raise ValueError
                    if not all(f.isascii() and f.isdigit() for f in num_fields):
                        raise ValueError
                    resolved_start, resolved_end, limit, pos, line, col, through = map(int, num_fields)
                    if any(
                        str(val) != raw_field
                        for val, raw_field in zip(
                            (resolved_start, resolved_end, limit, pos, line, col, through),
                            num_fields,
                            strict=True,
                        )
                    ):
                        raise ValueError
                    if (
                        resolved_start < 1
                        or (resolved_end != 0 and resolved_end < resolved_start)
                        or not start <= pos < limit <= end
                        or not 1 <= line <= pos + 1
                        or not 0 <= col <= pos
                        or not 0 <= through <= limit + 11
                        or (resolved_end and line > resolved_end)
                    ):
                        raise ValueError
                    if start_line > 0 and resolved_start != start_line:
                        raise ValueError
                    if end_line > 0 and resolved_end != end_line:
                        raise ValueError
                    if bool(search) != (mode_code == "s"):
                        raise ValueError
                    if mode_code == "e" and (start_line != 0 or search):
                        raise ValueError
                    fingerprint = _cursor_fingerprint(
                        task_id,
                        info.st_dev,
                        info.st_ino,
                        start_line,
                        end_line,
                        search,
                        context_lines,
                        mode_code,
                        resolved_start,
                        resolved_end,
                        limit,
                        pos,
                        line,
                        col,
                        through,
                    )
                    if key != fingerprint:
                        raise ValueError
                    effective_start = resolved_start
                    effective_end = resolved_end
                    view_mode = _CODE_TO_MODE[mode_code]
                    end = limit
                except ValueError:
                    return {"error": "invalid_cursor"}
            else:
                mode_code = _MODE_TO_CODE[view_mode]

            if is_partial and effective_start > 1:
                return {
                    "task_id": task_id,
                    "status": task["status"],
                    "live": live,
                    "view_mode": view_mode,
                    "start_line": effective_start,
                    "partial": True,
                    "content": "",
                    "has_more": False,
                }

            result: dict[str, Any] = {
                "task_id": task_id,
                "status": task["status"],
                "live": live,
                "view_mode": view_mode,
                "start_line": effective_start,
            }
            if is_partial:
                result["partial"] = True
            pieces: list[str] = []
            stop = min(pos + SCAN_BYTES, end)
            partial_eof_trimmed = False

            while pos < stop and (not effective_end or line <= effective_end):
                fh.seek(pos)
                raw = fh.readline(min(65536, end - pos))
                if not raw:
                    raise OSError
                raw_end = pos + len(raw)
                complete = raw.endswith(b"\n") or (not is_partial and raw_end == end == current_end)
                text, used_bytes = _decode_chunk(raw, complete)
                if used_bytes == 0:
                    if not complete and raw_end == end:
                        partial_eof_trimmed = True
                        break
                    raise OSError
                usable_raw = raw[:used_bytes]

                skip = 0
                skip_bytes = 0
                omitted_note = ""
                next_through = through
                if line >= effective_start and search:
                    if search in text:
                        next_through = line + context_lines
                        candidate_skip = max(0, text.index(search) - 80)
                        if candidate_skip and len(text) > max_chars:
                            skip = candidate_skip
                            skip_bytes = _byte_offset_for_chars(usable_raw, skip)
                            omitted_note = f"...[omitted {col}..{col + skip - 1}] "
                    elif line > through and complete:
                        for offset in range(1, context_lines + 1):
                            if effective_end and line + offset > effective_end:
                                break
                            ahead = fh.readline(min(65536, end - fh.tell()))
                            if not ahead:
                                break
                            if search_bytes in ahead:
                                next_through = line + offset + context_lines
                                break
                            if not ahead.endswith(b"\n"):
                                break

                if line >= effective_start and (not search or line <= next_through):
                    label = f"{line}:{col + skip} {omitted_note}"
                    room = max_chars - len(label)
                    if room < 1:
                        break
                    through = next_through
                    if skip:
                        pos += skip_bytes
                        col += skip
                        text = text[skip:]
                        usable_raw = usable_raw[skip_bytes:]
                    chunk = text[:room]
                    pieces.append(label + chunk)
                    max_chars -= len(label) + len(chunk)
                    if len(chunk) < len(text):
                        advance = _byte_offset_for_chars(usable_raw, len(chunk))
                        pos += max(1, advance)
                        col += len(chunk)
                        break
                    if not complete:
                        pos += len(usable_raw)
                        col += len(text)
                        if raw_end == end and pos < raw_end:
                            partial_eof_trimmed = True
                        break
                elif line >= effective_start and search and not complete and raw_end < end:
                    through = next_through
                    overlap = len(search) - 1
                    if len(text) > overlap:
                        keep_chars = len(text) - overlap
                        advance = _byte_offset_for_chars(usable_raw, keep_chars)
                        pos += max(1, advance)
                        col += keep_chars
                        continue
                else:
                    through = next_through

                if complete:
                    pos = raw_end
                    line, col = line + 1, 0
                else:
                    pos += len(usable_raw)
                    col += len(text)
                    if raw_end == end and pos < raw_end:
                        partial_eof_trimmed = True
                        break

            more = (
                not partial_eof_trimmed
                and pos < end
                and (not effective_end or line <= effective_end)
            )
            if more:
                next_fp = _cursor_fingerprint(
                    task_id,
                    info.st_dev,
                    info.st_ino,
                    start_line,
                    end_line,
                    search,
                    context_lines,
                    mode_code,
                    effective_start,
                    effective_end,
                    end,
                    pos,
                    line,
                    col,
                    through,
                )
                result["next_cursor"] = (
                    f"{next_fp}:{mode_code}:{effective_start}:{effective_end}:"
                    f"{end}:{pos}:{line}:{col}:{through}"
                )
            return {**result, "content": "".join(pieces), "has_more": more}
    except FileNotFoundError:
        return {"error": "log_not_ready" if live else "log_unavailable"}
    except (OSError, ValueError):
        return {"error": "log_unavailable"}
