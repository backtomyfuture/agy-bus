"""Shell summaries and bounded reads of the stream portion of a Worker log."""

from __future__ import annotations

import hashlib
import os
import re
import stat
from pathlib import Path
from typing import Any, BinaryIO

from agy_bus import db

SCAN_BYTES = 1024 * 1024
ANSI = re.compile(r"\x1b\[[0-9;:?]*[ -/]*[@-~]")
COUNT = re.compile(r"^(?:ℹ|#) (tests|pass|fail) ([0-9]+)$")
ERROR = re.compile(r"\b(?:\w*Error|ERR_\w+|fatal|error|Exception)\b")
FOOTER = re.compile(
    rb"\n--- RESULT ---\n"
    rb"finished_at: [^\n]+\n"
    rb"status: \w+\n"
    rb"exit_code: (?:-?\d+|None)\n"
    rb"(?:note: [^\n]+\n)?"
    rb"(?:token_usage: [^\n]+\n)?"
    rb"(?:denied_actions: [^\n]+\n)?"
    rb"(?:\n--- GIT DIFF STAT ---\n[\s\S]*)?"
    rb"\Z"
)


def _group_count_blocks(count_items: list[tuple[str, str]]) -> list[list[str]]:
    """Group observed Node test / TAP count lines into separate rounds without summing."""
    blocks: list[list[str]] = []
    current: list[str] = []
    seen_keys: set[str] = set()
    for key, line in count_items:
        if current and (key == "tests" or key in seen_keys):
            blocks.append(current)
            current = []
            seen_keys = set()
        current.append(line)
        seen_keys.add(key)
    if current:
        blocks.append(current)
    return blocks


def shell_summary(text: str, reason: str, max_chars: int) -> str:
    """Quote evidence, never infer command success from nested test output."""
    if max_chars <= 0:
        return ""
    prefix = reason + "\n" if reason else ""
    if len(prefix) + len(text) <= max_chars:
        return prefix + text

    count_items: list[tuple[str, str]] = []
    failures: list[str] = []
    error = ""
    for raw in text.splitlines():
        line = ANSI.sub("", raw).strip()
        match = COUNT.fullmatch(line)
        if match:
            count_items.append((match.group(1), line))
        elif line.startswith(("test at ", "not ok ", "✖ ")) and line != "✖ failing tests:":
            failures.append(line[:140])
        elif not error and ERROR.search(line):
            error = line[:220]

    if count_items:
        blocks = _group_count_blocks(count_items)
        if len(blocks) == 1:
            counts_text = "\n".join(blocks[0])
        else:
            counts_text = "\n".join(
                f"[block {idx}] " + " | ".join(block)
                for idx, block in enumerate(blocks[:6], start=1)
            )
        prefix += "Test counts in output:\n" + counts_text[:400] + "\n"
        locations = [item for item in failures if item.startswith("test at ")]
        cases = [item for item in failures if not item.startswith("test at ")]
        for item in locations[:1] + cases[:2]:
            prefix += item + "\n"

    marker = "\n...[truncated; use read_task_output]\n"
    if len(prefix) + len(marker) >= max_chars:
        budget = max(0, max_chars - len(marker.rstrip("\n")))
        return (prefix[:budget].rstrip() + marker.rstrip("\n"))[:max_chars]

    room = max_chars - len(prefix) - len(marker)
    head = room * 2 // 5
    tail = room - head
    head_part = text[:head] if head > 0 else ""
    tail_part = text[-tail:] if tail > 0 else ""

    if (
        error
        and error not in prefix
        and error not in head_part
        and error not in tail_part
        and len(error) + 1 < room
    ):
        prefix += error + "\n"
        room = max_chars - len(prefix) - len(marker)
        head = room * 2 // 5
        tail = room - head
        head_part = text[:head] if head > 0 else ""
        tail_part = text[-tail:] if tail > 0 else ""

    return (prefix + head_part + marker + tail_part)[:max_chars]


def _bounds(fh: BinaryIO, task_id: str, size: int, live: bool) -> tuple[int, int]:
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
            return start, base + marker
        return start, size
    # While live, never publish a trailing partial line that might change under a cursor.
    while b"\n" not in tail and base > start:
        previous = max(start, base - 65536)
        fh.seek(previous)
        tail = fh.read(base - previous)
        base = previous
    size = base + tail.rfind(b"\n") + 1
    return start, size


def _trim_incomplete_utf8_tail(data: bytes) -> bytes:
    """Drop an incomplete trailing UTF-8 sequence at a fixed-size chunk boundary."""
    n = len(data)
    if n == 0:
        return data
    # Walk back up to 3 bytes looking for a leading byte of a multi-byte sequence.
    for back in range(1, min(4, n) + 1):
        b = data[n - back]
        if b < 0x80:
            return data
        if b >= 0xC0:
            if b < 0xE0:
                needed = 2
            elif b < 0xF0:
                needed = 3
            else:
                needed = 4
            return data if back >= needed else data[: n - back]
    return data


def _decode_chunk(raw: bytes, complete: bool) -> tuple[str, int]:
    """Decode raw bytes cleanly, returning (text, consumed_raw_bytes)."""
    usable = raw if complete else _trim_incomplete_utf8_tail(raw)
    if not usable and raw:
        # Degenerate invalid leading bytes at chunk boundary; replace them so progress continues.
        usable = raw
    return usable.decode("utf-8", "replace"), len(usable)


def _byte_offset_for_chars(raw: bytes, char_count: int) -> int:
    """Map a decoded character prefix back to a safe byte offset within raw."""
    if char_count <= 0:
        return 0
    decoded = raw.decode("utf-8", "replace")
    if char_count >= len(decoded):
        return len(raw)
    # Fast path: valid UTF-8 preserves exact byte length.
    try:
        raw.decode("utf-8")
        return len(decoded[:char_count].encode("utf-8"))
    except UnicodeDecodeError:
        # Fallback for malformed bytes: walk byte-by-byte using replace semantics.
        consumed_chars = 0
        idx = 0
        total = len(raw)
        while idx < total and consumed_chars < char_count:
            b = raw[idx]
            if b < 0x80:
                step = 1
            elif 0xC2 <= b < 0xE0 and idx + 1 < total and (raw[idx + 1] & 0xC0) == 0x80:
                step = 2
            elif 0xE0 <= b < 0xF0 and idx + 2 < total:
                try:
                    raw[idx : idx + 3].decode("utf-8")
                    step = 3
                except UnicodeDecodeError:
                    step = 1
            elif 0xF0 <= b <= 0xF4 and idx + 3 < total:
                try:
                    raw[idx : idx + 4].decode("utf-8")
                    step = 4
                except UnicodeDecodeError:
                    step = 1
            else:
                step = 1
            idx += step
            consumed_chars += 1
        return idx


def read_output(
    task_id: str,
    start_line: int,
    end_line: int,
    search: str,
    context_lines: int,
    max_chars: int,
    cursor: str,
) -> dict[str, Any]:
    if (
        not isinstance(task_id, str)
        or not task_id.strip()
        or isinstance(start_line, bool)
        or isinstance(end_line, bool)
        or isinstance(context_lines, bool)
        or isinstance(max_chars, bool)
        or start_line < 1
        or end_line < 0
        or (end_line and end_line < start_line)
        or not isinstance(search, str)
        or len(search) > 256
        or "\n" in search
        or "\r" in search
        or not 0 <= context_lines <= 10
        or not 256 <= max_chars <= 8000
        or not isinstance(cursor, str)
    ):
        return {"error": "invalid_parameters"}

    task = db.get_task(task_id)
    if not task:
        return {"error": "task_not_found"}

    live = task["status"] in ("pending", "running")
    log_path_raw = task.get("log_path")
    if not log_path_raw:
        return {"error": "log_unavailable"}

    logs = db.get_logs_dir()
    path = Path(log_path_raw)
    if path.parent != logs or path.name != f"{task_id}.log" or logs.is_symlink():
        return {"error": "log_unavailable"}

    try:
        with open(path, "rb", opener=_open_log) as fh:
            info = os.fstat(fh.fileno())
            if not stat.S_ISREG(info.st_mode):
                return {"error": "log_unavailable"}
            start, end = _bounds(fh, task_id, info.st_size, live)
            query = (task_id, info.st_dev, info.st_ino, start_line, end_line, search, context_lines)
            fingerprint = hashlib.sha256(repr(query).encode()).hexdigest()[:24]
            pos, line, col, through = start, 1, 0, 0
            if cursor:
                try:
                    key, *fields = cursor.split(":")
                    if len(fields) != 5:
                        raise ValueError
                    limit, pos, line, col, through = map(int, fields)
                    if (
                        key != fingerprint
                        or not start <= pos < limit <= end
                        or not 1 <= line <= pos + 1
                        or not 0 <= col <= pos
                        or not 0 <= through <= limit + 11
                    ):
                        raise ValueError
                    end = limit
                except ValueError:
                    return {"error": "invalid_cursor"}

            result: dict[str, Any] = {"task_id": task_id, "status": task["status"], "live": live}
            pieces: list[str] = []
            stop = min(pos + SCAN_BYTES, end)
            search_bytes = search.encode("utf-8") if search else b""

            while pos < stop and (not end_line or line <= end_line):
                fh.seek(pos)
                raw = fh.readline(min(65536, end - pos))
                if not raw:
                    raise OSError
                complete = raw.endswith(b"\n") or pos + len(raw) == end
                text, used_bytes = _decode_chunk(raw, complete)
                usable_raw = raw[:used_bytes]
                omitted_note = ""

                if line >= start_line and search:
                    if search in text:
                        through = line + context_lines
                        skip = max(0, text.index(search) - 80)
                        if skip and len(text) > max_chars:
                            skip_bytes = _byte_offset_for_chars(usable_raw, skip)
                            omitted_note = f"...[omitted {col}..{col + skip - 1}] "
                            pos += skip_bytes
                            col += skip
                            text = text[skip:]
                            usable_raw = usable_raw[skip_bytes:]
                    elif line > through and complete:
                        # Look ahead only for pre-match context, never beyond the snapshot.
                        for offset in range(1, context_lines + 1):
                            if end_line and line + offset > end_line:
                                break
                            ahead = fh.readline(min(65536, end - fh.tell()))
                            if not ahead:
                                break
                            if search_bytes in ahead:
                                through = line + offset + context_lines
                                break
                            if not ahead.endswith(b"\n"):
                                break

                if line >= start_line and (not search or line <= through):
                    label = f"{line}:{col} {omitted_note}"
                    room = max_chars - len(label)
                    if room < 1:
                        break
                    chunk = text[:room]
                    pieces.append(label + chunk)
                    max_chars -= len(label) + len(chunk)
                    if len(chunk) < len(text):
                        advance = _byte_offset_for_chars(usable_raw, len(chunk))
                        pos += max(1, advance)
                        col += len(chunk)
                        break
                elif search and not complete:
                    # Keep enough overlap to find a literal split across 64KB chunk boundaries.
                    overlap = len(search) - 1
                    if len(text) > overlap:
                        keep_chars = len(text) - overlap
                        advance = _byte_offset_for_chars(usable_raw, keep_chars)
                        pos += max(1, advance)
                        col += keep_chars
                        continue

                if complete:
                    pos += len(raw)
                    line, col = line + 1, 0
                else:
                    pos += max(1, used_bytes)
                    col += len(text)

            more = pos < end and (not end_line or line <= end_line)
            if more:
                result["next_cursor"] = f"{fingerprint}:{end}:{pos}:{line}:{col}:{through}"
            return {**result, "content": "".join(pieces), "has_more": more}
    except FileNotFoundError:
        return {"error": "log_not_ready" if live else "log_unavailable"}
    except (OSError, ValueError):
        return {"error": "log_unavailable"}


def _open_log(path: str, flags: int) -> int:
    return os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)
