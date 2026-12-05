# Real-World A/B/C Benchmark: `mini-ledger`

<div align="center">
  <img src="../assets/benchmark.svg" alt="agy-bus A/B/C Benchmark Comparison" width="100%" />
</div>

To evaluate `agy-bus` objectively rather than relying on micro-benchmarks, we ran a controlled 3-round engineering benchmark from the same Git baseline commit across three workflows using the **same `agy` model (`gemini-4-neon-low`)** on `agy 1.5.24`.

## Experiment Setup

- **Project**: `mini-ledger` — a zero-dependency Python 3.11+ standard-library CLI personal ledger (`sqlite3`, `decimal`, `csv`, `argparse`, `unittest`).
- **3 Sequential Rounds** (identical prompts, isolated `git worktree` per run, all tests verified passing at the end of every round):
  1. **Round 1**: Build layered `src/mini_ledger/` (`models`, `storage`, `service`, `cli`) + `add`/`list`/`summary` + `unittest` suite.
  2. **Round 2**: Add monthly category budgets (`OK` / `WARNING >=80%` / `EXCEEDED >100%`), smooth schema migration, and idempotent CSV export/import with dirty-row handling.
  3. **Round 3**: Add normalized `tags` with legacy DB auto-migration, `--tag` filtering on `list`/`summary`, and backward-compatible CSV import/export.

### Three Workflows Compared

| Run | Workflow | What Gemini Desktop Does | What `agy` Does |
| :--- | :--- | :--- | :--- |
| **Run A** | Direct `agy` (via t3 code) | — | Everything (planning, coding, tests, commits) |
| **Run B** | Gemini plans + `agy-bus` codes *(old strategy)* | Plans & reviews summaries | All file edits, tests, and commits (4 tasks, 1 reused `conversation_id`) |
| **Run C** | **Gemini-First + `agy-bus` host runner** *(recommended)* | Plans, writes all code/tests via Connected Folders, commits locally | Only host-side Python 3.11+ test execution (3 tasks, 1 reused `conversation_id`) |

---

## Results Summary (`agy` Token Usage & Output)

| Metric | Run A: Direct `agy` | Run B: Plan + `agy` Codes | Run C: **Gemini-First + `agy-bus`** | Run C vs. Run A |
| :--- | :---: | :---: | :---: | :---: |
| **Uncached Input Tokens** | 102,156 | 112,673 | **34,241** | **-66.5%** |
| **Cache Read Tokens** | 1,209,299 | 1,369,092 | **105,881** | **-91.2%** |
| **Output Tokens** | 31,764 | 40,322 | **554** | **-98.3%** |
| **Net New (`input + output`)** | 133,920 | 152,995 | **34,795** | **-74.0%** |
| **Grand Total (incl. cache)** | 1,343,219 | 1,522,087 | **140,676** | **-89.5%** |
| **`agy` Execution Time** | ~4.4 min (R1→R3 commits) | 493.4s (~8.2 min) | **115.0s (~1.9 min)** | **-56%+** |
| **Code + Tests Produced** | 6 src (976L) / 1 test (671L, 17 tests) | 6 src (1,014L) / 5 tests (1,095L, 23 tests) | 6 src (865L) / 3 tests (413L, 12 tests) | All passed 1st try |

> **Note on Gemini Desktop quota**: Run B and Run C also use your separate Gemini Desktop Task subscription quota (which does not expose raw token counts and does not draw from your `agy` quota).

---

## Per-Round Breakdown (Grand Total / Net New)

| Round | Run A (Direct `agy`) | Run B (Plan + `agy` Codes) | Run C (Gemini-First + `agy-bus`) |
| :--- | :---: | :---: | :---: |
| **Round 1** (Core CLI + Tests) | 385,169 (69,384) | 504,191 (78,016) *(split into 2 tasks)* | **45,409 (25,030)** |
| **Round 2** (Budgets + CSV) | 459,679 (34,536) | 451,992 (38,828) | **46,816 (5,056)** |
| **Round 3** (Tags + Migration) | 498,371 (30,000) | 565,904 (36,151) | **48,451 (4,709)** |
| **Total** | **1,343,219 (133,920)** | **1,522,087 (152,995)** | **140,676 (34,795)** |

---

## Code & Product Quality Evaluation

Saving tokens only matters if code quality holds up. We audited all 6 source modules and test suites across the three worktrees line by line:

| Quality Dimension | Run A: Direct `agy` | Run B: Plan + `agy` Codes | Run C: Gemini-First + `agy-bus` |
| :--- | :--- | :--- | :--- |
| **Core Feature Completeness (R1–R3)** | 100% functional (minor UX gap: `list` table omits `TAGS` column) | **100% functional** (`list` shows `TAGS`; `summary` header includes `tag=` & alert `%`) | **100% functional** (`list` shows `TAGS`, all filters & migrations work) |
| **Type Safety & Data Modeling** | Strong (`StrEnum`, `frozen=True, slots=True`, immutable `tuple`) | Moderate (plain `str` types, mutable `list` alerts, `@dataclass(slots=True)`) | Strong (`StrEnum`, `frozen=True, slots=True`, immutable `tuple`) |
| **SQLite & Storage Engineering** | Composite index + auto `mkdir`; `:memory:` does not persist across calls | Persistent `:memory:` + `close()`; missing query index & `export` `mkdir` | Composite index + persistent `:memory:` + `close()` + auto `mkdir` |
| **CSV & CLI Robustness** | Rejects extra-column rows (`None in row`); catches `ValidationError` | Handles UTF-8 BOM (`utf-8-sig`), catches `ValidationError`/`OSError`/`sqlite3.Error`, preserves `>2` decimal precision; misses `None in row` check | Handles UTF-8 BOM + `None in row` check; only catches `ValidationError` (no `OSError`/`sqlite3.Error` wrapper) |
| **Test Suite Depth** | 1 file / 671 lines / **17 tests** | **5 modular files / 1,095 lines / 23 tests** (strongest coverage) | 3 modular files / 413 lines / **12 tests** (covers all key boundaries, fewer edge cases than B) |

**Quality verdict:** All three runs delivered clean, production-grade Python 3.11+ stdlib packages that passed every test on the first verification. **Run B** produced the richest test suite and CLI polish; **Run A** had strong typing and strict CSV row validation; **Run C** matched or combined their core architectural strengths at **~10% of the `agy` token cost**, with its main trade-off being a leaner test suite (12 vs. 17/23 tests) and lighter CLI exception wrapping.

---

## Key Takeaways (Honest Assessment)

1. **Delegation strategy matters more than the bridge itself.**  
   In Run B, delegating all file writing on a greenfield ~1,000-line project to `agy` did **not** save `agy` tokens (+13.3% total vs. Run A, mostly because Round 1 was split into two tasks and wrote 28% more lines of code/tests).
2. **Gemini-First cuts `agy` token usage by ~90% total (74% net new, 98% output).**  
   In Run C, Gemini Desktop wrote all code and tests directly via Connected Folders (`0` `agy` tokens) and only called `agy-bus` for what the desktop sandbox could not do (running the host Python 3.11+ test suite). Resuming the same `conversation_id` kept Round 2 and Round 3 at just ~5k net new `agy` tokens each.
3. **When to use direct `agy` vs. `agy-bus`:**
   - **Use `agy-bus` (Gemini-First)** when working inside Gemini Desktop with Connected Folders and you want to preserve `agy` quota—let Gemini handle reading, planning, and normal edits, and send `agy` host-only commands (`.venv`, `uv`, Docker, `git push`, `gh`, SSH), multi-repo parallel tasks, or long-running autonomous refactors.
   - **Use direct `agy` CLI** when you want an interactive terminal session on a single repo and do not need Gemini Desktop's orchestration or quota separation.
