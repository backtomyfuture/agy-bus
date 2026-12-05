# Real-World 4-Stage Benchmark: `mini-ledger`

<div align="center">
  <img src="../assets/benchmark.svg" alt="agy-bus 4-Stage Benchmark Comparison" width="100%" />
</div>

To evaluate `agy-bus` objectively—covering **both `agy` token usage and final code quality**—we ran a controlled 3-round engineering benchmark from the same Git baseline commit across four workflows using the **same `agy` model (`gemini-4-neon-low`)** on `agy 1.5.24`.

## Experiment Setup

- **Project**: `mini-ledger` — a zero-dependency Python 3.11+ standard-library CLI personal ledger (`sqlite3`, `decimal`, `csv`, `argparse`, `unittest`).
- **3 Sequential Rounds** (identical prompts, isolated `git worktree` per run, all tests verified passing at the end of every round):
  1. **Round 1**: Build layered `src/mini_ledger/` (`models`, `storage`, `service`, `cli`) + `add`/`list`/`summary` + `unittest` suite.
  2. **Round 2**: Add monthly category budgets (`OK` / `WARNING >=80%` / `EXCEEDED >100%`), smooth schema migration, and idempotent CSV export/import with dirty-row handling.
  3. **Round 3**: Add normalized `tags` with legacy DB auto-migration, `--tag` filtering on `list`/`summary`, and backward-compatible CSV import/export.

### Four Workflows Compared

| Run | Workflow | What Gemini Desktop Does | What `agy-bus` / `agy` Does |
| :--- | :--- | :--- | :--- |
| **Run A** | Direct `agy` (via t3 code) | — | Everything (planning, coding, tests, commits) |
| **Run B** | Old MCP — Plan + `agy` Codes | Plans & reviews summaries | All file edits, tests, and commits via `enqueue_task` (4 tasks, 1 reused `conversation_id`) |
| **Run C** | Gemini-First MCP *(Zero-Skill Blind)* | Fresh chat with no Skill; automatically writes all code/tests via Connected Folders | Host-side tests & commits via `enqueue_task` (4 tasks, 1 reused `conversation_id`) |
| **Run D** | **Gemini-First + `run_host_command`** *(Zero-Skill Blind)* | Fresh chat with no Skill; writes all code/tests & fixes 1 test failure directly | **7 direct `run_host_command` calls (`unittest` + `git commit`), 0 `agy` LLM calls** |

---

## Results Summary (`agy` Token Usage, Speed & Output)

| Metric | Run A: Direct `agy` | Run B: Old MCP | Run C: Gemini-First MCP | Run D: **+ `run_host_command`** |
| :--- | :---: | :---: | :---: | :---: |
| **Uncached Input Tokens** | 102,156 | 112,673 | 108,008 | **0** |
| **Cache Read Tokens** | 1,209,299 | 1,369,092 | 527,683 | **0** |
| **Output Tokens** | 31,764 | 40,322 | 5,974 (-81.2%) | **0 (-100%)** |
| **Grand Total (incl. cache)** | 1,343,219 | 1,522,087 | 641,665 (-52.2%) | **0 (-100%)** |
| **Host / `agy` Exec Time** | ~4.4 min (R1→R3) | 493.4s (8.2m) | 266.1s (4.4m) | **2.5s (106× faster vs C)** |
| **Code + Tests Produced** | 976L + 671L (17 tests) | 1,014L + 1,095L (23 tests) | 1,145L + 1,092L (27 tests) | **1,138L + 1,262L (35 tests, #1)** |

> **Note on Gemini Desktop quota**: Runs B, C, and D also use your separate Gemini Desktop Task subscription quota (which does not expose raw token counts and does not draw from your `agy` quota).

---

## Code & Product Quality Evaluation

Saving tokens only matters if code quality holds up. We audited all 6 source modules and test suites across every worktree line by line:

| Quality Dimension | Run A: Direct `agy` | Run B: Old MCP | Run C: Gemini-First | Run D: + `run_host_command` |
| :--- | :--- | :--- | :--- | :--- |
| **Feature Completeness (R1–R3)** | 100% (`list` omits `TAGS` column) | 100% (`TAGS`, alert `%`, `>2` decimals) | 100% (`EXCEEDED` first, `--tag` alert guard) | **100%** (all features + `--tag` alert guard) |
| **Type Safety & DB Engineering** | `StrEnum`, 1 index, auto `mkdir` | Plain `str`, persistent `:memory:`, no index | `StrEnum`, 1 index, DB `CHECK`, `_escape_like` | **`StrEnum`, 2 indexes, DB `CHECK`, auto `mkdir`** |
| **CSV & CLI Robustness** | `None in row` check | `utf-8-sig` BOM, 3 exception types; misses `None in row` | `utf-8-sig` BOM, `None in row`, header strip, `created_at` | **`utf-8-sig` BOM, `None in row`, `canonical_decimal_key`, `created_at`** |
| **Test Suite Depth** | 1 file / 671L / 17 tests | 5 files / 1,095L / 23 tests | 5 files / 1,092L / 27 tests | **5 files / 1,262L / 35 tests (highest)** |

**Quality verdict:** All four runs produced clean, passing Python 3.11+ stdlib packages. **Run D** achieved the **highest test coverage (35 tests across 5 modular files)**, clean host `~/.gitconfig` commit authorship, and sub-second edit-test-fix loops—all at **0 `agy` tokens**.

---

## The 3-Tier Execution Ladder: When Do You Still Need `agy`?

If `Gemini + run_host_command` handles a ~2,400-line project at 0 `agy` tokens, why keep `enqueue_task` (`agy`) at all?

Because **70–80% of daily single-repo work belongs on Tiers L1 & L2**, reserving your `agy` quota strictly for **Tier L3** where Gemini Desktop alone cannot compete:

| Tier | Mechanism | `agy` Cost | Best For |
| :--- | :--- | :---: | :--- |
| **L1** | Gemini Desktop local file tools | **0 tokens** | Reading, planning, reviewing, normal code & test edits |
| **L2** | `run_host_command` | **0 tokens** (1–5s) | Deterministic host commands: `.venv/pytest`, builds, `uv`, Docker, `git commit/push`, `gh pr`, SSH |
| **L3** | `enqueue_task` (`agy` Worker) | On-demand | **Cross-model code review** (e.g. `claude-opus-5-5-high` auditing Gemini's code), **true multi-repo parallel execution**, **large-repo autonomous refactors** (isolated context so Gemini's chat stays clean), and **unattended long tasks** |
