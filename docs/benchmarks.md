# Real-World A/B/C Benchmark: `mini-ledger`

<div align="center">
  <img src="../assets/benchmark.svg" alt="agy-bus A/B/C Benchmark Comparison" width="100%" />
</div>

To evaluate `agy-bus` objectively—covering **both `agy` token usage and final code quality**—we ran a controlled 3-round engineering benchmark from the same Git baseline commit across three workflows using the **same `agy` model (`gemini-4-neon-low`)** on `agy 1.5.24`.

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
| **Run B** | Old MCP — Plan + `agy` Codes | Plans & reviews summaries | All file edits, tests, and commits (4 tasks, 1 reused `conversation_id`) |
| **Run C** | **Gemini-First MCP (Zero-Skill Blind Run)** | Fresh chat with no Skill & no workflow hints; automatically writes all code/tests via Connected Folders | Only host-side Python 3.11+ test verification & commits (4 tasks incl. 1 `.DS_Store` cleanup, 1 reused `conversation_id`) |

---

## Results Summary (`agy` Token Usage & Output)

| Metric | Run A: Direct `agy` | Run B: Old MCP (Plan Only) | Run C: **Gemini-First MCP (Blind)** | Run C vs. Run A |
| :--- | :---: | :---: | :---: | :---: |
| **Uncached Input Tokens** | 102,156 | 112,673 | 108,008 *(incl. `.DS_Store` fix)* | +5.7% |
| **Cache Read Tokens** | 1,209,299 | 1,369,092 | **527,683** | **-56.4%** |
| **Output Tokens** | 31,764 | 40,322 | **5,974** | **-81.2%** |
| **Net New (`input + output`)** | 133,920 | 152,995 | **113,982** | **-14.9%** |
| **Grand Total (incl. cache)** | 1,343,219 | 1,522,087 | **641,665** | **-52.2%** (*-57.8% vs B*) |
| **`agy` Execution Time** | ~4.4 min (R1→R3 commits) | 493.4s (~8.2 min) | **266.1s (~4.4 min)** | **-46.1% vs B** |
| **Code + Tests Produced** | 6 src (976L) / 1 test (671L, 17 tests) | 6 src (1,014L) / 5 tests (1,095L, 23 tests) | **6 src (1,145L) / 5 tests (1,092L, 27 tests)** | **Highest coverage (0 retries)** |

> **Note on Gemini Desktop quota**: Run B and Run C also use your separate Gemini Desktop Task subscription quota (which does not expose raw token counts and does not draw from your `agy` quota).

---

## Per-Round Breakdown (Grand Total / Net New)

| Round | Run A (Direct `agy`) | Run B (Old MCP) | Run C (Gemini-First MCP Blind Run) |
| :--- | :---: | :---: | :---: |
| **Round 1** (Core CLI + Tests) | 385,169 (69,384) | 504,191 (78,016) *(2 tasks)* | **193,262 (41,734)** *(+134,861 `.DS_Store` cleanup)* |
| **Round 2** (Budgets + CSV) | 459,679 (34,536) | 451,992 (38,828) | **148,032 (13,650)** |
| **Round 3** (Tags + Migration) | 498,371 (30,000) | 565,904 (36,151) | **165,510 (45,630)** *(4m gap, partial cache expiry)* |
| **Total** | **1,343,219 (133,920)** | **1,522,087 (152,995)** | **641,665 (113,982)** |

---

## Code & Product Quality Evaluation

Saving tokens only matters if code quality holds up. We audited all 6 source modules and test suites across the three worktrees line by line:

| Quality Dimension | Run A: Direct `agy` | Run B: Old MCP (Plan Only) | Run C: Gemini-First MCP (Blind) |
| :--- | :--- | :--- | :--- |
| **Core Feature Completeness (R1–R3)** | 100% functional (minor UX gap: `list` table omits `TAGS` column) | 100% functional (`list` shows `TAGS`, alert `%`, `>2` decimal precision) | **100% functional** (`EXCEEDED` sorted before `WARNING`; suppresses full-month alerts when filtering by `--tag`) |
| **Type Safety & Data Modeling** | Strong (`StrEnum`, `frozen=True, slots=True`, immutable `tuple`) | Moderate (plain `str` types, mutable `list` alerts, `@dataclass(slots=True)`) | **Strong** (`StrEnum`, strict DB `CHECK (length(trim(category)) > 0)`, dedicated `evaluate_budget_status`) |
| **SQLite & Storage Engineering** | Composite index + auto `mkdir`; `:memory:` does not persist across calls | Persistent `:memory:` + `close()`; missing query index & `export` `mkdir` | Composite index + auto `mkdir` + `_escape_like` wildcard escaping; `:memory:` does not persist across calls |
| **CSV & CLI Robustness** | Rejects extra-column rows (`None in row`); catches `ValidationError` | Handles `utf-8-sig` BOM & `ValidationError`/`OSError`/`sqlite3.Error`; misses `None in row` | **Most thorough CSV**: handles `utf-8-sig` BOM, strips headers, rejects `None in row` & missing cols, preserves `created_at` |
| **Test Suite Depth** | 1 file / 671 lines / 17 tests | 5 modular files / 1,095 lines / 23 tests | **5 modular files / 1,092 lines / 27 tests** (highest coverage, 0 retries) |

**Quality verdict:** All three runs delivered clean, production-grade Python 3.11+ stdlib packages. **Run C** achieved the **highest test coverage (27 tests across 5 modular files)** and the most thorough CSV/SQLite edge-case handling—completely autonomously in a fresh Gemini Desktop chat with **zero Skills installed**—while cutting total `agy` token usage by **52.2%** and output tokens by **81.2%**.

---

## Key Takeaways (Honest Assessment)

1. **Embedding rules in MCP tool descriptions works out of the box.**  
   Gemini Desktop currently does not forward `InitializeResult.instructions`, only tool descriptions. Moving the Gemini-first, `skip_permissions=True`, and `conversation_id` reuse rules into `enqueue_task`'s description immediately triggered the right behavior in a brand-new chat with zero Skills.
2. **Delegation strategy matters more than the bridge itself.**  
   In Run B (old strategy), delegating all file writing on a greenfield project to `agy` actually used **+13.3%** more `agy` tokens than direct `agy`. Switching to Gemini-first (Run C) cut total `agy` tokens by **-57.8% vs. Run B** (`-52.2% vs. Run A`) and halved `agy` execution time (`266s` vs. `493s`).
3. **Further room to optimize:**  
   In Run C, Gemini still delegated `git add` / `git commit` (and 1 `.DS_Store` cleanup) to `agy`, accounting for ~30–40% of its `agy` token usage. Keeping local Git commits on Gemini Desktop and sending `agy` only single-command host test/build invocations can reduce `agy` usage even further.
