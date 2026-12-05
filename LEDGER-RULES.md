# LEDGER RULES — non-negotiable guardrails (set by Zackary, 2026-10-05)

1. **100% capture.** Every action, permission decision, chat, tool call with external effect, and
   decision Lucidota (or any subagent) ever takes goes on the ledger. No exceptions.
2. **Separate from memory.** The ledger lives in `~/ledger/`, never inside MEMORY.md.
   Memory stays lean: guardrails + active important tasks + a pointer that says
   "consult LEDGER if memory hazy."
3. **Append-only. NEVER remove anything.** No edits, no deletions, no rewrites.
   Corrections are new entries that reference the old ones.
4. **10GB rotation.** If the active ledger file ever reaches 10GB, STOP appending and
   notify Zackary immediately. Then: chronologically index that ledger, compress it,
   archive it elsewhere, and start the next ledger file. The `ledger.py` helper
   enforces this by refusing writes at >=10GB.
5. **Every entry is timestamped and attributed.** Fields: `ts` (UTC ISO-8601),
   `actor` (zackary | lucidota | subagent:<id> | system), `device` (what device it
   appeared on), `chat` (main | side-chat name | background job id).
   This applies to ledger entries AND anything recorded in memory.
6. **Trinary thinking.** No binary true/false. Every claim, assessment, and forecast
   carries a verdict: `proven` | `disproven` | `unknown`. Unknown is a first-class
   answer, not a failure. Temporal frame (past/present/future) noted where relevant.

## Entry schema (JSONL, one object per line)
{"ts","seq","actor","device","chat","type","summary","detail","verdict","refs"}

- `type`: guardrail | action | decision | permission | chat | observation | correction | system
- `verdict`: proven | disproven | unknown | null (null only for pure records like "did X")
- `refs`: ids/paths of related entries, files, or tool calls
