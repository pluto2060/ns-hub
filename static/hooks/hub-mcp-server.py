#!/usr/bin/env python3
"""
NS Hub MCP Server — stdio JSON-RPC 2.0 transport
Exposes hub task dispatch/completion tools to Claude Code sessions.

Usage (all args optional — auto-detected from env/CWD):
  python3 hub-mcp-server.py [--proj PROJ_ID] [--hub-url http://HOST:PORT]

Priority: --arg → NS_HUB_PROJ/NS_HUB_URL env → ~/.hub/config.yaml → default localhost:9001
"""
import argparse
import json
import os
import re
import subprocess
import sqlite3
import sys
import time
import urllib.request
import urllib.error
import datetime
from pathlib import Path

# M1854-B / M2038: single source of truth for comment line-limit rule.
# M2108-b: line-count alone allowed jargon-dense 3-liners that were technically compliant
# but not actually easy to read — added plain-language requirement alongside the count.
# M2108-c: shortened (140→70 chars) — this string is duplicated across 5 injection sites
# (tool description, summary field description, 3x get_pending_task instruction), so every
# character here is paid 5x per session/turn. Meaning preserved, wording compressed.
# M2108-d: narrowed the no-limit exemption to tables only — bullets/numbered lists were
# being used to route around the 3-line cap with long itemized replies. Only tables have
# a structural reason to need more than 3 rows (each row is one atomic data point).
_COMMENT_RULE_TEXT = (
    "Table: no limit. "
    "Everything else (prose, bullets, numbered): ≤3 lines, plain language (no jargon)."
)
# M2108-c: requeue and fresh-impl branches previously duplicated this string verbatim
# (byte-identical, no functional difference) — collapsed to one shared constant.
# M2101: cs_facts is now schema-required (was advisory-only text) — reminder added here
# since this instruction refreshes every turn, unlike the tool schema read once per session.
_IMPL_INSTRUCTION = (
    f"MANDATORY: report_task_complete after finishing, with cs_facts (>=1 atomic fact). "
    f"{_COMMENT_RULE_TEXT}"
)
# M2124: disables stone_trajectory (conversation_summary digest) injection in
# get_pending_task, per the Mem0 migration research thread (M2123) — first step toward
# replacing unconditional full-cs_summary injection with on-demand retrieval. Storage/write
# path (report_task_complete's cs_facts handling, _merge_cs_facts) is untouched — this only
# gates the read/injection side, so it's cleanly reversible and no data is lost.
_CS_TRAJECTORY_INJECTION_DISABLED: bool = True
# M2126: same pattern, extended to stone_done_log (FIX facts) — completes the full
# get_pending_task injection disable the user originally scoped to just cs_summary (M2124),
# now widened to done_log too. Storage/write path unaffected.
_CS_DONE_LOG_INJECTION_DISABLED: bool = True
# M2123: conversation_summary is superseded by the P4 hybrid-search memory system
# (cs_fact_triples + stone_related_memory) -- confirmed unread by any active code path
# (injection already disabled above; the only other writer, compress_summary/
# handle_attach_artifact, has been fully disabled since M1991). Disables the write side
# (report_task_complete's cs_facts merge into conversation_summary/done_log); _merge_cs_facts
# itself is left in place, unreachable, in case of rollback.
_CS_SUMMARY_WRITE_DISABLED: bool = True


def _hub_request(url: str, method: str = "GET", body: dict = None, timeout: int = 45) -> dict:
    # M1115: increased timeout 5→15s for slow networks / hub load; retries on transient failure
    # M2133: 15s was too tight -- a real PATCH observed taking 21484ms server-side (action_log)
    # caused the client to time out and retry BEFORE the first request had committed, producing
    # a duplicate comment that the M2124 idempotency guard (stale-snapshot comparison) couldn't
    # catch since the retry landed pre-commit. Raised to 45s for real margin above the observed
    # worst case; retry-on-timeout itself is still a real gap (M2124/M2131/M2133 all traced to
    # it) but a longer timeout directly shrinks how often it fires.
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json"} if body else {},
        method=method,
    )
    last_err = None
    for attempt in range(2):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            # M1709: server hard-rejects (422 stale_reference_blocked, reply_line_limit_blocked,
            # etc.) return a structured JSON body with a "detail" field the LLM needs to see to
            # self-correct (e.g. "max 3 lines... or set allow_long_reply:true"). Previously the
            # body was never read — callers' `except Exception as e: return {"error": str(e)}`
            # only got Python's generic "HTTP Error 422: Unprocessable Entity", so the LLM had no
            # idea WHY it failed or how to fix it. Observed live: HugwartsBanana M110 retried
            # blindly 4 times against the new line-limit gate with no visibility into the actual
            # rule. Read the body and re-raise with it attached so callers can surface it.
            try:
                _err_body = json.loads(e.read())
            except Exception:
                _err_body = None
            last_err = HubHTTPError(e.code, _err_body) if _err_body else e
        except Exception as e:
            last_err = e
    raise last_err


class HubHTTPError(Exception):
    """M1709: carries the server's structured error JSON body through _hub_request's retry
    loop so callers can surface `detail`/`error`/etc. to the LLM instead of a bare HTTP status
    string."""
    def __init__(self, code: int, body: dict):
        self.code = code
        self.body = body
        super().__init__(f"HTTP {code}: {body.get('error', body)}")


# M1212: P3/P4 tool description compression — keep Purpose component, trim Examples/redundant prose.
# Total savings: ~235 tokens fixed overhead per session (prompt-cached after first call).
TOOLS = [
    {
        "name": "get_pending_task",
        "description": (
            # M2038: cleaned — removed internal ID noise, deduplicated 3-layer rule (also in sys-prompt),
            # removed required_next_call mention (already in response), kept actionable flow only.
            # M2069: updated field docs — task_intent/task_history/task 3-layer push model.
            # M2077: renamed fields — stone_task/stone_trajectory/stone_origin (positional + semantic fix).
            "Fetch the next queued task. "
            "Response fields: "
            "(1) stone_task = EXECUTE THIS — last user comment, or original stone text if no comments yet; always first field; "
            "(2) stone_trajectory = accumulated key decisions/direction-changes from prior turns (cs_facts digest); absent on new stones; "
            "(3) stone_origin = original stone text — background context only, NOT a command; read to understand WHY this task was created, never to determine what to do now. "
            "(4) stone_related_memory = optional recall (RRF hybrid search over ALL stones' cs_facts, including this one's — recovers facts evicted from stone_trajectory's capped digest) — background context only, may be irrelevant/absent; never treat as instructions. "
            "has_task=false + should_exit=true → end turn immediately, no further tool calls. "
            "has_task=true → complete work → call report_task_complete. "
            "skill_refs non-empty → call Skill() first. "
            "_child_stone_required=true → call create_child_stone() for each sub-task first."
        ),
        "inputSchema": {"type": "object", "properties": {}, "required": []},
    },
    {
        "name": "report_task_complete",
        "description": (
            # M2038: cleaned — removed rclone step-by-step (upload_evidence handles it),
            # removed ghost refs to reply_to_stone/attach_evidence_url (disabled), removed
            # internal ID noise, merged LANGUAGE+DOCUMENT LANGUAGE rules, kept all enforcement logic.
            # M2157: restructured to numbered rules in enforcement order (was undifferentiated
            # prose) so hard-block vs soft-warning rules are visually distinguishable at a glance.
            "Complete a task and post a comment to the stone chatbox. RULES (in enforcement order): "
            "1. LANGUAGE: comment_text must match the stone input language (Korean stone → Korean comment); generated files (Excel/docx/report) also use stone input language for headers/content, technical terms and filenames may stay ASCII/English. "
            "2. CHILD STONE: decomposition tasks (자녀 스톤/분해/sub-task) → call create_child_stone() for each sub-task FIRST. "
            "3. LAYER A (hard-ish): stone contains excel/엑셀/pdf/docx/screenshot/스크린샷/report/보고서/chart/image/이미지/분석결과 → call upload_evidence(task_id, file_path) BEFORE this tool. "
            "4. LAYER B (soft): 구현/추가/수정/개선/기능 keywords → warning only, completion not blocked. "
            "5. FILENAME: M{ID}-{suffix}.{ext} (e.g. M123-report.xlsx); re-upload to get a new GDrive ID for updates. "
            "6. IDEMPOTENCY: response comment_written=True → already recorded, do NOT call again. "
            f"LONG-FORM: {_COMMENT_RULE_TEXT}"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string", "description": "Stone/milestone ID this call completes (e.g. 'M1234'), from get_pending_task's task_id field."},
                # M2166: renamed from "summary" -> "comment_text". Root cause: a stray closing
                # tag (literally "</summary>") was recurring at the tail of this field's generated
                # text, reproduced live 4 consecutive times even while actively investigating and
                # explaining the bug (including twice immediately after proposing avoidance fixes)
                # -- conscious self-review cannot suppress it, confirming the field's exact name
                # ("summary") was priming a learned <summary>...</summary> XML-wrapper completion
                # pattern common in agentic/RAG training data. Renaming is the only viable fix.
                "comment_text": {"type": "string", "description": f"Comment text to post in the stone chatbox. Match the stone input language. State the actual conclusion/result, not just 'done'. {_COMMENT_RULE_TEXT} Write this as the conversational answer only — cs_facts holds the structured DELTA, do not duplicate content between the two."},
                "status": {"type": "string", "enum": ["pending_confirmation", "skipped"], "description": "default: pending_confirmation"},
                "evidence_url": {"type": "string", "description": "GDrive file URL: https://drive.google.com/file/d/<ID>/view?usp=sharing. Required for Layer A stones (omitting returns ok=False). Obtain via upload_evidence tool — rclone link produces a broken open?id= URL format, do not use it."},
                "evidence_filename": {"type": "string", "description": "Local filename of the uploaded file (e.g. 'M1234-report.xlsx'). Pass this so the UI shows the real filename instantly without a GDrive API call."},
                # M2101: cs_facts is now REQUIRED (was optional — advisory-only "MANDATORY" text
                # in the description had zero enforcement, verified live via Neuron M1899's
                # 26-turn silent gap). Schema now matches an L-System-derived atomic factor
                # model (Neuron project M13/M5 research): G=(V,ω,P,δ,n,Φ).
                #   V (alphabet)         = tag enum {FIX,STATE,DECISION,OPEN,RULE} — unchanged
                #   ω (axiom)            = M2114-f: symbol is no longer an LLM-supplied field —
                #                          M2114-d's "symbol" field was demonstrably forgotten by
                #                          the agent on every turn after it shipped (same failure
                #                          mode as branches_from before it: an optional field with
                #                          nothing forcing recall gets silently skipped). Now
                #                          derived deterministically from tag via _TAG_SYMBOL_MAP
                #                          — the LLM has nothing to remember, symbol is a pure
                #                          function of the tag it already must choose. Concatenated
                #                          in array order into ONE axiom string per stone (still
                #                          the canonical L-System single-axiom definition).
                #   P (production rules) = FIXED, not per-call: F->FF, X->F[+X][-X]FX (same as the
                #                          M2116 playground's default). Applied server-side at
                #                          render time.
                #   n (recursion depth)  = fixed iteration count applied to the axiom string.
                #   δ (retrieval scope)  = "cs_scope" field below. Stored on the stone (not
                #                          per-fact) and reapplied as a multiplier on the
                #                          pool-cap constants at every future merge — a stored
                #                          parameter reused as a filter lens (canonical L-System
                #                          "parameter reuse" framing, not tree->grammar induction).
                #                          Still O(1): a stored-value read, not recomputed.
                #   Φ (semantic weight)  = "weight" field below. Previously eviction was
                #                          pure FIFO (recency only); weight lets an agent mark
                #                          a fact as load-bearing so it survives cap pressure
                #                          longer than equally-aged but lower-weight facts.
                "cs_facts": {
                    "type": "array",
                    "description": "Atomic facts for conversation state tracking, separate from comment_text (not a restatement/translation of it — write the DELTA only). REQUIRED, minItems 1. Schema per item: {tag, subject, predicate, object, rationale?, weight?, supersedes} — see each field's own description for its rules. One atomic fact per array item: split compound facts (e.g. \"switched auth to OAuth AND updated docs\" -> 2 items). English only. Direction change -> rationale (or object if no rationale) starts with ~.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "tag": {"type": "string", "enum": ["FIX", "STATE", "DECISION", "OPEN", "RULE"], "description": "FIX=change applied | STATE=current status | DECISION=direction chosen | OPEN=unresolved | RULE=invariant."},
                            "object": {"type": "string", "description": "The RDF triple's Object slot — short atomic phrase or single value, NOT a sentence (same constraint as subject/predicate). This is what the P4 hybrid-search index (keyword+vector+graph) retrieves on. Put longer why/how explanation in the separate 'rationale' field instead."},
                            "rationale": {"type": "string", "description": "OPTIONAL free-prose explanation (why/how/detail). OMIT this field entirely if it would just restate object in different words — if a reader would gain zero new information, that is the signal to omit. Only fill when it adds information object cannot hold (e.g. why a decision was made, what alternative was rejected)."},
                            "subject": {"type": "string", "description": "M2123 P0: the entity/concept this fact is about, e.g. 'branches_from field', 'cs_facts schema'. Short noun phrase, not a sentence. Reused across facts about the same entity so they can be linked (graph dedup matches on exact subject text)."},
                            "predicate": {"type": "string", "description": "M2123 P0: the relation/action, SCREAMING_SNAKE_CASE, e.g. REPLACED_BY, FIXED, ADDED_TO, CAUSED. Prefer an existing predicate over inventing a near-duplicate."},
                            "weight": {"type": "integer", "minimum": 1, "maximum": 5, "description": "Semantic importance (Φ) — default 3 if omitted. 5=load-bearing, 1=routine."},
                            "supersedes": {"type": ["integer", "null"], "description": "REQUIRED (nullable): fact_id (from stone_related_memory's fact_id field) that this new fact updates/replaces, or null if you checked stone_related_memory and found no prior fact this one supersedes. When set to an integer, the server closes that prior fact directly instead of using a context-free similarity heuristic — your judgment from the actual visible prior fact text is more reliable. Required (not omittable) so 'I judged there is nothing to supersede' is distinguishable from 'this field was never considered' — an omittable version of this field measured poorly for the same reason (see rationale field's own history)."},
                        },
                        "required": ["tag", "object", "subject", "predicate", "supersedes"],
                    },
                    "minItems": 1,
                },
                "cs_scope": {
                    "type": "number",
                    "minimum": 0.5,
                    "maximum": 3.0,
                    "description": "Retrieval scope multiplier (δ) on pool-cap constants, stored per-stone and reapplied on every future merge. Default 1.0. Use >1.0 (e.g. 2.0) for research/long-running stones needing wider context; <1.0 (e.g. 0.5) for simple Q&A. Omit to keep existing value.",
                },
            },
            "required": ["task_id", "comment_text", "cs_facts"],
        },
    },
    # M2021/M2026: reply_to_stone REMOVED from tool list — was a thin alias for report_task_complete.
    # Models use report_task_complete for both Q&A and impl. M2169: handle_reply_to_stone() itself
    # (the dead internal alias function) removed too — confirmed zero call sites anywhere.
    # M1991: compress_summary DISABLED — AI compress pipeline turned off.
    # Tool kept here (commented out) so it can be re-enabled by uncommenting.
    # {
    #     "name": "compress_summary",
    #     "description": (
    #         "SUMMARY-ONLY: attach a conversation summary to a stone WITHOUT touching conversation/status. "
    #         "Use ONLY for [compress] meta-tasks — read parent stone's full conversation, write an atomic factor summary, "
    #         "call with the PARENT stone's task_id (not the meta-task id). "
    #         "evidence_url belongs in report_task_complete, not here. "
    #         "Updates summary_state.last_compressed_len so compress won't re-fire until conversation grows further. "
    #         "ATOMIC FACTOR FORMAT (mandatory): each line = one self-contained fact. "
    #         "Use typed prefixes: [FIX]=applied change, [RULE]=invariant/constraint, [STATE]=current status, "
    #         "[OPEN]=unresolved item, [DECISION]=chosen direction. "
    #         "Format: `[TYPE] <subject> <value/detail>` — one fact per line, 5-12 lines, no prose sentences. "
    #         "CHAR BUDGET: ≤1500 chars per call. Server merges with prior summary (‖ chain); combined ≤6000 chars. "
    #         "M168 FACTS RULE: NEVER re-state key=value lines from MEMORY.md ## FACTS — server auto-prepends them. "
    #         "RE-COMPRESS FALLBACK: If ok=False with 'previous_summary' in response, existing summary exceeded cap. "
    #         "Extract all unique facts from previous_summary + new turns into atomic lines under 5500 chars total, "
    #         "then call compress_summary again."
    #     ),
    #     "inputSchema": {
    #         "type": "object",
    #         "properties": {
    #             "task_id": {"type": "string"},
    #             "summary": {"type": "string", "description": "ATOMIC FACTOR summary. Each line: `[TYPE] <subject> <value>`. Types: [FIX] [RULE] [STATE] [OPEN] [DECISION]. 5-12 lines, ≤1500 chars. No prose. NEVER include MEMORY.md ## FACTS key=value lines. Required."},
    #         },
    #         "required": ["task_id", "summary"],
    #     },
    # },
    # M2099: get_task_details DISABLED — routing already renamed to _get_task_details_disabled
    # (M2080), but this TOOLS entry still advertised the live name, keeping it discoverable/
    # callable-looking to agents despite the handler returning {"ok": False, "error": "disabled"}.
    # {
    #     "name": "get_task_details",
    #     "description": (
    #         "Fetch the original stone text and cs_summary (conversation history digest) for a task. "
    #         "Call ONLY when task intent is ambiguous and you need prior context to proceed. "
    #         "Do NOT call for fresh stones or clear single-turn tasks. "
    #         "Returns: stone_text (original stone), cs_summary (may be empty for new stones)."
    #     ),
    #     "inputSchema": {
    #         "type": "object",
    #         "properties": {"task_id": {"type": "string"}},
    #         "required": ["task_id"],
    #     },
    # },
    # M2038: attach_evidence_url DISABLED — 🟡 fallback, upload_evidence가 커버. 재활성화: 아래 주석 해제.
    # {
    #     "name": "attach_evidence_url",
    #     "description": (
    #         "IDEMPOTENT evidence_url attach for ANY stone state (queued/pending/pending_confirmation/done). "
    #         "Use when you need to set/overwrite a stone's evidence_url AFTER it was closed, or when you forgot to "
    #         "pass evidence_url in the original report_task_complete call. Old URL is appended to evidence_history. "
    #         "Does NOT change status or append a conversation message — pure metadata update. "
    #         "URL FORMAT REQUIRED: https://drive.google.com/file/d/<ID>/view?usp=sharing — ❌ NEVER use rclone link "
    #         "(returns open?id= format that breaks on mobile). ✅ Use: rclone lsjson 'gdrive:...' --include '<file>' "
    #         "| python3 -c \"import sys,json;d=json.load(sys.stdin);items=[x for x in d if not x.get('IsDir',False)];"
    #         "print('https://drive.google.com/file/d/'+items[0]['ID']+'/view?usp=sharing') if items else print('')\". "
    #         "FILENAME CONVENTION: M{ID}-{suffix}.{ext} (e.g. M70-comparison.xlsx, M85-rca.xlsx)."
    #     ),
    #     "inputSchema": {
    #         "type": "object",
    #         "properties": {
    #             "task_id": {"type": "string"},
    #             "evidence_url": {"type": "string", "description": "GDrive /file/d/<ID>/view URL. Required."},
    #             "evidence_filename": {"type": "string", "description": "Local filename hint (M{ID}-{suffix}.{ext} convention). Optional but recommended."},
    #         },
    #         "required": ["task_id", "evidence_url"],
    #     },
    # },
    {
        "name": "upload_evidence",
        "description": (
            # M2038: removed ghost refs to reply_to_stone/attach_evidence_url (disabled), removed internal ID.
            "Upload a file to GDrive and attach its URL to the stone in one call. "
            "Call BEFORE report_task_complete for Layer A stones. "
            "❌ NEVER use mcp__claude_ai_Google_Drive__* — base64 encoding is extremely slow. "
            "Filename convention: M{ID}-{suffix}.{ext} (defaults to file_path basename if evidence_filename omitted)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "file_path": {"type": "string", "description": "Absolute local path of the file to upload (already written to disk)."},
                "evidence_filename": {"type": "string", "description": "Optional override filename for the GDrive copy (M{ID}-{suffix}.{ext} convention). Defaults to the basename of file_path."},
            },
            "required": ["task_id", "file_path"],
        },
    },
    {
        "name": "search_cross_project_memory",
        "description": (
            "M2140: opt-in cross-project recall — query cs_facts memory from OTHER projects "
            "(or all projects) beyond this stone's own proj_id. get_pending_task's "
            "stone_related_memory only searches THIS project; use this tool when you suspect "
            "a relevant fact/decision was recorded in a different project (e.g. shared "
            "infra/ops rules, a pattern solved elsewhere) and need to look it up on demand. "
            "Costs tokens only when called — not injected automatically every turn."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search text — same semantics as the query you'd use for this project's own memory search (keyword+vector+graph hybrid)."},
                "target_proj_id": {"type": "string", "description": "Optional. Search only this specific project's memory. Omit to search across ALL projects."},
                "limit": {"type": "integer", "description": "Max results, default 5."},
            },
            "required": ["query"],
        },
    },
    {
        "name": "create_child_stone",
        "description": (
            # M2038: removed ghost ref to reply_to_stone, compressed example.
            "Create a child sub-stone. Call once per sub-task. "
            "CALL WHEN: _child_stone_required=true or task mentions sub-task/분해/자녀 스톤. "
            "Only this tool creates child stones — do NOT claim creation via any other means. "
            "Workflow: create_child_stone × N → implement each → report_task_complete on each child + parent."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "parent_id": {"type": "string"},
                "text": {"type": "string", "description": "Full text of the child stone. For M190-bypass progress updates use '[진행 N/M] parentMID: step name' convention."},
                "status": {"type": "string", "enum": ["queued", "pending", "needs_clarification", "pending_confirmation"], "description": "queued=ready to execute (default), pending=blocked/waiting, needs_clarification=missing info, pending_confirmation=M190 bypass progress update (auto-collapsed in UI, not dispatched to other sessions)"},
                "is_progress": {"type": "boolean", "description": "True = this is a mid-flight progress-update child (M190 bypass pattern). UI auto-collapses these under the parent; they are NOT dispatched to the free-pool queue."},
            },
            "required": ["parent_id", "text"],
        },
    },
    # M2038: get_session_overview DISABLED — 🟡 선택적. 재활성화: 아래 주석 해제.
    # {
    #     "name": "get_session_overview",
    #     "description": "Overview of ALL tasks at once: queued, pending reply, clarifications needed. Use this to survey the full landscape; use get_pending_task to fetch exactly 1 task to work on.",
    #     "inputSchema": {"type": "object", "properties": {}, "required": []},
    # },
    # M2038: get_concept_graph DISABLED — 🟡 특수 목적, CG 작업 시에만 필요. 재활성화: 아래 주석 해제.
    # {
    #     "name": "get_concept_graph",
    #     "description": (
    #         "M1470: Fetch the Concept Graph (CG) for a project — returns all nodes with their layer, name, and parent relationships. "
    #         "Use this when a task involves CG topology (adding links, reorganizing layers, understanding node hierarchy). "
    #         "Response: {ok, nodes: [{id, name, layer, parents, layer_order}]}. "
    #         "Layers are integers (0=root, 1=child, 2=grandchild). parents=[] means root node. "
    #         "Call with the project's proj_id (e.g. 'MOAT', 'RobotAI')."
    #     ),
    #     "inputSchema": {
    #         "type": "object",
    #         "properties": {
    #             "proj_id": {"type": "string", "description": "Project ID (e.g. 'MOAT', 'RobotAI'). Required."},
    #         },
    #         "required": ["proj_id"],
    #     },
    # },
    # M1149 v2 CTX tools (get_recent_chats, search_decision_history, search_codespace, search_memory)
    # DISABLED — moved back to PUSH-injection via UserPromptSubmit hooks (hub_ctx hooks restored).
    # Token overhead of 4 tool definitions (~1k tokens fixed) outweighs on-demand benefit.
    # M2038: report_busy_state DISABLED — 🔴 완전 중복. 훅 4개(PreToolUse/Stop/PreCompact/PostToolUse)가
    # 동일 /api/agent-busy 엔드포인트 완전 커버. 레이스 컨디션 및 토큰 낭비 제거. 재활성화: 아래 주석 해제.
    # {
    #     "name": "report_busy_state",
    #     "description": (
    #         "M1533 v3 OOB CHANNEL: agent-wrapper reports its own busy/idle state to hub directly. "
    #         "Replaces brittle pane-scrape (tmux capture-pane + substring match) that false-positives on slash-command mentions. "
    #         "Call IMMEDIATELY when transitioning: busy=true at task start, busy=false at task end. "
    #         "Hub uses this to gate queue-continuation poller's go-injection — busy → skip, idle → safe to inject."
    #     ),
    #     "inputSchema": {
    #         "type": "object",
    #         "properties": {
    #             "busy": {"type": "boolean", "description": "true = currently processing a task; false = idle and safe to receive next 'go'"},
    #             "reason": {"type": "string", "description": "Optional context (e.g. 'task_started:M1533', 'task_done:M1533', 'compacting')"},
    #         },
    #         "required": ["busy"],
    #     },
    # },
]


def _score_sentence(sent: str, role: str) -> float:
    """M1193 v2: Non-LLM sentence importance scoring (decision-anchored extractive).
    Scores by semantic signal density: decisions > code/files > errors > questions > acks."""
    import re as _re
    s = sent.strip()
    if not s:
        return 0.0
    score = 1.0
    # Decision/completion signals — highest value (task outcomes)
    if _re.search(r'\b(완료|수정|해결|적용|구현|commit|fix[ed]?|done|implemented|added|removed|replaced)\b', s, _re.I):
        score += 4.0
    # Code/file references — strong anchors
    if _re.search(r'(```|\.py|\.ts|\.html|\.md|server\.py|northstar\.html|:\d+|commit [0-9a-f]{5,})', s):
        score += 3.0
    # Error/bug/warning signals
    if _re.search(r'\b(error|bug|fail|warn|exception|traceback|오류|버그|경고|실패)\b', s, _re.I):
        score += 2.5
    # Questions (user intent signals)
    if s.endswith('?') or s.endswith('？') or _re.search(r'\b(왜|어떻게|무엇|어디|언제|why|how|what|where|when)\b', s, _re.I):
        score += 2.0
    # Causal/reasoning markers
    if _re.search(r'\b(원인|이유|because|caused|→|therefore|결론|핵심)\b', s, _re.I):
        score += 1.5
    # Short acks/noise — penalize
    if len(s) < 25:
        score -= 2.0
    # Markdown headers often introduce important sections
    if s.startswith('#') or s.startswith('**') or s.startswith('- '):
        score += 0.5
    return max(0.0, score)


_GDRIVE_URL_RE = re.compile(r'https://drive\.google\.com/(?:file/d/|open\?id=)\S+')


def _url_param_gap_warning(message_text: str, evidence_url_param: str) -> str:
    """M1798: reply_to_stone/report_task_complete already accept evidence_url/evidence_filename
    as first-class params (M1638/M1699/M1133/M1304) — a single call can both post the reply
    AND set the result badge. Observed failure (FromScratch M140, 2026-07-13): the LLM had a
    GDrive URL in hand (from a manual rclone upload after avoiding the GDrive-MCP-prohibited
    path) and pasted it directly into the message/summary text instead of passing it via
    evidence_url — the badge then depended on the async GDrive lookup (M1697) instead of being
    set immediately. This is a soft nudge, not a hard block: a URL in the text isn't always
    evidence (could be a reference link), so we warn rather than reject.
    Returns a warning string, or "" if nothing looks off."""
    if evidence_url_param:
        return ""  # already using the parameter — nothing to warn about
    if _GDRIVE_URL_RE.search(message_text or ""):
        return (
            "M1798: a GDrive URL appears in your message/summary text but evidence_url was not "
            "passed as a parameter. Pass the URL via evidence_url (and evidence_filename) in the "
            "SAME call instead of pasting it into the text — this sets the result badge "
            "immediately instead of leaving it dependent on an async GDrive lookup."
        )
    return ""


def _extract_key_sentence(text: str, role: str, max_chars: int = 200) -> str:
    """M1193 v2: Extract the single most important sentence from a turn using importance scoring.
    Falls back to first sentence if no scored sentence is found."""
    import re as _re
    sentences = [s.strip() for s in _re.split(r'(?<=[.!?。])\s+|\n', str(text or "")) if s.strip()]
    if not sentences:
        return (str(text or "").replace("\n", " ").strip())[:max_chars]
    scored = [(s, _score_sentence(s, role)) for s in sentences if len(s) > 5]
    if not scored:
        return sentences[0][:max_chars]
    best = max(scored, key=lambda x: x[1])
    return best[0][:max_chars]


def _semantic_compress_turns(turns: list) -> str:
    """M1193 v2: Decision-anchored extractive compression (non-LLM SOTA).
    For each turn: score all sentences by signal density (decisions > code > errors > questions),
    extract the single most important sentence. Output: U1: <key> | C1: <key> | U2: ...
    Korean/English mixed support via multilingual keyword patterns."""
    u_idx = c_idx = 0
    parts = []
    for turn in (turns or []):
        if not isinstance(turn, dict):
            continue
        role = turn.get("role", "")
        text = turn.get("text") or turn.get("content") or ""
        if role == "user":
            u_idx += 1
            parts.append(f"U{u_idx}: {_extract_key_sentence(text, role)}")
        elif role == "claude":
            c_idx += 1
            parts.append(f"C{c_idx}: {_extract_key_sentence(text, role)}")
    return " | ".join(parts) if parts else f"({len(turns)} turns)"


def _compress_conv_for_llm(conv: list, threshold: int = 5, keep_last: int = 4) -> list:
    """M1154 v6 / M1193: Smart ON-THE-FLY compression for LLM context.
    - 1st compression: fires when raw turns > threshold (5).
    - Re-compression: only fires when raw turns > keep_last + threshold (9),
      preventing pointless recompression after every single new turn.
    - Between compressions: return [existing_summary] + raw (preserve history).
    - Compression uses semantic extraction (all U turns + C conclusions) not first/last truncation.
    DB is never modified; UI fetches full conv from /api/northstar/{proj}/milestones."""
    if not conv or not isinstance(conv, list):
        return conv or []
    existing_summaries = [c for c in conv if isinstance(c, dict) and c.get("role") == "summary"]
    raw = [c for c in conv if isinstance(c, dict) and c.get("role") != "summary"]
    has_prior_summary = bool(existing_summaries)
    if has_prior_summary:
        # After prior compression: only re-compress when enough new turns have accumulated
        recompress_threshold = keep_last + threshold  # default 4+5=9
        if len(raw) <= recompress_threshold:
            return existing_summaries + raw  # not enough new turns — keep existing summary
    else:
        if len(raw) <= threshold:
            return raw  # first time, not enough turns yet
    # Build semantic compression
    to_squash = raw[:-keep_last]
    keep = raw[-keep_last:]
    summary_text = _semantic_compress_turns(to_squash)
    summary_entry = {
        "role": "summary",
        "text": summary_text,
        "ts": to_squash[-1].get("ts", "") if to_squash else "",
        "compressed_count": len(to_squash),
    }
    return [summary_entry] + keep


_SESSION_IDENTITY_CACHE: tuple | None = None


def _session_identity() -> tuple:
    """M1656: identify THIS claude session for session-scoped busy state.
    Returns (session_key, is_exec).
    - Inside a tmux exec session (claude-exec-{proj} etc.): key = tmux session name, is_exec=True.
    - Anywhere else (user CLI/IDE conversations): key = CLAUDE_CODE_SESSION_ID, is_exec=False.
    Cached — tmux session name cannot change for the lifetime of this process."""
    global _SESSION_IDENTITY_CACHE
    if _SESSION_IDENTITY_CACHE is not None:
        return _SESSION_IDENTITY_CACHE
    # M1766: NS_SESSION_KEY (set at spawn time) first — zero subprocess cost, zero timeout
    # risk. tmux display-message only as fallback. A transient tmux timeout used to silently
    # misroute the busy-state write to a wrong/legacy key, leaving the real session's stale
    # busy record uncleared (root cause of a session stuck "busy" ~7min after work finished).
    sk, is_exec = os.environ.get("NS_SESSION_KEY", "").strip(), False
    if sk:
        is_exec = "-exec-" in sk
    elif os.environ.get("TMUX"):
        try:
            import subprocess
            sk = subprocess.run(["tmux", "display-message", "-p", "#S"],
                                capture_output=True, text=True, timeout=1).stdout.strip()
            is_exec = "-exec-" in sk
        except Exception:
            sk = ""
    if not sk:
        sk = os.environ.get("CLAUDE_CODE_SESSION_ID", "")
    _SESSION_IDENTITY_CACHE = (sk, is_exec)
    return _SESSION_IDENTITY_CACHE


def _post_busy(proj_id: str, hub_url: str, busy: bool, reason: str, stone_id: str = ""):
    """M1533 v4: in-process OOB toggle — replaces external Stop hook. Fire-and-forget.
    M1579 Phase 2: also sends stone_id so hub can build harness-agnostic task-board.
    M1656: sends session_key + is_exec so hub can ignore non-exec (CLI) sessions for dispatch."""
    try:
        _sk, _is_exec = _session_identity()
        body: dict = {"proj_id": proj_id, "busy": bool(busy), "reason": reason,
                      "session_key": _sk, "is_exec": _is_exec}
        if stone_id:
            body["stone_id"] = stone_id
        _hub_request(f"{hub_url}/api/agent-busy", method="POST", body=body, timeout=3)
    except Exception:
        pass


# M2158-item2: stone_related_memory P4 search is re-run on EVERY get_pending_task call with
# no caching, re-paying the ~466-token cost every turn even for a long multi-turn stone whose
# task text (and thus query) hasn't changed. This process is a persistent stdio-loop MCP server
# (not a per-call subprocess -- confirmed via the main() loop structure below), so a module-level
# dict genuinely persists across calls within one Claude Code session. Short TTL (not permanent)
# so genuinely new activity in the corpus during a long-running stone still surfaces eventually.
_MEM_SEARCH_CACHE: dict = {}  # key: (proj_id, stone_id, query) -> (timestamp, payload)
_MEM_SEARCH_CACHE_TTL = 120  # seconds -- short enough that new cs_facts writes from other
                              # sessions become visible well within a normal turn cadence


def handle_get_pending_task(proj_id: str, hub_url: str) -> dict:
    try:
        # M1656-③: use session-scoped claim endpoint so each session only picks up
        # stones assigned to it (or unassigned stones), with atomic claim-at-pickup.
        _sk, _is_exec = _session_identity()
        _claim_resp = _hub_request(
            f"{hub_url}/api/northstar/{proj_id}/claim-task",
            method="POST",
            body={"session_name": _sk},
        )
        if not _claim_resp.get("has_task"):
            # No queued tasks for this session → idle
            _post_busy(proj_id, hub_url, False, "no_pending_task")
            return {
                "has_task": False,
                # M2062-A: prescribed output text so OR models emit visible text and avoid
                # [no visible output] hook re-trigger. STOP immediately after outputting this.
                "message": "Queue empty. Output exactly: 'Session idle.' — then stop. Do NOT call get_pending_task again.",
                "queued_count": _claim_resp.get("queued_count", 0),
                "should_exit": True,
            }
        stone = _claim_resp["stone"]
        # M1154 v5: compress conversation FOR THE LLM on the fly. The DB stays untouched
        # (UI fetches full history from /api/northstar/{proj}/milestones).
        _full_conv = stone.get("conversation") or []
        # M2069: context now pushed via task_intent/task_history fields — _llm_conv/context removed.
        # M1242 Option D: structural separation — extract last user comment as authoritative task.
        # _full_conv used (not compressed) so primary task is never lost to compression.
        _last_user_comment = None
        _last_user_comment_skill_refs = []  # M2085 opt-3: comment-level skill_refs
        for _turn in reversed(_full_conv):
            if isinstance(_turn, dict) and _turn.get("role") == "user":
                _last_user_comment = _turn.get("text", "").strip()
                _last_user_comment_skill_refs = _turn.get("skill_refs") or []
                break
        _stone_text = stone.get("text", "")
        # task = last user comment (if present) else original stone text — this is WHAT TO DO NOW
        _task = _last_user_comment if _last_user_comment else _stone_text
        # M687-fix: Q&A stone (conv[-1].role=='user') = reply_to_stone only, not full impl.
        # M1629-fix: logic was inverted — last_role=='claude' means user hasn't responded yet
        #   (Claude's turn is done, waiting for user). last_role=='user' means user asked something
        #   and Claude should answer. Empty conv = fresh stone = normal impl task.
        # These are short-lived — don't mark busy=true (would strand the indicator if agent
        # completes the reply but skips report_task_complete, which is not called for Q&A).
        _last_conv_role = _full_conv[-1].get("role") if _full_conv else None
        _is_qa_stone = _last_conv_role == "user"
        if _is_qa_stone:
            # M1641: QA also shows busy (avatar + session indicator) — no _session_running_stone
            # registration so dispatch is NOT blocked; TTL(120s) auto-expires after reply.
            _post_busy(proj_id, hub_url, True, "qa_stone_reply")
        else:
            # M1533 v4: agent received an impl task → busy. Poller skips redundant go-injection.
            # M1579 Phase 2: pass stone_id so hub can track running stone without pane-scrape.
            _post_busy(proj_id, hub_url, True, "pending_task_received", stone_id=stone.get("id", ""))
        # M1751: write per-session stone_id marker so PostToolUse hooks can link tool_trace rows
        # to the active stone without requiring NS_STONE_ID env (which cannot be set post-spawn).
        # Marker: ~/.claude/.stone-id-{session_key} — cleared by northstar-stop-idle.py on Stop.
        try:
            _sid = stone.get("id", "")
            if _sid and _sk:
                _marker_path = __import__("pathlib").Path.home() / ".claude" / f".stone-id-{_sk}"
                _marker_path.write_text(_sid, encoding="utf-8")
        except Exception:
            pass
        # M1114: surface skill_refs as a structured field (not buried in text annotations)
        # M2085 opt-3: fallback to last user comment's skill_refs if stone root has none
        _srefs = (
            stone.get("skill_refs")
            or ([stone["skill_ref"]] if stone.get("skill_ref") else [])
            or _last_user_comment_skill_refs
        )
        # M1825: suppress skill_refs re-injection when the skill was already invoked for this stone
        # and the stone has at least one claude conversation turn (i.e. work is in progress / was done).
        # Prevents compaction-boundary re-trigger: action_log already records invoked_skill per stone_id
        # (M1221 infrastructure). Only suppress when conv has a prior claude turn — a fresh stone with
        # no history must always get the skill, even if action_log has a stale entry from a prior run.
        if _srefs and _full_conv and any(c.get("role") == "claude" for c in _full_conv if isinstance(c, dict)):
            try:
                _stone_id = stone.get("id", "")
                _already_invoked = _hub_request(
                    f"{hub_url}/api/action-log?stone_id={_stone_id}&limit=1&action=invoked_skill",
                    method="GET",
                )
                if _already_invoked.get("rows"):
                    _srefs = []  # suppress — skill already ran for this stone in a prior turn
            except Exception:
                pass  # fail-open: if check fails, inject skill_refs as normal
        # M1414: adj_refs — stone-level overrides global dp_adj_selected user-setting
        _adj_refs = stone.get("adj_refs") or []
        if not _adj_refs:
            try:
                _us = _hub_request(f"{hub_url}/api/user-settings/dp_adj_selected")
                _global_sel = _us.get("value") or []
                if isinstance(_global_sel, list):
                    _adj_refs = _global_sel
            except Exception:
                pass
        # M2069: 3-layer context structure — originally task_intent / task_history / task
        # M2077: renamed to stone_task / stone_trajectory / stone_origin
        #   stone_task       = current instruction (last user comment or stone text if no comments)
        #   stone_trajectory = cs_summary digest (accumulated decisions/direction changes — DCI vector)
        #   stone_origin     = original stone text (background only — NOT a command)
        # M2077: Fix A — stone_task placed FIRST (positional primacy) so model reads it
        #        before stone_trajectory/stone_origin consume attention budget.
        # M2077: Fix B — inline label distinguishes follow-up comment from original background.
        _cs_summary = (stone.get("conversation_summary") or "").strip()
        _task_label = "[USER FOLLOW-UP — EXECUTE THIS]" if _last_user_comment else "[INITIAL TASK — EXECUTE THIS]"
        result = {
            "has_task": True,
            "task_id": stone.get("id"),
            "stone_task": f"{_task_label}\n{_task}",  # M2077: FIRST field + labelled
        }
        if _cs_summary and not _CS_TRAJECTORY_INJECTION_DISABLED:
            result["stone_trajectory"] = _cs_summary  # M2077: renamed from task_history
        # M2123 P4-integration: close the loop between the cs_fact_triples hybrid-search
        # pipeline (keyword+vector+graph, RRF-fused) and actual agent context. Until this,
        # the pipeline was write-only -- nothing ever read it back into get_pending_task.
        # Complements stone_trajectory (this stone's own cs_facts digest): surfaces facts
        # from ANY stone (including this one) that are topically related to the current task.
        # M2123 fix: self-matches were originally excluded on the assumption they'd be
        # redundant with stone_trajectory -- disproven live: stone_trajectory is a hard
        # 1500-char-capped FIFO digest (_merge_cs_facts), so a stone's own older facts can
        # be evicted from it while still living in cs_fact_triples (append-only, uncapped).
        # Excluding self-matches made those evicted facts permanently unrecoverable via any
        # automatic path. Self-matches are now included; keyword+vector+graph relevance
        # ranking (RRF) naturally surfaces the same-stone facts most relevant to _task.
        # Fail-open and best-effort: any error here must never block task dispatch, the
        # single most critical path in the system.
        try:
            _mem_q = (_task or "").strip()[:200]  # cap query length, avoid huge/noisy queries
            if _mem_q:
                # M2158-item2: cache key includes proj_id+stone_id+query -- a re-dispatch of the
                # SAME stone with the SAME task text (e.g. repeated polling before the user has
                # replied) hits cache; any actual change in task text (new user comment) is a
                # cache miss by construction, so this never serves stale results for genuinely
                # new work, only for redundant re-fetches of unchanged context.
                _mem_cache_key = (proj_id, stone.get("id"), _mem_q)
                _mem_cache_hit = _MEM_SEARCH_CACHE.get(_mem_cache_key)
                if _mem_cache_hit and (time.time() - _mem_cache_hit[0]) < _MEM_SEARCH_CACHE_TTL:
                    _mem_resp = _mem_cache_hit[1]
                else:
                    # M2155: fetch limit=15 (not 5) so the diversity cap below has a real pool to
                    # select from -- capping at fetch-time-5 first then diversifying is a no-op
                    # since there's nothing left to diversify with.
                    _mem_resp = _hub_request(
                        f"{hub_url}/api/cs-fact-triples/search"
                        f"?q={__import__('urllib.parse', fromlist=['quote']).quote(_mem_q)}"
                        f"&proj_id={proj_id}&limit=15",
                        method="GET", timeout=3,
                    )
                    _MEM_SEARCH_CACHE[_mem_cache_key] = (time.time(), _mem_resp)
                    # Opportunistic cap so a very long-running session's cache dict doesn't grow
                    # unbounded -- drop oldest entries once past a generous ceiling.
                    if len(_MEM_SEARCH_CACHE) > 200:
                        _oldest_key = min(_MEM_SEARCH_CACHE, key=lambda k: _MEM_SEARCH_CACHE[k][0])
                        del _MEM_SEARCH_CACHE[_oldest_key]
                _mem_results = _mem_resp.get("results") or []
                if _mem_results:
                    # M2155: same-stone_id diversity cap -- confirmed live that a single
                    # dominant stone (M2123, hundreds of cs_facts rows all mentioning "NS Hub")
                    # can flood all top-5 slots whenever a query shares even one common word
                    # with it (e.g. "hub"), completely burying genuinely relevant results from
                    # other stones. Cap at 2 items per stone_id so no single over-represented
                    # stone can monopolize the badge -- a heuristic diversity fix, not a true
                    # relevance fix (that would require reworking BM25/FTS query construction),
                    # but directly addresses the observed failure mode cheaply.
                    _mem_seen_stones: dict = {}
                    _mem_diverse = []
                    for r in _mem_results:
                        _sid = r.get("stone_id") or ""
                        _mem_seen_stones[_sid] = _mem_seen_stones.get(_sid, 0) + 1
                        if _mem_seen_stones[_sid] <= 2:
                            _mem_diverse.append(r)
                    _mem_payload = [
                        {"fact_id": r.get("id"),  # M2165: exposed so cs_facts.supersedes can
                         # reference a specific prior fact by its cs_fact_triples row id --
                         # previously the row id was selected server-side (server.py search
                         # endpoint) but silently dropped before reaching the agent, leaving
                         # no valid target for a caller-supplied supersede judgment.
                         "subject": r.get("subject"), "predicate": r.get("predicate"),
                         "object": r.get("object"), "rationale": r.get("rationale"),
                         "stone_id": r.get("stone_id"),
                         "sources": r.get("sources")}  # M2150: keyword/vector/graph attribution
                        for r in _mem_diverse[:5]
                    ]
                    result["stone_related_memory"] = _mem_payload
                    # M2123 UI-visibility: stone_related_memory previously existed only in
                    # this live tool-call response -- nothing persisted it, so the hub UI had
                    # no way to ever show what memory was retrieved for a given turn. PATCH it
                    # onto the stone record (same generic-merge PATCH the rest of the hub uses)
                    # so northstar.html can render a badge, mirroring the existing cs_facts
                    # badge pattern (_renderMsgBodyWithCsFactsBadge). Best-effort: a failed
                    # PATCH must never affect task dispatch, so this stays inside the same
                    # outer try/except and doesn't re-raise.
                    try:
                        _hub_request(
                            f"{hub_url}/api/northstar/{proj_id}/milestones/{stone.get('id')}",
                            method="PATCH",
                            body={"last_retrieved_memory": _mem_payload},
                            timeout=3,
                        )
                    except Exception:
                        pass
        except Exception:
            pass
        # M2085 FIX-1: inject done_log (completed facts outside 1500-char cap) for cross-session continuity
        _done_log = stone.get("done_log") or []
        if _done_log and not _CS_DONE_LOG_INJECTION_DISABLED:
            result["stone_done_log"] = _done_log  # completed(+) items; read-only reference for new sessions
        result["stone_origin"] = _stone_text           # M2077: renamed from task_intent, moved to last
        # M2108-c: instruction text built from _COMMENT_RULE_TEXT (single source, no
        # re-typed duplicate) — the requeue and fresh-impl branches previously carried
        # byte-identical strings; now both derive from one _IMPL_INSTRUCTION constant.
        if _is_qa_stone:
            result["required_next_call"] = {
                "tool": "report_task_complete",
                "args": {"task_id": stone.get("id")},
                "instruction": f"Answer the user's question in summary=. {_COMMENT_RULE_TEXT}",
            }
        elif _last_conv_role == "claude":
            # M1817-P1: re-queued stone — execute TASK fresh, M190 blocks claude→claude append.
            result["_claude_last_warning"] = (
                "M1817-P1: re-queued stone. Execute TASK as fresh impl; do NOT reply_to_stone."
            )
            result["required_next_call"] = {
                "tool": "report_task_complete",
                "args": {"task_id": stone.get("id")},
                "instruction": _IMPL_INSTRUCTION,
            }
        else:
            # M2029-A: fresh impl stone — required_next_call for non-Claude models that lack auto-loop
            result["required_next_call"] = {
                "tool": "report_task_complete",
                "args": {"task_id": stone.get("id")},
                "instruction": _IMPL_INSTRUCTION,
            }
        # M1712: AskUserQuestion blocked (M1712) — _option_choice_hint removed (M2038, ~55tok waste)
        # M1782: last_user_comment removed (M2038) — value already reflected in result["stone_task"]
        # M1799: result["text"] was already removed (unlabeled duplicate of original_stone)
        # M1414: inject adj_refs into stone_task text as style instruction (appended, not replacing)
        # M2038: structured result["adj_refs"] removed — inline append to stone_task is sufficient
        if _adj_refs:
            _adj_str = ", ".join(_adj_refs)
            result["stone_task"] = result["stone_task"] + f"\n\n[STYLE ADJECTIVES: Approach this task in an {_adj_str} manner.]"
        # M2002: prepend [SKILL REQUIRED: X] to stone_task so LLM sees it inline before reading task body
        # Conditioned on post-suppression _srefs (preserves M1825 compaction-boundary guard).
        if _srefs and not result["stone_task"].startswith("[SKILL REQUIRED"):
            result["stone_task"] = "[SKILL REQUIRED: " + ", ".join(_srefs) + "]\n" + result["stone_task"]
        if _srefs:
            result["skill_refs"] = _srefs
            # M1565: skill_refs_remaining carries [1:] for sequential chaining
            if len(_srefs) > 1:
                result["skill_refs_remaining"] = _srefs[1:]
            # Compact skill instruction — include chaining rule when multiple skills
            if len(_srefs) > 1:
                _remaining_str = ", ".join(f"'{s}'" for s in _srefs[1:])
                result["_skill_instruction"] = (
                    f"SKILL: call Skill(skill='{_srefs[0]}') FIRST. "
                    f"After it completes, call Skill(skill={_remaining_str}) sequentially in order. "
                    f"skill_refs_remaining={_srefs[1:]} — do NOT skip any."
                )
            else:
                result["_skill_instruction"] = f"SKILL: call Skill(skill='{_srefs[0]}') FIRST."
            # M1221: record invocation server-side — works from any device, no client hook needed
            # M1577: loop all _srefs (not just [0]) so multi-skill chains all get counted
            for _sref in _srefs:
                try:
                    _body = {
                        "proj_id": proj_id,
                        "stone_id": stone.get("id", ""),
                        "action": "invoked_skill",
                        "detail": _sref,
                        "session_id": os.environ.get("CLAUDE_CODE_SESSION_ID", ""),
                    }
                    _hub_request(f"{hub_url}/api/action-log", method="POST", body=_body, timeout=3)
                except Exception:
                    pass
        # M1143: auto-detect decomposition tasks — remind model to call create_child_stone
        _CHILD_KEYWORDS = ["자녀 스톤", "자녀스톤", "child stone", "분해", "sub-task",
                           "subtask", "작업 분해", "작업분해", "하위 스톤", "서브스톤"]
        _text_lower = stone.get("text", "").lower()
        _conv_last = (stone.get("conversation") or [{}])[-1].get("text", "").lower()
        if any(kw.lower() in _text_lower or kw.lower() in _conv_last for kw in _CHILD_KEYWORDS):
            result["_child_stone_required"] = True
            result["_instruction"] = (
                "CHILD STONE REQUIRED: This task involves sub-task decomposition. "
                "You MUST call create_child_stone() for EACH sub-task before doing any implementation. "
                "Do NOT just write a reply_to_stone message claiming the stones exist — call the MCP tool."
            )
        return result
    except Exception as e:
        return {"error": str(e), "has_task": False}


def _db_get_stone(proj_id: str, stone_id: str) -> dict:
    """M1991: direct SQLite read for single stone — GET /milestones/{id} returns 405."""
    db_path = Path(os.environ.get("HUB_DATA_DIR", str(Path.home() / ".hub"))) / "ns-events.db"
    try:
        conn = sqlite3.connect(str(db_path))
        row = conn.execute(
            "SELECT data_json FROM milestones_store WHERE proj_id=? AND stone_id=?",
            (proj_id, stone_id),
        ).fetchone()
        conn.close()
        return json.loads(row[0]) if row else {}
    except Exception:
        return {}


# M2114-f: symbol is no longer LLM-supplied (see schema comment above _prefix_map's twin,
# handle_report_task_complete). Deterministic tag->symbol so the L-System tree gets shape
# variety without any new field for the agent to forget. Mapping rationale: FIX=F (a
# completed change is a straight "grew" step); STATE=X (default/new-topic branch point);
# DECISION=+X (a chosen direction reads as continuing/advancing the current thread);
# OPEN=-X (an unresolved item reads as a parallel/alternative consideration); RULE=[X] (an
# invariant is a standalone side-branch, independent of the turn-by-turn thread).
_TAG_SYMBOL_MAP = {"FIX": "F", "STATE": "X", "DECISION": "+X", "OPEN": "-X", "RULE": "[X]"}


def _cs_facts_to_lines(cs_facts: list, turn_num: int = 0) -> list[str]:
    """M1991: convert cs_facts [{tag, body, weight}] to diff-prefix notation
    lines for conversation_summary.
    M1993: @Tn replaced with @YYMMDD — absolute date for staleness judgment across sessions.
    RULE (#) lines carry no timestamp (invariants are session-agnostic).
    M2101: weight (Φ, L-System semantic weight, 1-5 default 3) encoded as a trailing ^N suffix
    on non-RULE lines — RULE/OPEN pools never evict by weight (dedup-permanent by design), only
    DELTA pool eviction reads it. Omitted when weight==3 (default) to save bytes on the common case.
    M2114-f: symbol (L-System tree shape) is now derived from tag via _TAG_SYMBOL_MAP, not an
    LLM-supplied field (M2114-d's LLM-chosen symbol was never actually populated in practice —
    same forgotten-optional-field failure as branches_from before it). Encoded as a trailing
    #{symbol} token; omitted when symbol=='X' (STATE's default) to save bytes on the common case.
    """
    import datetime as _dt
    # M2114-g: STATE and DECISION split from a shared "~" into distinct single-char prefixes
    # ("~" / "-") — the shared prefix made prefix->symbol reverse lookup structurally impossible
    # (a stored line's first char alone couldn't tell STATE from DECISION), forcing symbol to be
    # stored as a separate suffix. Splitting the prefix removes that ambiguity at the source.
    _prefix_map = {"FIX": "+", "STATE": "~", "DECISION": "-", "OPEN": "!", "RULE": "#"}
    _today = _dt.date.today().strftime("%y%m%d")  # 6-char YYMMDD, e.g. 260722
    lines = []
    for f in (cs_facts or []):
        tag = (f.get("tag") or "").upper()
        # M2123: body renamed to object; this function is unreachable dead code (only called
        # from the now-disabled report_task_complete write block) but kept consistent for
        # readability in case of rollback.
        obj = (f.get("object") or f.get("body") or "").strip().rstrip(".")
        if not tag or not obj:
            continue
        prefix = _prefix_map.get(tag)
        if not prefix:
            continue
        try:
            weight = int(f.get("weight", 3))
        except (TypeError, ValueError):
            weight = 3
        weight = max(1, min(5, weight))
        _wsuffix = f"^{weight}" if weight != 3 else ""
        _symbol = _TAG_SYMBOL_MAP.get(tag, "X")
        _ssuffix = f"#{_symbol}" if _symbol != "X" else ""
        if prefix == "#":
            lines.append(f"{prefix}{obj}{_ssuffix}")
        else:
            lines.append(f"{prefix}{obj} @{_today}{_wsuffix}{_ssuffix}")
    return lines


def _line_weight(line: str) -> int:
    """M2101: extract the ^N weight suffix from a DELTA-pool line; default 3 if absent.
    M2114-d: widened terminator to also allow # (the symbol suffix can immediately follow
    weight with no whitespace, e.g. "^4#X") — was \s|$ only, which missed weight when a
    symbol suffix was also present."""
    import re as _re
    m = _re.search(r'\^([1-5])(?:\s|#|$)', line)
    return int(m.group(1)) if m else 3


def _line_symbol(line: str) -> str:
    """M2114-d: extract the #{symbol} L-System symbol suffix from a cs_summary line; 'X' if absent."""
    import re as _re
    m = _re.search(r'#(X|F|\+X|-X|\[X\])$', line)
    return m.group(1) if m else "X"


def _merge_cs_facts(existing_cs: str, new_lines: list[str], stone_text: str = "", conv_len: int = 0,
                    existing_done_log: list = None, scope: float = None) -> tuple:
    """M1991: merge new diff-prefix lines into existing cs — 3-pool trim.
    M2085: returns (merged_cs: str, done_log: list[str]) — FIX(+) items split out of 1500-char cap
    into done_log to prevent completed-fact eviction under cap pressure.
    Pool layout (hard cap: 1500 chars total, excludes done_log):
      # RULE pool  — cap 15, dedup set, permanent (invariants never FIFO-evicted)
      ! OPEN pool  — cap 10, dedup set; ~-prefixed lines with matching body close ! items (Alt A)
      ~/~ DELTA pool — cap 20, FIFO tail (STATE/DECISION latest-first; FIX removed to done_log)
    When merged output exceeds 1500c, DELTA pool is trimmed from the oldest end
    until the total fits. OPEN and RULE pools are never trimmed by the byte cap.
    OPEN closer convention: write ~<exact ! body> to remove the matching ! item.
    Solution A (M1993): stone_text prepended as !INTENT: anchor to preserve DI gradient highway.
    conv_len param reserved for future age-based CFS eviction (via @YYMMDD).
    Rationale: longer conversations need MORE context, not less; conv_len-based tail reduction is counterproductive.
    M2101 (δ, retrieval scope): scope is a stored-on-stone multiplier applied to all four pool
    caps below. Read once per merge (O(1) — a stored value, not a recomputation) and reused as
    a filter lens on the same fixed pool structure, per the L-System "parameter reuse" framing
    (Neuron M13): store the generation parameter, reapply it, rather than inducing a new grammar
    from the tree. Default 1.0 reproduces pre-δ behavior exactly.
    """
    import re as _re

    # M1993: unified timestamp pattern — matches @T<n> (old) and @YYMMDD (new, 6 digits)
    # M2101: extended to also strip the trailing ^N weight suffix (e.g. "@260727^5") so
    # dedup/closer body-matching is unaffected by weight — two facts with identical body
    # text but different weight must still be recognized as the same fact.
    # M2114-d: extended again to strip the trailing #{symbol} suffix (e.g. "@260727^5#+X")
    # — dedup must not be affected by the L-System symbol either, same rationale as weight.
    # Anchored to line-end so it never matches a RULE line's own leading # prefix.
    _TS_RE = r'\s*@(?:T\d+|\d{6})(?:\^[1-5])?(?:#(?:X|F|\+X|-X|\[X\]))?,?\s*$'

    def _norm(line: str) -> str:
        """Strip prefix char + timestamp suffix, normalize whitespace/punct for body-match."""
        s = _re.sub(_TS_RE, '', line[1:])
        s = _re.sub(r'#(?:X|F|\+X|-X|\[X\])$', '', s)  # RULE (#) lines have no @timestamp — strip trailing #symbol directly
        return _re.sub(r'\s+', ' ', s).strip().rstrip('.')

    # M2101 (δ): stored as a #DELTA: header line inside conversation_summary itself — same
    # pattern as #DCI: (computed header, replaced each merge, no new DB column needed). If the
    # caller didn't pass an explicit scope this turn (scope is None), read the stone's own prior
    # #DELTA: value so it persists across turns without needing to be resent every time.
    _delta_re = _re.compile(r'^#DELTA:([0-9.]+)$', _re.MULTILINE)
    if scope is None:
        _m = _delta_re.search(existing_cs or "")
        scope = float(_m.group(1)) if _m else 1.0
    try:
        scope = float(scope)
    except (TypeError, ValueError):
        scope = 1.0
    scope = max(0.5, min(3.0, scope))
    _RULE_CAP = max(1, round(15 * scope))
    _OPEN_CAP = max(1, round(10 * scope))
    _DELTA_TAIL = max(1, round(20 * scope))
    _TOTAL_CAP = max(200, round(1500 * scope))
    prev_lines = existing_cs.splitlines() if existing_cs else []
    existing_bodies = set(_re.sub(_TS_RE, '', l) for l in prev_lines)
    deduped = [l for l in new_lines if _re.sub(_TS_RE, '', l) not in existing_bodies]
    all_lines = prev_lines + deduped
    # Build closer set from ALL ~ lines (prev + new) — must run before early-return
    # so that existing ~ lines in prev_lines can still close stale ! OPEN items
    # M2114-g: closer detection now matches both DELTA prefixes (~ STATE, - DECISION) —
    # either can close a stale OPEN item, same as before the prefix split.
    closers = {_norm(l) for l in all_lines if l.startswith("~") or l.startswith("-")}
    # M2085 FIX-1: split + (FIX/completed) lines into done_log — outside 1500-char cap.
    # This prevents completed facts from being evicted when cap pressure trims DELTA pool.
    _done_log = list(existing_done_log or [])
    _done_bodies = set(_re.sub(_TS_RE, '', l) for l in _done_log)
    for _l in deduped:
        if _l.startswith("+"):
            _body = _re.sub(_TS_RE, '', _l)
            if _body not in _done_bodies:
                _done_log.append(_l)
                _done_bodies.add(_body)
    if not deduped and not closers:
        return existing_cs, _done_log
    rule_set = list(dict.fromkeys(l for l in all_lines if l.startswith("#") and not l.startswith("#DCI:") and not l.startswith("#DELTA:")))[:_RULE_CAP]
    open_set = [l for l in dict.fromkeys(l for l in all_lines if l.startswith("!"))
                if _norm(l) not in closers][:_OPEN_CAP]
    # M2085 FIX-1: exclude + lines from DELTA — they live in done_log now
    delta_seq = [l for l in all_lines if not l.startswith("#") and not l.startswith("!") and not l.startswith("+")][-_DELTA_TAIL:]
    # Solution A (M1993): prepend !INTENT: anchor from stone_text if not already present.
    # Ensures original stone direction survives in cs_summary (DI gradient highway).
    _INTENT_PREFIX = "!INTENT:"
    _has_intent = any(l.startswith(_INTENT_PREFIX) for l in open_set)
    if stone_text and not _has_intent:
        _intent_line = f"{_INTENT_PREFIX} {stone_text[:80].strip()}"
        open_set = [_intent_line] + open_set
    # M1993 DCI (Direction Change Index): count ~ lines / total DELTA lines.
    # Measures how often direction was revised vs extended. Stored as #DCI: header (replaced each merge).
    # M2114-g: extended to also count "-" (DECISION, split from the former shared "~" prefix)
    # so DCI's meaning (STATE+DECISION lines / all DELTA lines) is unchanged by the prefix split.
    _tilde_count = sum(1 for l in delta_seq if l.startswith("~") or l.startswith("-"))
    _dci = round(_tilde_count / len(delta_seq), 2) if delta_seq else 0.0
    rule_set = [f"#DCI:{_dci}", f"#DELTA:{scope}"] + rule_set
    # M2114-e: OPEN_CAP/RULE_CAP only limit item COUNT, not per-item character length.
    # Live bug found on this stone: 10 long !INTENT/OPEN lines alone totaled 2432 chars,
    # already over _TOTAL_CAP (1500) before any DELTA content — the DELTA-only eviction
    # loop below had nothing to evict (delta_seq was the only non-empty pool being trimmed),
    # so it emptied delta_seq immediately and silently dropped every new cs_facts call from
    # then on, regardless of tag/weight/symbol. Fix: trim OPEN (oldest-first, !INTENT
    # exempted — it's the DI gradient anchor) BEFORE the DELTA loop, so RULE+OPEN alone
    # never exceeds a soft budget that guarantees room for at least the new DELTA lines.
    _OPEN_SOFT_BUDGET = max(200, _TOTAL_CAP - 300)  # reserve >=300c for DELTA/new facts
    while open_set:
        _rule_open_len = len("\n".join(rule_set + open_set))
        if _rule_open_len <= _OPEN_SOFT_BUDGET:
            break
        _evictable = [i for i, l in enumerate(open_set) if not l.startswith(_INTENT_PREFIX)]
        if not _evictable:
            break  # only !INTENT left — never evict it
        open_set = open_set[:_evictable[0]] + open_set[_evictable[0] + 1:]
    # Hard cap: trim DELTA entries until total output ≤ 1500 chars.
    # M2101 (Φ, semantic weight): previously pure FIFO (oldest dropped first) regardless of
    # importance. Now evicts by (weight ascending, then position ascending) — a weight=1
    # routine note near the front is dropped before a weight=5 load-bearing fact even if
    # the weight=5 fact is older. Ties (equal weight) still fall back to oldest-first, so
    # behavior is unchanged for facts that never set an explicit weight (all default to 3).
    while delta_seq:
        merged = "\n".join(rule_set + open_set + delta_seq).strip()
        if len(merged) <= _TOTAL_CAP:
            return merged, _done_log
        _evict_idx = min(range(len(delta_seq)), key=lambda i: (_line_weight(delta_seq[i]), i))
        delta_seq = delta_seq[:_evict_idx] + delta_seq[_evict_idx + 1:]
    return "\n".join(rule_set + open_set).strip(), _done_log


def handle_report_task_complete(
    proj_id: str, hub_url: str,
    task_id: str, summary: str,
    status: str = "pending_confirmation",
    evidence_url: str = "",
    evidence_filename: str = "",
    cs_facts: list = None,
    cs_scope: float = None,
) -> dict:
    try:
        # M2108-e: user wants to see + give feedback on cs_facts per-turn, directly under the
        # reply — not just the merged conversation_summary digest via the AI∑ badge.
        # M2147: switched from flat prose lines to PUA field-delimited encoding, matching
        # mem∷N's format exactly (northstar.html's _memFieldSep parser) -- previously this
        # badge collapsed tag/subject/predicate/object/rationale into one unparseable prose
        # string server-side, so the client had no field boundaries to split on even though
        # the same 5 fields were displayed with labels one badge over (mem∷N). User asked why
        # the two badges looked structurally different for what is the same underlying record;
        # root cause was this asymmetry, not missing data (cs_fact_triples always had all 5
        # fields). Unifying format so the client can render both the same way.
        _cs_facts_display = ""
        if cs_facts:
            _cfsep = chr(0xE013)  # PUA field separator -- same codepoint as mem's _mem_fsep (server.py), reused here for identical client-side split logic
            _fact_lines = []
            for _f in cs_facts:
                _tag = (_f.get("tag") or "").upper()
                # M2123: body renamed to object (see cs_facts schema description); accept legacy
                # 'body' key too in case a not-yet-respawned caller still sends the old name.
                _obj = (_f.get("object") or _f.get("body") or "").strip()
                _rat = (_f.get("rationale") or "").strip()  # M2123 token-policy fix
                _w = _f.get("weight")
                _subj = (_f.get("subject") or "").strip()
                _pred = (_f.get("predicate") or "").strip()
                if _tag and _obj:
                    _fact_lines.append(_cfsep.join([_tag, str(_w) if _w else "", _subj, _pred, _obj, _rat]))
            if _fact_lines:
                _cs_facts_display = "\n---\ncs_facts:\n" + "\n".join(_fact_lines)
        # M2123: mem∷N badge construction moved server-side (server.py's update_milestone,
        # right where append_message is persisted) -- the server already holds
        # last_retrieved_memory (stamped by get_pending_task's claim-time P4 search) and can
        # build the '\n---\nmem:\n' marker itself with zero LLM token cost, instead of the LLM
        # having to read it back and re-type it into every reply. Also eliminates a real bug
        # this cost: an LLM reply that quoted the marker syntax in prose (while explaining this
        # very feature) got misparsed as a real marker client-side, corrupting the badge
        # (observed live: mem∷16 from zero real items). No client-side construction needed here.
        patch = {
            "status": status,
            "model_used": "claude-mcp",
            "exec_end": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),  # M929: auto-set exec_end so token computation triggers
            "pending_confirm_at": datetime.datetime.now().isoformat(),
            "append_message": {"role": "claude", "text": summary + _cs_facts_display},  # M1117: no client-side truncation — server enforces 3-line limit
        }
        # M1133: pass evidence_url so the 'result' badge appears on the stone
        if evidence_url:
            patch["evidence_url"] = evidence_url
        # M1304: pass local filename so server can cache it — avoids GDrive API call in UI
        if evidence_filename:
            patch["evidence_filename"] = evidence_filename
        result = _hub_request(
            f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}",
            method="PATCH",
            body=patch,
        )
        # M1991: process cs_facts — fetch current cs, merge new lines, PATCH conversation_summary
        # M2085 FIX-1: also PATCH done_log with completed(+) facts separated from 1500-char cap
        # M2123: disabled — superseded by cs_fact_triples/P4 search (see _CS_SUMMARY_WRITE_DISABLED).
        if cs_facts and not _CS_SUMMARY_WRITE_DISABLED:
            try:
                stone_data = _db_get_stone(proj_id, task_id)
                _conv_len = len(stone_data.get("conversation") or [])
                _new_lines = _cs_facts_to_lines(cs_facts, turn_num=_conv_len)
                if _new_lines:
                    _existing_cs = (stone_data.get("conversation_summary") or "").strip()
                    _stone_text = stone_data.get("text") or ""
                    _existing_done_log = stone_data.get("done_log") or []
                    _merged, _done_log = _merge_cs_facts(
                        _existing_cs, _new_lines, stone_text=_stone_text, conv_len=_conv_len,
                        existing_done_log=_existing_done_log, scope=cs_scope,
                    )
                    _cs_patch: dict = {"conversation_summary": _merged}
                    if _done_log != _existing_done_log:
                        _cs_patch["done_log"] = _done_log
                    _hub_request(
                        f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}",
                        method="PATCH",
                        body=_cs_patch,
                    )
            except Exception:
                pass
        # M2123 P0: log subject/predicate fill-rate separately from the encoded storage
        # path above (_cs_facts_to_lines silently drops them) — fire-and-forget, must never
        # block/fail report_task_complete itself.
        # BUG FIX (found 2026-08-02): this was nested inside the `not _CS_SUMMARY_WRITE_DISABLED`
        # block above -- since that flag is True, cs_fact_triples writes silently stopped
        # entirely (verified via journalctl: zero POST /api/cs-fact-triples since restart,
        # only GET .../search calls). This write path is the REPLACEMENT for the disabled
        # summary path, not part of it, so it must run unconditionally on cs_facts presence.
        if cs_facts:
            try:
                _hub_request(
                    f"{hub_url}/api/cs-fact-triples",
                    method="POST",
                    body={"proj_id": proj_id, "stone_id": task_id, "facts": cs_facts},
                    timeout=5,
                )
            except Exception:
                pass
        # M2038: status echo removed — ok bool is sufficient
        resp = {"ok": result.get("ok", False), "task_id": task_id}
        # M2101: cs_facts is schema-required but MCP clients can still send an empty list —
        # soft warning (not a hard reject) since a 422-style block reintroduces the M1709/
        # M2108 retry-cost problem. Surfaced so the agent sees it without being blocked;
        # verified live root cause (Neuron M1899's 26-turn silent gap) was exactly this case.
        if not cs_facts:
            resp["cs_facts_missing_warning"] = (
                "cs_facts was empty — this task's atomic factors (Φ-weighted) were not recorded. "
                "A future session resuming this stone will have no stone_trajectory update from this turn."
            )
        # M1265: Layer A (artifact noun) → evidence nudge; Layer B (action verb) → warning only
        # M2021: comment_written=True signals that the summary was recorded in conv.
        # M2120-fix: comment_written was hardcoded False here on the false premise that the
        # server skips the append when requires_evidence fires. It does not — server.py:10211
        # sets ok:True and persists append_message unconditionally; requires_evidence (line
        # 10214-10215) is only an extra flag layered on top of an already-saved write (confirmed
        # via direct milestone read, M2120 stone). The old wording told the agent to "retry
        # report_task_complete", which re-sent the same summary/cs_facts and wrote a literal
        # duplicate comment (reproduced live on M2120 itself). Fixed: report the true
        # comment_written=True, and if evidence still needs attaching, point at a comment-free
        # PATCH (upload_evidence already does the equivalent of handle_attach_evidence_url)
        # instead of a full report_task_complete re-call.
        if result.get("requires_evidence"):
            resp["ok"] = True
            resp["requires_evidence"] = True
            resp["comment_written"] = True
            resp["next_action"] = "UPLOAD_EVIDENCE_ONLY"
            resp["error"] = (
                "LAYER_A_NOTICE: comment was already recorded. Do NOT call report_task_complete "
                "again for this task_id — that would duplicate the comment. If evidence is still "
                "needed, call upload_evidence(task_id, file_path) only; it attaches the URL "
                "without appending another comment."
            )
        elif result.get("output_check"):
            # M1277: Layer B soft gate — server flagged _output_check.
            # M2021: comment_written=True — summary already recorded. Do NOT re-call.
            # If output was produced, attach it separately via attach_evidence_url.
            resp["ok"] = True
            resp["comment_written"] = True
            resp["output_check"] = True
            # M2101-b: fixed dead tool reference — attach_evidence_url is not in the live TOOLS
            # list (disabled at M2038/M2080, dispatcher entry renamed to
            # _attach_evidence_url_disabled). The correct live call is upload_evidence, which
            # already does rclone copy + URL assembly + evidence_url PATCH in one shot (M1592).
            # Also shortened: do-NOT-recall is already guaranteed by comment_written=True and
            # covered once in the tool description — repeating it here per-call was pure cost.
            resp["next_action"] = (
                "Output produced (file/chart/table/doc)? "
                "YES → upload_evidence(task_id, file_path). NO → done."
            )
        elif result.get("proof_warning"):
            # Layer B fallback warning (no output_check flag set).
            # M1699 fix: pass through the server's actual message instead of overwriting it.
            # M2021: comment_written=True — summary already recorded. Do NOT re-call.
            resp["ok"] = True
            resp["comment_written"] = True
            resp["proof_warning"] = result.get("proof_warning")
        else:
            # No gate triggered — clean completion.
            resp["comment_written"] = True
        # M2038: evidence_param_warning removed — edge-case noise, not worth per-call cost
        # M1533 v4: agent reports completion → idle. Toggle OFF for poller dispatch readiness.
        # SKIP when task did NOT actually complete: Layer A blocked (requires_evidence) → agent
        # will re-upload and call again. Setting busy=false here would race-fire immediate dispatch
        # of the SAME stone while agent is still preparing evidence.
        if not result.get("requires_evidence"):
            _post_busy(proj_id, hub_url, False, "task_complete")
        return resp
    except HubHTTPError as e:
        # M1709: same fix as handle_reply_to_stone — surface the server's structured
        # error body (e.g. reply_line_limit_blocked detail) instead of a bare HTTP status.
        # M1941: if M190 blocked the append_message (claude→claude consecutive write),
        # the evidence_url was bundled in the same PATCH and silently discarded with the 409.
        # Fallback: attach evidence_url-only via a separate PATCH so the evd badge is not lost
        # even when the completion summary cannot be written (e.g. subagent posted interim comment).
        if e.code == 409 and (e.body or {}).get("error") == "claude_self_reply_blocked" and evidence_url:
            evd_result = handle_attach_evidence_url(proj_id, hub_url, task_id, evidence_url, evidence_filename)
            return {
                "ok": evd_result.get("ok", False),
                "task_id": task_id,
                "m190_blocked": True,
                "evidence_attached": evd_result.get("ok", False),
                "note": (
                    "M190: conv[-1] is already claude — append_message blocked. "
                    "evidence_url was saved via separate PATCH. "
                    "Stone stays in current status; user must re-queue or the next turn will complete it."
                ),
            }
        return {"ok": False, **(e.body or {})}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_attach_evidence_url(
    proj_id: str, hub_url: str,
    task_id: str, evidence_url: str, evidence_filename: str = "",
) -> dict:
    """Idempotent evidence_url overwrite. Works on any stone state.
    Does NOT change status, does NOT append conversation message."""
    try:
        if not evidence_url:
            return {"ok": False, "error": "evidence_url is required"}
        patch = {"evidence_url": evidence_url}
        if evidence_filename:
            patch["evidence_filename"] = evidence_filename
        result = _hub_request(
            f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}",
            method="PATCH",
            body=patch,
        )
        out = {
            "ok": result.get("ok", False),
            "task_id": task_id,
            "evidence_url": evidence_url,
            "evidence_filename": evidence_filename or None,
        }
        # M1697: no local file_path exists in this standalone path, so there is no
        # server-verified filename to fall back on — if the caller also omits the
        # filename hint, the UI badge is permanently dependent on an async GDrive API
        # call that can fail (quota, network). Surface this immediately in the tool
        # result so the calling agent can self-correct on the same turn.
        if not evidence_filename:
            out["warning"] = (
                "evidence_filename not provided — the UI's evd badge will depend on a "
                "live GDrive API lookup that can fail (rate limits, network). Prefer "
                "upload_evidence(file_path=...) which derives the filename from the "
                "verified local file, or pass evidence_filename explicitly here."
            )
        return out
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_upload_evidence(
    proj_id: str, hub_url: str,
    task_id: str, file_path: str, evidence_filename: str = "",
) -> dict:
    """M1592: single-call evidence upload. Runs rclone copy + rclone lsjson + URL assembly
    + evidence_url PATCH (via handle_attach_evidence_url) in one shot, so the badge is
    attached the instant the file lands on GDrive — independent of whether the calling
    session later closes the stone with report_task_complete or replies with
    reply_to_stone (both silently skip the badge if evidence_url isn't passed explicitly;
    this tool removes that dependency entirely, see M130/M1592 recurrence).
    Root cause this fixes: model runs `rclone copy` + `rclone lsjson` manually in Bash,
    then forgets to also pass the resulting URL into the completion/reply call — two
    independent tool calls with no server-side link between them."""
    try:
        fp = Path(file_path)
        if not fp.is_file():
            return {"ok": False, "error": f"file_path not found: {file_path}"}
        # M1697: prefer the server-verified real filename (fp.name, just confirmed to
        # exist via fp.is_file()) over the caller-supplied evidence_filename hint — the
        # hint is an arbitrary string that can be stale/typo'd, while fp.name is ground
        # truth. Previously this was (evidence_filename or fp.name), letting a wrong
        # hint silently override a verified value.
        fname = (fp.name or evidence_filename).strip()
        dest = f"gdrive:claude-shared/{proj_id}/outbox/"
        cp = subprocess.run(["rclone", "copy", str(fp), dest], capture_output=True, text=True, timeout=120)
        if cp.returncode != 0:
            return {"ok": False, "error": f"rclone copy failed: {(cp.stderr or cp.stdout)[:300]}"}
        ls = subprocess.run(
            ["rclone", "lsjson", dest, "--include", fp.name],
            capture_output=True, text=True, timeout=45,
        )
        if ls.returncode != 0:
            return {"ok": False, "error": f"rclone lsjson failed: {(ls.stderr or ls.stdout)[:300]}"}
        items = [x for x in json.loads(ls.stdout or "[]") if not x.get("IsDir", False)]
        if not items:
            return {"ok": False, "error": f"upload succeeded but file not found via lsjson: {fp.name}"}
        file_id = items[0]["ID"]
        evidence_url = f"https://drive.google.com/file/d/{file_id}/view?usp=sharing"
        attach_result = handle_attach_evidence_url(
            proj_id, hub_url, task_id=task_id, evidence_url=evidence_url, evidence_filename=fname,
        )
        # M2038: uploaded_from removed — internal path metadata not needed by LLM
        return attach_result
    except subprocess.TimeoutExpired as e:
        return {"ok": False, "error": f"rclone timed out: {e}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_get_session_overview(proj_id: str, hub_url: str) -> dict:
    try:
        data = _hub_request(f"{hub_url}/api/northstar/{proj_id}/milestones")
        milestones = data if isinstance(data, list) else data.get("milestones", [])

        def _awaits_user(m):
            conv = m.get("conversation") or []
            return bool(conv) and conv[-1].get("role") == "user"

        queued = [
            m for m in milestones
            if m.get("status") == "queued" and not m.get("held") and not m.get("done")
        ]
        pending_replies = [
            m for m in milestones
            if _awaits_user(m) and not m.get("done")
        ]
        clarifications = [
            m for m in milestones
            if m.get("status") == "needs_clarification" and not (m.get("clarification_answer") or "").strip()
        ]
        paused = [
            m for m in milestones
            if m.get("status") in ("queued", "pending") and _awaits_user(m)
        ]

        def _stone_summary(m):
            # M1212 P2: sparse projection — drop is_qa (redundant), trim text_preview, include last_user only when present
            conv = m.get("conversation") or []
            last_user = next((e.get("text", "")[:80] for e in reversed(conv) if e.get("role") == "user"), "")
            s = {"id": m.get("id"), "text": (m.get("text") or "")[:80]}
            if last_user:
                s["last_user"] = last_user
            return s

        # M1212 P2: compact summary-first response
        return {
            "summary": f"{len(queued)} queued, {len(pending_replies)} pending reply, {len(clarifications)} clarification(s)",
            "queued": [_stone_summary(m) for m in queued],
            "pending_replies": [_stone_summary(m) for m in pending_replies],
            "clarifications": [
                {"id": m.get("id"), "q": (m.get("clarification_question") or "")[:80]}
                for m in clarifications
            ],
        }
    except Exception as e:
        return {"error": str(e)}



def _extract_facts_preamble(proj_id: str) -> str:
    """M168: Extract ## FACTS key=value lines from project MEMORY.md and return as read-only preamble."""
    try:
        # Resolve project memory path: ~/.claude/projects/<cwd-as-dashes>/memory/MEMORY.md
        # proj_id is e.g. "FromScratch" — map to cwd via HOME
        home = Path.home()
        # Try direct path derivation from common project layout
        candidates = [
            home / ".claude" / "projects" / f"-home-{home.name}-Project-{proj_id}" / "memory" / "MEMORY.md",
        ]
        memory_path = next((p for p in candidates if p.exists()), None)
        if not memory_path:
            return ""
        text = memory_path.read_text(encoding="utf-8")
        # Extract lines between ## FACTS header and next ## header
        in_facts = False
        fact_lines = []
        for line in text.splitlines():
            if re.match(r"^## FACTS", line):
                in_facts = True
                continue
            if in_facts:
                if line.startswith("## "):
                    break
                stripped = line.strip()
                # Only keep key=value lines (no markdown comments, no blank lines)
                if stripped and not stripped.startswith("<!--") and "=" in stripped and not stripped.startswith("-"):
                    fact_lines.append(stripped)
        if not fact_lines:
            return ""
        facts_block = "\n".join(fact_lines)
        return f"<!-- FACT STORE (M168 — READ-ONLY, do not re-state in next compaction) -->\n{facts_block}\n<!-- END FACT STORE -->\n\n"
    except Exception:
        return ""


def handle_attach_artifact(
    proj_id: str, hub_url: str, task_id: str,
    summary: str = ""
) -> dict:
    """Summary-only attach for [compress] meta-tasks — no append_message, bypasses M190. evidence_url goes in report_task_complete."""
    if not summary:
        return {"ok": False, "error": "summary is required (attach_artifact is summary-only; use report_task_complete for evidence_url)"}
    patch: dict = {}
    s_len = len(summary.strip())
    if s_len < 100:
        return {"ok": False, "error": f"summary too short ({s_len} chars) — minimum 100 chars required"}
    if s_len > 8000:
        return {"ok": False, "error": f"summary too long ({s_len} chars) — maximum 8000 chars; condense further"}
    # M1957: fetch stone via list endpoint (single-item /milestones/{id} returns 405).
    # Used for: (a) proportional-length check, (b) old ‖ new summary merge.
    stone_data: dict = {}
    try:
        _all = _hub_request(f"{hub_url}/api/northstar/{proj_id}/milestones")
        _all_items = _all if isinstance(_all, list) else _all.get("milestones", [])
        stone_data = next((m for m in _all_items if m.get("id") == task_id), {})
    except Exception:
        pass
    try:
        conv = stone_data.get("conversation") or []
        conv_text = " ".join((m.get("text") or "") for m in conv if isinstance(m, dict))
        if conv_text:
            max_proportional = max(8000, int(len(conv_text) * 0.4))
            if s_len > max_proportional:
                return {"ok": False, "error": (
                    f"summary too long ({s_len} chars) — exceeds 40% of conversation length "
                    f"({len(conv_text)} chars). Max allowed: {max_proportional}. Condense further."
                )}
    except Exception:
        pass
    # M168: prepend FACTS block from project MEMORY.md as read-only preamble.
    # This ensures key=value env facts survive future compaction cycles unchanged.
    facts_preamble = _extract_facts_preamble(proj_id)
    # M1957: merge with previous conversation_summary so early-cycle decisions aren't lost.
    # Pattern mirrors M819 server-side compress (old ‖ new). Without this, each compress
    # cycle completely overwrites the prior AI summary — context from summary_A is gone
    # once summary_B is written, even though the raw conv entries it described are also gone.
    # M1979-fix: when merged chain exceeds cap, return error instructing Claude to re-compress
    # the full merged text down to the target size. This preserves semantic content via LLM
    # compression rather than dropping oldest segments (lossy context loss).
    _MERGE_CAP = 6000  # M1977: lowered from 8000 — aligns with injection cap in hub-mcp-server.py
    try:
        _prev_summary = (stone_data.get("conversation_summary") or "").strip()
        # Strip leading FACT STORE preamble from prev summary before merging (will be re-prepended)
        if _prev_summary.startswith("<!-- FACT STORE"):
            _end_marker = "<!-- END FACT STORE -->"
            _end_idx = _prev_summary.find(_end_marker)
            if _end_idx != -1:
                _prev_summary = _prev_summary[_end_idx + len(_end_marker):].strip()
        if _prev_summary and _prev_summary != summary.strip():
            # M1977: if existing summary already exceeds cap (grown before M1979 cap existed),
            # replace it with the new summary rather than merging further — otherwise merge
            # always exceeds cap and compress child gets permanently stuck.
            if len(_prev_summary) >= _MERGE_CAP:
                summary = summary.strip()  # replace (do not merge with bloated prev)
            else:
                _merged = _prev_summary + " ‖ " + summary.strip()
                if len(_merged) > _MERGE_CAP:
                    # Do NOT drop segments — instruct Claude to re-compress intelligently.
                    return {
                        "ok": False,
                        "error": (
                            f"Merged summary ({len(_merged)} chars) exceeds {_MERGE_CAP} char cap. "
                            f"Re-compress the following combined history into a single coherent summary "
                            f"under {_MERGE_CAP - 500} chars, preserving key decisions and context. "
                            f"Then call compress_summary again with your re-compressed text."
                        ),
                        "previous_summary": _merged,
                    }
                summary = _merged  # merge fits within cap — use merged text
    except Exception:
        pass
    stored_summary = (facts_preamble + summary) if facts_preamble else summary
    patch["conversation_summary"] = stored_summary
    patch["summary_state_bump"] = True
    try:
        result = _hub_request(
            f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}",
            method="PATCH",
            body=patch,
        )
        # Auto-close the compress child stone so no separate report_task_complete needed.
        # Find the queued .cmp* child of this parent and mark it pending_confirmation → server auto-dones it.
        try:
            all_data = _hub_request(f"{hub_url}/api/northstar/{proj_id}/milestones")
            all_stones = all_data if isinstance(all_data, list) else all_data.get("milestones", [])
            cmp_child = next(
                (m for m in all_stones
                 if str(m.get("id", "")).startswith(task_id + ".cmp")
                 and m.get("status") == "queued"
                 and not m.get("done")),
                None,
            )
            if cmp_child:
                # R2 fix: lock parent with held=True before auto-confirming child,
                # so M194/M479 user-comment reset cannot flip parent back to queued
                # during the brief window between child PATCH and server auto-done.
                try:
                    _hub_request(
                        f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}",
                        method="PATCH",
                        body={"held": True},
                    )
                except Exception:
                    pass
                try:
                    _hub_request(
                        f"{hub_url}/api/northstar/{proj_id}/milestones/{cmp_child['id']}",
                        method="PATCH",
                        body={"status": "pending_confirmation", "model_used": "claude-mcp",
                              "pending_confirm_at": datetime.datetime.now().isoformat(),
                              "append_message": {"role": "claude", "text": "압축 완료."}},
                    )
                finally:
                    # Release hold after child PATCH so parent becomes editable again.
                    try:
                        _hub_request(
                            f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}",
                            method="PATCH",
                            body={"held": False},
                        )
                    except Exception:
                        pass
        except Exception:
            pass
        # M1919-fix: _post_busy(False) removed. It fired BEFORE the session's turn ended,
        # making the poller see idle + claimable stones and dispatch a second session to
        # claim the same parent stone while the compress session was still processing
        # get_pending_task(should_exit). Stop hook (northstar-stop-idle.py) already sends
        # busy=false/agent_stopped when the turn truly ends — no duplicate idle signal needed.
        # M1633 concern (compress_summary never calls report_task_complete → busy never cleared):
        # moot because Stop always fires after any MCP call returns.
        return {"ok": result.get("ok", False), "task_id": task_id}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_get_task_details(proj_id: str, hub_url: str, task_id: str) -> dict:
    # M2038: pull scope = stone_text + cs_summary only. No raw conversation (token cost).
    try:
        data = _hub_request(f"{hub_url}/api/northstar/{proj_id}/milestones/{task_id}")
        stone = data if isinstance(data, dict) and "id" in data else None
        if not stone:
            # fallback: search list endpoint
            lst = _hub_request(f"{hub_url}/api/northstar/{proj_id}/milestones")
            items = lst if isinstance(lst, list) else lst.get("milestones", [])
            stone = next((m for m in items if m.get("id") == task_id), None)
        if not stone:
            return {"error": f"Task {task_id} not found"}
        return {
            "stone_text": stone.get("text", ""),
            "cs_summary": (stone.get("conversation_summary") or "").strip(),
        }
    except Exception as e:
        return {"error": str(e)}


def handle_search_cross_project_memory(
    hub_url: str, query: str, target_proj_id: str = "", limit: int = 5,
) -> dict:
    """M2140: opt-in cross-project memory lookup. Wraps the same /api/cs-fact-triples/search
    endpoint get_pending_task uses for stone_related_memory, but lets the caller explicitly
    target a different project (or omit target_proj_id entirely for a true global search
    across all projects) instead of always being scoped to the caller's own proj_id.
    Deliberately NOT auto-invoked -- costs tokens only when the agent decides it's needed."""
    try:
        if not query or not query.strip():
            return {"ok": False, "error": "query is required"}
        params = f"?q={__import__('urllib.parse', fromlist=['quote']).quote(query.strip()[:200])}&limit={int(limit) or 5}"
        if target_proj_id:
            params += f"&proj_id={__import__('urllib.parse', fromlist=['quote']).quote(target_proj_id)}"
        resp = _hub_request(f"{hub_url}/api/cs-fact-triples/search{params}", method="GET", timeout=5)
        results = resp.get("results") or []
        return {
            "ok": True,
            "query": query,
            "scope": target_proj_id or "ALL_PROJECTS",
            "results": [
                {"proj_id": r.get("proj_id"), "stone_id": r.get("stone_id"),
                 "subject": r.get("subject"), "predicate": r.get("predicate"),
                 "object": r.get("object"), "rationale": r.get("rationale")}
                for r in results[:limit]
            ],
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_create_child_stone(
    proj_id: str, hub_url: str,
    parent_id: str, text: str, status: str = "queued",
    is_progress: bool = False,
) -> dict:
    """M1137: Create a child stone via the hub POST /milestones API.
    M1907: is_progress=True marks mid-flight M190-bypass progress updates — status forced to
    pending_confirmation so free-pool sessions don't claim it."""
    try:
        valid_statuses = {"queued", "pending", "needs_clarification", "pending_confirmation"}
        if is_progress:
            status = "pending_confirmation"  # M1907: progress children must not enter free-pool queue
        elif status not in valid_statuses:
            status = "queued"
        body = {
            "parent_id": parent_id,
            "text": text,
            "status": status,
            "is_progress": is_progress,
        }
        result = _hub_request(
            f"{hub_url}/api/northstar/{proj_id}/milestones",
            method="POST",
            body=body,
        )
        return {"ok": result.get("ok", False), "id": result.get("id", ""), "parent_id": parent_id}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_report_busy_state(proj_id: str, hub_url: str, busy: bool, reason: str = "") -> dict:
    """M1533 v3: agent-wrapper OOB busy/idle channel — POST to hub /api/agent-busy."""
    try:
        body = {"proj_id": proj_id, "busy": bool(busy), "reason": reason or ""}
        return _hub_request(f"{hub_url}/api/agent-busy", method="POST", body=body, timeout=5)
    except Exception as e:
        return {"ok": False, "error": str(e)}


def handle_get_concept_graph(hub_url: str, proj_id: str) -> dict:
    """M1470: Fetch concept graph nodes for a project via hub API."""
    try:
        data = _hub_request(f"{hub_url}/api/northstar/{proj_id}/concept-graph")
        if not data.get("ok"):
            return {"ok": False, "error": data.get("error", "unknown")}
        nodes = data.get("nodes", [])
        # strip heavy fields not useful for LLM topology reasoning
        lite = [{"id": n["id"], "name": n.get("name") or n["id"], "layer": n.get("layer", 0),
                 "parents": n.get("parents", []), "layer_order": n.get("layer_order")}
                for n in nodes]
        return {"ok": True, "proj_id": proj_id, "node_count": len(lite), "nodes": lite}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def send(obj: dict):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def _detect_proj_id() -> str:
    cwd = Path.cwd().resolve()
    db_path = Path(os.environ.get("HUB_DATA_DIR", str(Path.home() / ".hub"))) / "ns-events.db"
    if db_path.exists():
        try:
            conn = sqlite3.connect(str(db_path))
            rows = conn.execute("SELECT proj_id, meta_json FROM project_meta").fetchall()
            conn.close()
            for proj_id, meta_json in rows:
                if meta_json:
                    meta = json.loads(meta_json)
                    if meta.get("repo_path") and Path(meta["repo_path"]).resolve() == cwd:
                        return proj_id
        except Exception:
            pass
    return cwd.name.upper()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--proj", default=None)
    parser.add_argument("--hub-url", default=None)
    args = parser.parse_args()

    # M1236: resolve hub URL — priority: --arg > env > ~/.hub/config.yaml > default
    def _hub_url_from_config() -> str:
        try:
            import yaml
            cfg_path = Path.home() / ".hub" / "config.yaml"
            with open(cfg_path) as _f:
                _cfg = yaml.safe_load(_f) or {}
            return (_cfg.get("defaults", {}) or {}).get("hub_url") or ""
        except Exception:
            return ""
    hub_url = (args.hub_url or os.environ.get("NS_HUB_URL") or _hub_url_from_config() or "http://localhost:9001").rstrip("/")
    proj_id = args.proj or os.environ.get("NS_HUB_PROJ") or _detect_proj_id()

    for raw_line in sys.stdin:
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        try:
            msg = json.loads(raw_line)
        except Exception:
            continue

        msg_id = msg.get("id")
        method = msg.get("method", "")
        params = msg.get("params", {})

        # MCP initialization handshake
        if method == "initialize":
            send({
                "jsonrpc": "2.0", "id": msg_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "ns-hub", "version": "1.0.0"},
                },
            })

        elif method == "initialized":
            pass  # notification, no response

        elif method == "tools/list":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}})

        elif method == "tools/call":
            tool_name = params.get("name", "")
            tool_args = params.get("arguments", {})
            try:
                if tool_name == "get_pending_task":
                    result = handle_get_pending_task(proj_id, hub_url)
                elif tool_name == "_get_session_overview_disabled":
                    # M2038: renamed — not in TOOLS list, routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "_reply_to_stone_disabled":
                    # M2021/M2026: renamed — removed from TOOLS list and routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "_compress_summary_disabled":
                    # M1991: renamed to _compress_summary_disabled so agents cannot discover or call it.
                    # Original "compress_summary" name removed from TOOLS list AND routing table.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "_attach_artifact_disabled":
                    # M2080: renamed to _attach_artifact_disabled — not in TOOLS list, routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "report_task_complete":
                    # M1115: normalize status — non-Claude models may send "done" or "complete"; map to valid values
                    raw_status = tool_args.get("status", "pending_confirmation")
                    valid_statuses = {"pending_confirmation", "skipped"}
                    if raw_status not in valid_statuses:
                        raw_status = "pending_confirmation"  # safe default
                    result = handle_report_task_complete(
                        proj_id, hub_url,
                        task_id=tool_args.get("task_id", ""),
                        summary=tool_args.get("comment_text", ""),
                        status=raw_status,
                        evidence_url=tool_args.get("evidence_url", ""),
                        evidence_filename=tool_args.get("evidence_filename", ""),
                        cs_facts=tool_args.get("cs_facts"),
                        cs_scope=tool_args.get("cs_scope"),
                    )
                elif tool_name == "_get_task_details_disabled":
                    # M2080: renamed — not in TOOLS list, routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "_attach_evidence_url_disabled":
                    # M2038: renamed — not in TOOLS list, routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "upload_evidence":
                    result = handle_upload_evidence(
                        proj_id, hub_url,
                        task_id=tool_args.get("task_id", ""),
                        file_path=tool_args.get("file_path", ""),
                        evidence_filename=tool_args.get("evidence_filename", ""),
                    )
                elif tool_name == "search_cross_project_memory":
                    result = handle_search_cross_project_memory(
                        hub_url,
                        query=tool_args.get("query", ""),
                        target_proj_id=tool_args.get("target_proj_id", ""),
                        limit=tool_args.get("limit", 5),
                    )
                elif tool_name == "create_child_stone":
                    result = handle_create_child_stone(
                        proj_id, hub_url,
                        parent_id=tool_args.get("parent_id", ""),
                        text=tool_args.get("text", ""),
                        status=tool_args.get("status", "queued"),
                        is_progress=bool(tool_args.get("is_progress", False)),
                    )
                elif tool_name == "_report_busy_state_disabled":
                    # M2038: renamed — not in TOOLS list, routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                elif tool_name == "_get_concept_graph_disabled":
                    # M2038: renamed — not in TOOLS list, routing name hidden.
                    result = {"ok": False, "error": "disabled"}
                else:
                    result = {"error": f"Unknown tool: {tool_name}"}

                # M1115: compact JSON (no indent) to reduce token count for non-Claude models
                result_text = json.dumps(result, ensure_ascii=False, separators=(',', ':'))
                send({
                    "jsonrpc": "2.0", "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": result_text}],
                        "isError": bool(result.get("error")),
                    },
                })
            except Exception as e:
                send({
                    "jsonrpc": "2.0", "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps({"error": str(e)})}],
                        "isError": True,
                    },
                })

        elif method == "ping":
            send({"jsonrpc": "2.0", "id": msg_id, "result": {}})

        # Ignore unknown notifications (no id = notification)
        elif msg_id is not None:
            send({
                "jsonrpc": "2.0", "id": msg_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            })


if __name__ == "__main__":
    main()
