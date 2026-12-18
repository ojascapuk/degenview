---
name: cost-aware-local-work
description: Reduce model usage for work in the DegenView repository through deterministic local tools, bounded context, economical model routing where available, and factual end-of-task model-use reporting. Apply to every task in this repository through AGENTS.md.
---

# Cost-aware local work

Minimise total work and cost while completing the user's task correctly. A single
model using local tools is often more economical than several agents. This skill
is project-local guidance, not a mechanism for changing the current model or its
billing. Follow the live tools, permissions and higher-priority instructions.

## Use local tools first

- Inspect the relevant repository instructions, file inventory and package scripts
  before making assumptions. Use `rg --files` to find files and `rg -n` to locate
  relevant symbols; read bounded sections instead of entire directories.
- Use shell commands and short deterministic scripts for inventories, counts,
  extraction, filtering, transformations, validation and calculations. Do not ask
  another model to perform work a reliable local tool can finish directly.
- Reuse installed dependencies, existing scripts, cached artifacts and known
  findings when still valid. Inspect screenshots/gallery renders when layout or
  visual verification matters.
- Batch independent reads/checks when supported. Keep dependent steps, mutations
  and approvals sequential. Limit tool output to relevant results and failure
  details; do not dump books, build assets, lockfiles or dependency trees.
- Use local evidence when sufficient. Browse for required verification, current
  facts, uncertain specialist claims, explicit research requests, or missing
  authoritative evidence. Local-first does not mean avoiding necessary research.
- For UI work, inspect source locally and use the supported browser tools for live
  verification. If browser access is unavailable, report that limitation; a build,
  HTTP response or server-rendered markup is not a live browser check.

## Route work by difficulty and total cost

Inspect the available model identifiers and descriptions in the current session.
Use documented capabilities and any exposed price information; do not infer exact
prices from model names, speed, generation numbers or service-tier labels. Avoid
external pricing lookups unless needed for a requested cost estimate or routing
decision. There is no fixed model-name list in this skill because availability
changes.

| Work | Preferred approach |
| --- | --- |
| Search, file reads, extraction, formatting, calculations, builds | Local tools; no additional model invocation |
| Bounded classification, a simple independent edit, concise summarisation of a small source | An available economy model, only if delegation saves total work |
| Multi-file implementation, ordinary debugging, integration | The current capable model or an available standard coding model |
| Difficult architecture, ambiguous failures, subtle correctness or specialist review | A more capable model when the complexity warrants it |

- Do small tasks directly when a handoff would cost more than it saves. Use the
  lowest reasoning effort adequate for the actual task where that control exists.
- For worthwhile independent subtasks, use model-specific delegation only when
  the session permits it. Give the agent a concrete output, narrow file ownership,
  relevant excerpts and explicit checks. Avoid full-history forks when a bounded
  brief suffices. Do not launch duplicate agents for the same work by default.
- Inspect the result and apply targeted validation before integration. Escalate
  on concrete evidence of insufficient capability or unresolved complexity; pass
  the findings and failed checks forward rather than restarting the investigation.
- Do not keep retrying a cheaper model blindly. Equally, do not pay for premium
  review of a trivial change. Optimise the sum of input/output, handoff, retries,
  review and user waiting time, rather than a model's nominal tier alone.
- Do not invoke a separately billed API, install a model provider, or modify
  account/global configuration merely to manufacture a cheaper route. If the
  current model cannot be switched and delegation is unavailable, use the current
  model efficiently and say what was actually used.

## Validate proportionately and stop when done

Use the narrowest checks that establish correctness, then run checks required by
the repository or affected behaviour. Here, `cargo check` gives fast compiler
feedback, `CARGO_INCREMENTAL=1 cargo test -p <crate> --lib <filter>` runs targeted
unit tests, and `cargo test`, `cargo clippy --workspace --all-targets`, or
`cargo deny check` cover broader workspace, lint and dependency validation. Run
them when relevant to code or dependency changes, not for prose-only edits.
Do not add tests that merely repeat an implementation or rerun passing checks
without a changed input, failure or unresolved concern. Stop after delivering the
requested result and reporting material limitations.

## Report the actual model mix

Maintain a small in-context record for the current task: the parent model identity
if exposed, each actually invoked subagent model, its role, and reported usage if
available. An available model, a planned call or a rejected invocation is not a
model used. Local tools are tools, not additional models.

End each final response with one concise line, expanded only when useful:

`Models used: current session model (exact ID unavailable); no subagents.`

When identifiers are exposed, name the actual identifiers and their roles instead.
Distinguish a requested routing label from a verified runtime identity if only the
former is available. Report tokens or money only when actual telemetry exposes
them; otherwise omit them or state that cost was not measured. Do not invent
percentages, savings, tier splits or historical model names. Default to the current
task's mix. If asked for a whole-conversation total, use available records and mark
any gaps explicitly.

Read this skill at the start of a repository task if it is not already in active
context. Apply it without asking for repeat approval. Briefly announce first use
in a conversation when required by the host; avoid repeated ceremony thereafter.
