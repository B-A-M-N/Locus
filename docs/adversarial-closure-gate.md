# Adversarial Closure Gate — Design

Portable design for Jeverb mission closure. No Jeverb code lives in this
repo (`src/mission/*` does not exist here); this doc records the agreed
controller so it can be implemented in the Jeverb checkout.

## Roles (different hypotheses, not the same question twice)

- **Jev A (affirmative):** Does the verified evidence establish that the
  requested objective is actually fulfilled?
  Output: `COMPLETE | INCOMPLETE | UNKNOWN`.
- **Jev B (adversarial):** Is there a material omission, contradiction,
  unsupported claim, or unresolved requirement? Jev B is not told to
  disagree; it hunts typed failure categories with bounded evidence.
  Output: `SUPPORTED_GAP | NO_GAP_FOUND | UNKNOWN`.
- **Independent verification (Veyrict):** supplies test/verifier evidence.
  Two Jev calls are not independent verification even when adversarial —
  shared model biases can misread the same evidence. Veyrict evidence plus
  the two complementary semantic judgments gives three protections:
  deterministic correctness/provenance, affirmative completeness, and
  adversarial omission/contradiction examination.

## Agreement rule

Both Jevs agreeing is **necessary but not sufficient** for completion.
Deterministic gates (criteria, test receipts, revision matching, pending
effects, independent verification) are the actual acceptance prerequisite.
Disagreement never means continue indefinitely.

## Decision table

| Jev A      | Jev B                     | Result                                              |
| ---------- | ------------------------- | --------------------------------------------------- |
| Complete   | No material gap found     | Eligible for completion, if deterministic gates pass |
| Complete   | Supported material gap    | Reject; repair or reconcile                         |
| Incomplete | No material gap found     | Investigate missing requirements or inconsistent judgments |
| Incomplete | Supported material gap    | Repair identified deficiency                        |
| Any        | Unknown                   | Gather evidence or report uncertainty               |
| Any        | Any, no actionable work left | `BLOCKED` / `INSUFFICIENT_EVIDENCE`              |

## Progress-bounded controller

Continue work only with a specific unresolved issue the agent can address.
Each iteration must produce new relevant evidence or materially change
state. A challenge naming missing crash-recovery evidence yields one
bounded crash-recovery task — not "keep working" followed by re-asking
both Jevs the same questions.

Controller states: `ACCEPT | REPAIR | GATHER_EVIDENCE | BLOCKED`.

## Risk-adaptive invocation (not every judgment)

| Situation | Verification |
| --------- | ------------ |
| Routine, reversible tool operation | Deterministic checks; no adversarial Jev |
| Straightforward decision, sufficient evidence | Single Jev |
| Ambiguous or contradictory evidence | Jev + adversarial Jev |
| Suspected hallucination / unsupported completion claim | Jev + adversarial Jev |
| High-impact or hard-to-reverse operation | Independent verification; adversarial Jev when semantic judgment matters |
| Completion with materially unverified requirements | Adversarial Jev |
| Completion with comprehensive independent proof | Adversarial Jev optional |

`AdversarialReviewPolicy` outputs:

- `SKIP` — deterministic evidence or low-risk conditions suffice.
- `REVIEW` — adversarial verification warranted.
- `ESCALATE` — evidence insufficient or a critical invariant failed;
  require a test/fix, not a second opinion.

Trigger on risk, not event type. Independent signals — evidence gaps,
contradictions, consequence severity, changes since verification — plus a
small configurable audit sample of clean decisions catch confidently
incorrect judgments that uncertainty-only triggering would miss.

## Loop and invalidation

- Invoke adversarial review only when it can materially change the decision.
- Concrete defect → targeted repair task → re-evaluate affected criteria only.
- Invalidate judgments tied to superseded evidence; never rerun both Jevs
  against identical evidence.
- Challenge must identify the affected acceptance criterion and supporting
  evidence, or be classified uncertain. Speculative objections trigger
  targeted verification, never an unconditional permanent veto.
- Unresolved challenges survive restart: a later different probability must
  not silently erase them.

## Component mapping (Jeverb checkout)

1. `src/mission/closure.ts` — `AdversarialClosureDecision`: both typed
   results, model/question identities, conflicting findings, evidence refs,
   final `ACCEPT | REPAIR | GATHER_EVIDENCE | BLOCKED`. Require both
   judgments; keep the deterministic evidence gate as acceptance prerequisite.
2. `src/mission/session-source.ts` — revision-bound evidence snapshot for
   both judges. Adversarial side inspects omissions/contradictions;
   independent verification originates from a separate trusted verifier.
3. `src/mission/runtime.ts` — run judges independently (parallel when
   latency matters), separate question contracts and calibration records.
   Cache by evidence revision, model version, question hash, policy revision.
4. `src/hooks/handlers/stop.ts` — Stop consumes a persisted controller
   decision. Stop is not a recursive work loop; Muse/ORX owns
   continuation and repair; Jeverb supplies the verdict.
5. `src/mission/receipt.ts` — persist both judgments plus why the
   controller continued, accepted, or stopped.

Control model: deterministic gate → primary Jev when needed → risk-based
adversarial Jev → evidence-backed closure or bounded repair.

## Rollout guard

While `quota_exhausted` errors persist on the Jev route, gate the second
live judgment behind a flag/config: run Jev B only at meaningful completion
checkpoints once the provider path is reliable. Single-judge behavior until
then; concentrate adversarial calls at completion, not every tool call.
