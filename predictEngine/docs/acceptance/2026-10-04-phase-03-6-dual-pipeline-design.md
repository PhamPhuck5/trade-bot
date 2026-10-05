# Phase 3.6 — p36-r2 dual-pipeline research/design receipt

Date: 2026-10-04. Revision: `p36-r2`. Status: `RESEARCH_ACCEPTANCE_PASS` (design only).
Scope: documentation/design only; no product implementation, dataset reads, model tests,
training, Docker, downloads or OOS access. Supersedes r1 for the current design requirements;
the [r1 receipt](2026-10-04-phase-03-6-research-design.md) remains historical evidence only.

## Execution ledger

Plan authority: Phase-3.6 spec §8/§13 manual research checklist plus the user's approved
two-pipeline scope. Tasks: reread contracts/plans and draft; revise proposals/architecture;
assess V1/V2 feasibility; align downstream documents; independent review and document audit.

- Task 1: complete — Phase 0 roadmap and Phase 1/2/3/3.5 plan constraints/interfaces,
  data/feature/label/dataset contracts, implemented formulas, r1 dossier and draft reviewed.
  Main and active branch pins confirmed read-only; official X01/X03/X04/X06 reopened.
- Task 2: complete — five-file dossier r2 with CORE14/CORE21 primary and ROBUST8 fallback,
  role processing/model lifecycle, exact identities/order/rules and required operating scope.
- Task 3: complete — existing 38-feature inventory, feature/implementation difficulty and
  risks; PE-V2-01…10 / H-V2-01…06 packets; no new V1 feature/source dependency.
- Task 4: complete — Phase 4/5/5.5/6/7, shared gap-routing, roadmap/README aligned;
  primary-only is partial diagnostics, never complete gap-resilient V1.
- Task 5: complete — fresh independent reviewer phase36_r2_design_review accepts research
  handoff; Critical=0, Important=0, Minor=2 deferred. Local-link/profile/identity/consistency
  audit passes; final publication checks recorded below. No model tests were run.

## Rulings

- Ruling: execute the manual research checklist, not production implementation tasks —
  the user explicitly requests a design phase; cost if wrong: implementation remains undone,
  which must be reported rather than represented as a tested runtime.
- Ruling: keep docs in the main checkout, preserve dirty/staged files and the pre-existing
  historian/Taget.md conflict; no staging/commit/merge — explicit docs-location instruction;
  cost if wrong: this is a reviewed working-copy deliverable, not a clean committed snapshot.
- Ruling: replace product TDD/worktree scripts with documentation checks for this scope —
  no production code is written; cost if ignored downstream: design checks cannot establish
  data coverage, model performance or serving correctness.

## Acceptance scope

Research acceptance requires complete role-specific designs, traceable source evidence,
exact active input orders/rules, explicit unknowns, feasible current-catalog V1 path,
owner-specific V2 backlog and consistent downstream requirements. It does not freeze
contracts or pass Phase 3.5/4/5/6 data/training/OOS gates.

## Initial document audit

Read-only PowerShell inspection: 17 files, 55 local links, 66 unique complete base matrix
cells, ordered CORE14=14/CORE21=21/ROBUST8=8, fallback matrix=32 predictors, all 38
catalog values assessed; failures=0, exit 0. C21 alternatives resolve by documented token
substitution; no experiments were run. Scoped git diff --check exit 0 (line-ending warnings
only). No tracked source changes in predictEngine/src or historian/src.

This is documentation consistency evidence, not model tests or real-data coverage.
Current source pins remain main 5b534412cffd636c62aeb76fb222c0fa2eb77b2d and active branch
de2e8dc494f15b74ba644e2b391e2a6e2672b706; modified docs are not committed snapshots.

## Exit-criterion audit (Phase-3.6 spec §13)

| Criterion | Evidence | Result |
|---|---|---|
| Four base files plus r2 architectural design; no executable selector | Five-file dossier, Markdown-only changes | PASS |
| Traceable contract-affecting claims | R01–R12/X01–X09; r2 compatibility recheck and explicit inference/assumptions | PASS |
| Full implemented inventory and forbidden metadata | 38 values/10 families; f/m/a/c/fc/sq, IDs/targets forbidden boundaries | PASS |
| Complete dispositions and proposal matrix | 33 pairs/66 base cells, deterministic 66 alternatives, naive/anomaly/deferred entries | PASS |
| Exact order, shape, health rules | CORE14/21 primary, independent SF8 fallback, 32 group-major predictors and numeric/null guards | PASS |
| Independent role lifecycle and paired-completion scope | dual-pipeline design §§2–5; role manifests/fitted state, mandatory classes vs partial progress | PASS |
| No targets, metrics or locked-OOS evidence | Docs/source definition inspection only; no dataset row reads/model execution | PASS |
| Phase-4 review/freeze without forced profile | Updated spec §3.1; exact proposal delta/code/config/health confirmation before freeze | PASS |
| Feasible existing-catalog V1; V2 correct owners | Existing active branch pin; difficulty tables; PE-V2-01…10 and H-V2-01…06 | PASS |
| Missing empirical/data gates not presented as passed | PRE_COVERAGE, dataset identity unavailable; no claim of full 3.5/model/OOS acceptance | PASS |

## Independent review and disposition

Fresh read-only reviewer: phase36_r2_design_review. Scope: current dirty/untracked working
copy, all five dossier files, spec/downstream amendments, owner-specific V2 packets and
lineage at main/active branch. Verdict: accepted research/design handoff, no Critical or
Important finding. This is not a ready-to-merge production-code verdict.

Deferred minors (no active contract/routing change):

- PE V2 packet §3 still says “all nine” after adding PE-V2-10; next revision should use
  “all candidates.” Cost: stale prose count, authoritative item table has ten entries.
- Feature-family assessment §2.1 says “eight fallback values +32-column expansion”; next
  revision should say “eight values expanded with m/a/c to 32 total predictors.” Cost:
  wording may suggest 40; exact SF8/group-major contract and shapes remain authoritative.

Reviewer declined-to-judge rulings, explicitly kept outside this research acceptance:

- Ruling: empirical coverage and threshold adequacy remain Phase-4 data confirmation —
  cost if assumed from design: insufficient/biased populations or invalid eligibility.
- Ruling: fallback predictive usefulness, calibration and profitability remain Phase 4–6 —
  cost if assumed: unsupported promotion/trading claims. Required paired gates are not waived.
- Ruling: historical delivery latency remains source/live evidence work; static archive
  reconstruction and simulated delay are not as-was evidence — cost if assumed: misleading
  gap distribution or operational conclusions; H-V2-06 tracks optional evidence work.
- Ruling: production/runtime correctness and the existing Phase-7 code examples are not
  certified — this request is design-only and r2 normative task deltas bind implementation;
  cost if copied as proven code: missing structural guards/role-state compatibility.
- Ruling: full external-paper methods are not replicated — original entries specify
  abstract/preview scope; cost if assumed: venue/horizon-specific results falsely generalized.

No second reviewer/re-review, no product implementation or source-file edits.

## Final publication verification

Fresh audit after status integration: exit 0; 20 documentation files, 60 valid local links,
66 unique base matrix cells, ordered primary 14/21 and fallback 8×4=32; profile/order/status
and whitespace checks pass. Scoped git diff --check exit 0 (CRLF conversion warnings only).
Product-source tracked changes=0 and untracked additions=0 for predictEngine/src and historian/src.
The earlier comprehensive matrix-combination/catalog audit also passed (38 catalog values).
No runtime/model/data tests, training or Docker operation is implied by these document checks.

### Current research/downstream document SHA-256

Raw reviewed working-copy bytes, not committed revisions or dataset checksums. Receipt
does not hash itself; r1 hashes remain historical. Edits/line-ending conversion require
a new receipt. No commit was created because user-owned dirty/conflicted Git state is preserved.

```text
predictEngine/docs/research/phase-03-6-model-input-contracts/README.md b44b3ae58728341bfca69067d60d3297ecb901eb8419985f57ec491682d468af
predictEngine/docs/research/phase-03-6-model-input-contracts/source-register.md 550b80b56b54be06b5904a6f2e80ed0c81d530b640e27760ffa6000111a25ddb
predictEngine/docs/research/phase-03-6-model-input-contracts/feature-family-assessment.md 9d5c12d04883050aa6a52c0e7feb9713a7351d3b75382a92562b676b5a90e670
predictEngine/docs/research/phase-03-6-model-input-contracts/candidate-contract-proposals.md cac53876277d93f8776a032bc5eb240b1856c235fb341d081953039eda996c0f
predictEngine/docs/research/phase-03-6-model-input-contracts/dual-pipeline-design.md 7597080a367b60925d474aeff390c78cbad3cc79e24a9b78df5e07d4bb71d5a4
predictEngine/docs/specs/2026-09-29-phase-03-6-model-input-contract-research-design.md c94b20e8394c1ef89ea258c25c1f0d99904f784fb53c26f030fd9987ca1ff43d
predictEngine/docs/specs/2026-09-21-gap-fallback-model-routing-design.md e864fc0430182bcb45021ab4709d5de25529b61ba86be43ec91775d8f01df285
predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md bb568b8ca3adfb203fc6929ce40431c03285f5a960b3a01585cbe8258be82025
predictEngine/docs/specs/2026-09-24-phase-05-core-gbdt-calibration-fusion-design.md 257524b34a9b32cda73250fda7ea773c87a38fd3503f3e71e614f83e69127201
predictEngine/docs/specs/2026-09-25-phase-05-5-research-strategy-simulation-design.md 6b08d5201d406aef5c720e40b6b55dd24d1a362969519e295998d4160e0f56c1
predictEngine/docs/specs/2026-09-25-phase-06-locked-oos-validation-backtest-design.md a1911807686d97d5fbc8113ba3bc9872475ee1b625144df66646771fb7c8ea44
predictEngine/docs/plans/2026-09-25-phase-07-passive-inference-runtime-implementation.md 35cdbb9ac3881ca3e547cc3543bc52a3f443fdb209a82cc74a4ff2013ea6dba0
predictEngine/docs/plans/2026-09-20-predict-engine-phase-roadmap.md 2319d657e62c71e2819f3b7138e1b5f7ae65ea5c0367ee5c7b65026522eaf894
predictEngine/backlog/2026-10-04-market-v2-model-input-candidates.md 894c32ffdbcc8a50b67027de492d4f4b283a33155ce624afc640bb3e6e986b16
predictEngine/backlog/README.md 977d41e2eba46ae99cf90c6ec46747d72a39e46fb74d011450096a63964b65eb
historian/backlog_document/2026-10-04-dataset-v2-model-input-data.md b0159c7608e7c11f09fd563011425d531d5f97fecc0c3e3fe6aaa9ef1fe2d350
historian/backlog_document/README.md 5c7da1bde7e8ea5b33683dbe87b23fa5b4dae62571cf041a8ca9deb7212cd1c3
predictEngine/README.md aecb0980e51f02ad873202c966ce1590c661134c1c18eb7935b90ea78ffb9198
```
