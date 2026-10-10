# Phase 3.6 acceptance — manual research/design

> Historical receipt for `p36-r1`, superseded for current requirements by
> [p36-r2 receipt](2026-10-04-phase-03-6-dual-pipeline-design.md). The hashes and review below
> describe the then-reviewed r1 files, not the current edited checkout. r1 primary-only
> completion wording is replaced by r2 paired-pipeline requirements; do not reuse this PASS.

Date: 2026-10-04 (Asia/Bangkok). Dossier revision: `p36-r1`.
Status: **`RESEARCH_ACCEPTANCE_PASS`**. Research/design Phase 3.6 complete;
all nine exit criteria audited, independent review completed, no open Critical/Important finding.

Authority: [Phase-3.6 spec](../specs/2026-09-29-phase-03-6-model-input-contract-research-design.md),
sections 9/13 và yêu cầu người dùng hoàn thiện research, không chờ Phase 3.5.
Deliverable: [four-file dossier](../research/phase-03-6-model-input-contracts/README.md).

## 1. Gate scope

Acceptance này chỉ đóng **research/design Phase 3.6**: semantics, sources, complete
candidate dispositions/proposals, downstream handoff và V1/V2 ownership. Nó không
approve/freeze một model-input contract cụ thể, không chứng nhận dữ liệu hay model.

Phase-3.5 real-data acceptance, development-only empirical coverage, canonical Phase-4
freeze, training/ablation/calibration, production fallback support và locked-OOS results
không phải prerequisites của gate này. Chúng vẫn là nhiệm vụ downstream đúng owner.
Tất cả active proposals giữ `PROPOSED / PRE_COVERAGE` sau khi research được accepted.

## 2. Exit-criterion audit

| Spec §13 criterion | Evidence / check | Result |
|---|---|---|
| Đủ bốn file; không executable selection pipeline | README, source-register, feature-family-assessment, candidate-contract-proposals; scope Markdown only | PASS |
| Traceable contract-affecting claims | Source register R01–R12/X01–X09; repo semantics vs external compatibility/hypothesis vs numerical assumptions explicit | PASS |
| Toàn bộ implemented catalog + forbidden metadata | Family assessment 10 families / 38 values; f/m/a/c/fc/sq and target/ID/lineage boundaries | PASS |
| Full candidate dispositions | 33 task/family/horizon pairs ×2 roles =66 C14 cells; deterministic 66 C21 alternatives; naive/anomaly/deferred lists | PASS |
| Exact ordered inputs and health/freshness | S14/S21, group-major expansion; 14/56 and 21/84 shapes, dtypes/null policy, essentials and conditions, train-only transforms | PASS |
| Không target/metric/locked-OOS evidence | Research uses docs/source definitions only; no dataset row reads, model execution or OOS health inspection | PASS |
| Phase-4 explicit review/freeze gate, no forced proposal | Phase-4 spec §3.1 + dossier D36-02/03; independent data confirmation before canonical freeze | PASS |
| V1 no new-feature dependency; V2 correct owner | CORE14/21 use catalog on existing active de2e8dc implementation, not main-only candle VWAP; PE-V2-01…09 and H-V2-01…05 with difficulty/risks | PASS |
| Missing coverage/acceptance not presented as passed | NOT_AVAILABLE_FOR_THIS_RESEARCH, PRE_COVERAGE, D36-01/02/05; research vs data/model gate separation | PASS |

PASS is backed by the review correction and fresh document validation below, not by
relabeling Phase-3.5/data/model gates. Deferred minor is recorded explicitly in section 4.

## 3. Verification receipt

Verification is read-only inspection, not pytest/model tests.
Checks cover: required files/local links; 38 catalog names in assessment; 66 unique base
proposal IDs and complete task/family/horizon/role mapping; 14+7 exact profile suffixes
resolving to implemented catalog; namespace/shape/health policy; scoped whitespace diff.

Fresh document audit result: exit 0; 12 files, 45 valid local links; 66 unique base cells
with every expected task/family/horizon/role combination present; 21 unique ordered suffixes
(CORE14 +7); all 38 catalog values present in assessment; source IDs resolve; active
implementation pin, link and whitespace checks pass. C21 alternatives resolve by the
documented deterministic substitution, not by falsely claiming 132 experiments ran.

Important-finding regression check: before correction three required lineage statements
were absent (exit 1); after correction ActiveFeatureRevision=True, MainCandleLimitation=True,
ExportGapPolicy=True (exit 0). This is documentation evidence, not production TDD.

Read-only commands: PowerShell Get-Content/regex/Test-Path for files, links, matrix and
catalog; scoped `git diff --check`; scoped `git diff --name-only HEAD -- predictEngine/src
historian/src` to confirm no product-source changes. Raw checker outputs were inspected.

No database, Docker, download/backfill, train, HPO, ablation, runtime or code test is run.
Reading target **definitions in source code** is not reading target **values from dataset**.

### 3.1. Research-document SHA-256 receipt

Hashes are raw-file SHA-256 of the reviewed checkout on 2026-10-04, not dataset checksums
or a clean committed revision. This receipt does not hash itself. Git line-ending conversion
or later document edits require a new receipt; a Git conflict elsewhere is not hidden.

```text
predictEngine/docs/research/phase-03-6-model-input-contracts/README.md ce0b12a06bae72753ff5507a23aa83e9b8bf12e64e3691ee5603727b3f27f08d
predictEngine/docs/research/phase-03-6-model-input-contracts/source-register.md c7cc2c5c185bc7c9ca137fd109790c1348a5264b9cdc74613bd84ae03e41e62b
predictEngine/docs/research/phase-03-6-model-input-contracts/feature-family-assessment.md 3ca8079fca0489032fde154b36a46907b8efdf0933599f92bbf53ee1186e1070
predictEngine/docs/research/phase-03-6-model-input-contracts/candidate-contract-proposals.md 289d4089d6763c2ef2d98d13b931cca1683e37a0a5555e5c38eb92aa398d386d
predictEngine/docs/specs/2026-09-29-phase-03-6-model-input-contract-research-design.md 02f0653a9540d9c2160a32d1a2c3c564f5311768f8232505c48757cbe06997d3
predictEngine/docs/specs/2026-09-24-phase-04-baseline-experiment-design.md 7742b36d896a05cf19639c7082aa1ec79c0b17bf2ceb8d7c6e720b070c82badb
predictEngine/backlog/2026-10-04-market-v2-model-input-candidates.md 450cbe3d7e2c2669df8dd4daa517d7cc76437dd667d22c246f1afad7dafcd8e8
historian/backlog_document/2026-10-04-dataset-v2-model-input-data.md 3214e955aa7cf66661014ad33056072a2f56cdb1fead2ecd53456acd4876c643
```

## 4. Independent final review

One read-only fresh-context reviewer: `phase36_acceptance_review`.
Review package: spec + all four dossier files + two V2 packets + roadmap/Phase-4/index
integration changes, including untracked files. Current main HEAD:
`5b534412cffd636c62aeb76fb222c0fa2eb77b2d`; HEAD is not a commit of the new dossier.
Reviewer verdict: research/design can PASS independently of Phase 3.5 after one
Important documentation correction. Critical: none.

- Important, fixed: active feature pin was incorrectly described as main + branch
  packaging only. Bound proposals to de2e8dc including candle VWAP and HISTORIAN_EXPORT
  gap/coverage policy; recorded main candle-only VWAP limitation. This is existing code,
  not a new feature request or an empirical dependency on Phase 3.5 acceptance.
- Minor, deferred: OI inventory says “ratio” while exact implementation is
  latest/prior −1. The family is DEFERRED from active V1; source reference remains
  authoritative. Record wording clarification for next dossier revision; not a research
  acceptance blocker and not permission to change OI formula.

No second reviewer/re-review. Executor verifies the corrected documentation directly.

## 5. Downstream open work, not research blockers

- Phase 3.5: publish/verify canonical actual package and receipt under its existing gate.
- Phase 4: development-only joint eligibility/support, profile/rule review, actual schema/
  library/config lineage and canonical freeze before training. No default requirement
  to open every C14/C21 alternative or investigate every tiny historical gap.
- Phase 4–5: optional separately versioned augmentation and empirical fallback support;
  insufficient fallback evidence must be reported, not replaced by auto-promotion.
- Phase 5.5–6: actual funding payment accounting remains distinct from funding predictors.
- Phase 6–7: frozen-generation validation/runtime gates; primary-only admission remains
  possible when fallback is unsupported, subject to existing specs.
- V2: backlog feature/source work is future scoped design/implementation, not V1 prerequisite.

## 6. Execution ledger and rulings

Task 1: complete — reread spec/dossier and audited all nine exit criteria against research scope.
Task 2: complete — independent final review; one Important lineage correction, regression
document check RED→GREEN; Minor recorded for later, no product code modified.
Task 3: complete — fresh document validation, final receipt and research status integration.

- Ruling: use the existing manual-method/exit-criterion checklist as the execution plan,
  not invent a production implementation plan — Phase 3.6 explicitly has no code; cost if
  wrong: research-method traceability needs a separate plan, not an unverified runtime feature.
- Ruling: keep documentation in main checkout, no new worktree/install/TDD/product tests —
  explicit user docs-location/research-only instructions; cost if wrong: manual review is
  weaker than runtime verification, which remains mandatory downstream before implementation.
- Ruling: retain this receipt as the durable execution ledger, no temporary SDD scripts or
  deletion — docs have no executable task briefs; cost if wrong: less script automation,
  but criterion evidence and decisions remain reviewable in the deliverable itself.
- Ruling: do not stage/commit/merge or resolve pre-existing `historian/Taget.md` conflict —
  preserve user-owned Git state; cost if wrong: research acceptance is not yet a clean
  committed revision for downstream reproducibility, so record actual doc checksums separately.
- Final review: one fresh-context independent read-only reviewer; one Important fix pass.
  Documentation check before fix: ActiveFeatureRevision=False, MainCandleLimitation=False,
  ExportGapPolicy=False, exit 1. After-fix all True, exit 0; full document audit exit 0.
- Final: minor (deferred): OI change wording “ratio” should state latest/prior −1;
  affects a deferred family, no active V1 input/policy change.
- Final Ruling: empirical coverage/eligibility/3.5 data acceptance excluded from research
  gate — Phase 4 confirms actual data before freeze; cost if ignored downstream: invalid
  or insufficient training populations. No downstream gate is waived.
- Final Ruling: predictive utility/calibration/fallback support/profitability excluded —
  Phase 4–6 evaluate; cost if treated as proven: unsupported model/promotion claims.
- Final Ruling: runtime/model correctness/test results excluded — documentation-only
  task; cost if treated as proven: unverified serving behavior; implementation gates remain.
- Final Ruling: historical-source availability excluded — conditional Historian V2
  feasibility backlog; cost if assumed: impossible backfill or wrong units/PIT history.
