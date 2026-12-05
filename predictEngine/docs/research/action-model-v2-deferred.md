# Deferred V2 research follow-ups

The user asked to postpone incidental hardening and prioritize richer multi-timeframe
features, longer training history and stronger models with a serving path.
The completed exploratory replay is identified by commit
`b1b62d14d1cf8818ef01bf60aa19e3a836826bd5`.

## Limits of the exploratory result

- The 81 prediction files contain the complete expected development minute grids.
  Locked OOS remained sealed. The last financial fold ends early to align with
  complete historical funding coverage.
- One of 27 continuous candidates had positive net PnL. LightGBM at 60 minutes
  with the opportunistic profile earned +17.35 USDT at base cost and +10.53 USDT
  when the replay recalculated decisions and fills under higher slippage.
  Its 36 completed trades occurred across two folds. The same-forecast 25% control
  earned +10.85 and +12.84 USDT, with lower base drawdown of 0.97% versus 3.42%.
- Fee and slippage are research assumptions. Historical next-minute VWAP is an
  execution proxy. The exercise used development data and produced no new paper
  or live results.

## Work deferred

1. Verify the complete, independently expected minute grid before fitting or reading
   any prediction checkpoint. The supervised dataset can omit a row if its future
   outcome was unavailable. This gap did not occur in the actual replay.
2. Make the 1× convention explicit in the spec and report. Executed post-fill
   exposure is capped at 1×. The passive reference reached 1.0001000587× marked
   exposure between fills and 1.0000000000× after a fill. Drift correction is
   reduction-only at the next executable bar. Preserve the replay economics.
3. Bind new prediction checkpoints to the producer source and shared input-matrix
   preprocessing code. The first run's producer fingerprint was incomplete.
   Use fresh cache keys, compare any refit against preserved prediction bytes and
   retain original replay provenance.
4. Add source anchor, fold and checkpoint row identity to representative forecast
   traces. The prediction checkpoints already contain the timing and fold lineage.
5. Render cash and execution cost settings from configuration, including alternate
   values. The original report matches the default configuration used in the run.

The unfinished tests were archived in the original chat's
`work/action-model-v2/review-fix-1/deferred-tests` directory. It contains the
patch and complete test snapshots. The original report was copied under
`review-fix-1/original-output`. No hardening refit or replay was run, and the
published exploratory results were preserved.
