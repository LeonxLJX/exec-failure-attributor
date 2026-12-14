# Structure — exec-failure-attributor

Execution trace failure attribution for tool calls / sandboxes / scrapers. 500 synthetic traces, 5 exclusive failure classes plus unattributable, each with a concrete fix suggestion.

## Module map
| File | Role | Key symbols |
|---|---|---|
| `traces.py` | Trace schema, generators, append-only event store | `LABELS`, `TOOL_SPECS`, `generate`, `EventStore`, `canonical_json`, `_apply_label` |
| `attribute.py` | Rule layer + stub model; 5-class attribution | `Attributor`, `StubModel`, `CANDIDATE_FIELDS`, `RULE_LABELS`, `MODEL_LABELS` |
| `repair.py` | Fix suggestions with concrete field paths | `make_repair`, `apply_repair`, `validate_repair`, `ACTIONS`, `VAGUE_PHRASES` |
| `verify.py` | Fault injection, replay consistency, metrics, workflow side effects | `run_pipeline`, `inject`, `check_invariants`, `replay_consistency`, `classification_metrics`, `ReplayWorkflow`, `workflow_replay_demo` |
| `run.py` | Orchestrator | `main` |

## Execution flow (`python run.py`)
```
traces.generate (500 labelled traces)
  -> verify.run_pipeline -> attribute.Attributor
       -> rules for OK + 4 classes
       -> StubModel only for DOWNSTREAM_5XX / UNATTRIBUTABLE
  -> repair.make_repair -> repair.validate_repair (must name a field, no vague text)
  -> verify.inject (duplicate / out-of-order / truncation / clock skew / 5xx)
  -> verify.check_invariants + replay_consistency
  -> verify.workflow_replay_demo (state consistent, side effects not repeated)
  -> results/metrics.json
```

## Data flow
trace events (append-only) -> attribution -> repair suggestion -> validation -> aggregate metrics / fingerprint.

## Engineering invariants
- One trace gets exactly one attribution; unattributable is the fallback, "undetermined" is not allowed.
- Fix suggestions must reference a concrete field/path; vague phrases are rejected.
- After each injected fault, replay yields byte-identical results (`result_fingerprint`).
- Workflow replay does not re-charge quota or re-write results.
