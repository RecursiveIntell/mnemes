# Judged retrieval set — Mnemes

Versioned, synthetic judged set for retrieval-quality evaluation. Frozen: a
query must not be edited once a run's results are compared; changes require a
new version. The labels (`fact_mint`, ...) are judged relevant/irrelevant
sets; a real run must bind each label to the `fact_id` of a fact seeded into
an isolated store (distinctive content, `nomic-embed-text`), then inject the
resulting ranking into `judged-search-eval.py`.

Each entry has:
- `id`: stable identifier
- `kind`: one of paraphrase, no_answer, temporal_latest, superseded, missing_shard, scoped
- `query`: the natural-language query
- `relevant`: fact_ids that MUST be returned (judged relevant set)
- `irrelevant_never`: fact_ids that MUST NOT be returned at top-k by a correct retrieval
- `namespace`: expected authorizing namespace scope (for `scoped`/`missing_shard`)

These are judgments, not ground truth from a user: they encode what a correct
retrieval must do with the authored fixture. `judged-search-eval.py --self-check`
proves the metric math over a fixed ranking (recall@k, stale inclusion,
no-answer discipline); a real embedding run is a separate measurement that
substitutes an actual ranking for the self-check's fixed one.