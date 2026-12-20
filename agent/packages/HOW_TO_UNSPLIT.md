# How to un-split the four distributions

The four-distribution layout (completed in Phase 8):

| Distribution | Import name | Layer | Contents |
|---|---|---|---|
| `cs2-metric-contracts` | `cs2_metric_contracts` | L1 | `contracts.py` + shared constants |
| `cs2-semantic-registry` | `cs2_semantic_registry` | L2 | `registry.py`, `catalog.py`, `data/registry/**` (incl. `registry.lock.json`) |
| `cs2-metric-compiler` | `cs2_metric_compiler` | L3 | `compiler.py`, `validator.py`, `compiler_fingerprint.py`, `compiled_query_cache.py` |
| `cs2-analytics-agent` | `cs2_analytics_agent` | L4 | everything else (planner, interfaces/, evals, engines, composition.py, data/{prompts,answers}, web/) |

Un-splitting means moving the L1/L2/L3 modules back under
`src/cs2_analytics_agent/` and deleting `agent/packages/`. It is only clean
because the split was done under these four preconditions — verify each one
still holds before reverting, and preserve them in any follow-up work on the
split layout:

1. **Pure move commits.** The split moved files with `git mv` and rewrote
   import statements mechanically (`cs2_analytics_agent.semantic_registry` →
   `cs2_semantic_registry`, `cs2_analytics_agent.compiler` →
   `cs2_metric_compiler.compiler`, etc.). No module's logic changed in the
   move. A revert is the exact inverse: move the files back, rewrite the
   imports back, and the tree is byte-comparable against the pre-split base
   (`git diff <pre-split-base> -- <path>` on any moved file shows import lines and
   path-constant changes only — e.g. `catalog.py`'s `_DATA_DIR` going from
   `parent.parent` to `parent` as the data dir became a sibling).
2. **No re-export shims.** Nothing at the old import paths
   (`cs2_analytics_agent.compiler`, `cs2_analytics_agent.semantic_registry`,
   …) re-exports the moved modules. This was a settled epic-level rule: a
   shim would make the old paths load-bearing again and a revert would have
   to untangle which consumers use which path. Because no shims exist, every
   consumer already names the package it actually depends on, so moving the
   modules back and re-pointing the imports is complete — no shim teardown
   step.
3. **Nothing newly crosses a package boundary.** No symbol moved between
   modules and no new caller started reaching across a distribution
   boundary that did not reach across the equivalent module boundary
   pre-split. The layer gates enforce this continuously:
   `tests/test_layer_dependency_direction.py` (`KNOWN_VIOLATIONS` is EMPTY
   and compared by exact multiset equality) and the import-linter
   `layers` contract in `pyproject.toml`. A revert therefore never has to
   ask "did this import exist before the split?" — every cross-package
   import corresponds one-to-one to a pre-split cross-module import.
4. **`configure_registry` is recorded here as split-motivated.** Phase 4
   removed `get_registry()`'s ability to read `Settings`
   (L2 → L4 upward import) and replaced it with a push model: the three
   composition roots (`interfaces/api.py`, `interfaces/cli.py`,
   `interfaces/mcp.py` — via `composition.configure_registry_from_settings`)
   call `cs2_semantic_registry.configure_registry(...)` with the retrieval
   knobs at startup. This indirection exists BECAUSE of the split (it is
   what lets L2 ship without importing L4). A revert that collapses the
   packages back into one should consciously decide what to do with it:
   either keep the push model (it is the better design regardless), or
   collapse `configure_registry` back into `get_registry()` reading
   `Settings` directly. Do not silently keep both mechanisms or re-add the
   L2 → L4 import.

## Mechanical revert checklist

1. `git mv` the L1/L2/L3 module files back to their pre-split paths (see
   the table above; `data/registry/` returns to
   `src/cs2_analytics_agent/data/registry/`).
2. Rewrite imports back (`cs2_semantic_registry` →
   `cs2_analytics_agent.semantic_registry`, `cs2_metric_compiler.compiler` →
   `cs2_analytics_agent.compiler`, etc.) across `src/`, `tests/`,
   `scripts/`.
3. Restore `catalog.py`'s `_DATA_DIR` to `parent.parent / "data" / "registry"`.
4. Delete `agent/packages/<dist>/` for the collapsed distributions, remove
   them from `pyproject.toml` (`dependencies`, pytest `pythonpath`, ruff
   `src`, `mypy_path`, `[tool.mypy] packages`, `[tool.importlinter]`), from
   `.github/workflows/agent-ci.yml` (install/lint/type invocations,
   `PYTHONPATH`), from `agent/.gitattributes` (the four moved path rules
   return to their `src/cs2_analytics_agent/...` forms), and from
   `deploy/Dockerfile.agent` (back to `COPY src /app/src` + single
   `pip install ".[planner,trino,duckdb]"`).
5. Move `input_gate`'s layer assignment back if desired (Phase 8 settled it
   at L4) and restore the moved `LAYER_TABLE` rows in
   `tests/test_layer_dependency_direction.py`, shrinking
   `EXTRACTED_PACKAGES` to match whatever remains extracted.
6. Decide the `configure_registry` question (precondition 4 above).
7. Re-run the full gate battery: pytest, ruff, mypy, `lint-imports` (or
   delete the contract if nothing stays extracted), the mocked eval suite,
   the test-count floor gate, and the Docker build.
