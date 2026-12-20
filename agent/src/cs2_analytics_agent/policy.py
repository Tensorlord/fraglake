"""Policy strategy registry: every live ContextSelector / AnswerComposer.

This module is the SINGLE place a governance reviewer needs to read to see
every context-selection strategy and answer-composition strategy actually
wired into a governed surface.

No policy here decides from the wording of a free-text question whether to
refuse it: the set of possible questions cannot be listed. What a request can
do is bounded by structure instead -- the typed provider outcomes (no tools),
the registry's closed metric, dimension and filter sets, the validator, the
compiler's approved templates with bind parameters, and the fixed tool and
route lists of the surfaces.

``PolicySettings`` (see ``settings.py``) selects a profile name per strategy;
``composition.build_context_selector`` / ``build_answer_composer`` resolve
that name to the object below.

Import direction: this module imports FROM ``planner`` only. ``composition.py``'s
resolver functions import this module lazily (inside the function body).
"""

from __future__ import annotations

from cs2_analytics_agent.planner import (
    AnswerComposer,
    ContextSelector,
    DefaultAnswerComposer,
    DefaultContextSelector,
)

# Every live ContextSelector, keyed by profile name. Only the planner's
# registry-scan + SCOPED_CONTEXT-cache strategy is registered today; the MCP
# and dashboard surfaces have their own, structurally different, selection
# helpers (``registry.scoped_context`` directly, and
# ``dashboard_tool._prompt_context_for_request``) that are not yet formalized
# behind this Protocol.
CONTEXT_SELECTORS: dict[str, ContextSelector] = {
    "planner_default": DefaultContextSelector(),
}

# Every live AnswerComposer, keyed by profile name. Only the planner composes
# free-text answers today; MCP and the dashboard tool return typed payloads.
ANSWER_COMPOSERS: dict[str, AnswerComposer] = {
    "planner_default": DefaultAnswerComposer(),
}
