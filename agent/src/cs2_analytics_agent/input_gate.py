"""Shared input-hardening leaf module (epic, T0).

This is the single leaf every governed-surface hardening task (planner,
dashboard_tool, interfaces.api, interfaces.mcp) imports from for hostile-
character detection and free-text sanitization. It intentionally sits
*below* every other agent module in the import graph.

Import direction (hard rule): this module imports ONLY
``cs2_metric_contracts.contracts`` and the stdlib (``re``, ``unicodedata``).
It must NEVER import ``planner``, ``dashboard_tool``, ``interfaces``, or
``policy`` -- those modules already sit inside a fragile import graph
anchored on ``interfaces.api``'s eager ``create_app()`` -> composition calls.
Being import-only-from-below is what lets every hardening task in this
epic import this module freely from planner/dashboard_tool/interfaces
without ever risking a new cycle.

``detect_hostile_chars``, ``UNSAFE_TEXT_RE``, and ``iter_string_values`` are
complete as of the module's original landing. ``sanitize_free_text``
and ``neutralize_dimension_value`` were finalized when they were wired into
a real surface, then hardened again to close a fixpoint-bypass
class of injection-reformation bugs (single converged strip-and-rescan loop
over hostile Unicode + markup/code-fence removal, rather than one strip pass
followed by one Unicode pass) and wired into the free-text refusal/
clarification output channel (``planner.DefaultAnswerComposer`` and
``interfaces.mcp.SafeMetricMcpTools.suggest_clarification``).

Every check here is over a closed grammar (code-point classes, punctuation
runs, markup and code fences). Nothing in this module decides what a
question means: see ``policy.py`` for what bounds a request instead.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Callable, Iterator

from cs2_metric_contracts.contracts import MAX_REASON_LEN, JsonValue

# ---------------------------------------------------------------------------
# Shared user-facing / internal constants
# ---------------------------------------------------------------------------

#: Generic, information-free message a governed surface may show the caller
#: when it refuses to reveal *why* a request was rejected (e.g. a detected
#: prompt-injection attempt) -- never echo the offending input or the reason
#: code back to the caller.
GENERIC_OPAQUE_MESSAGE = "Something went wrong - try again later."

# ---------------------------------------------------------------------------
# Hostile-character detector
# ---------------------------------------------------------------------------

# Unicode general categories rejected outright (format, control, private-use,
# surrogate, unassigned) except the three whitespace control characters that
# are common and harmless in natural-language questions.
_HOSTILE_UNICODE_CATEGORIES = frozenset({"Cf", "Cc", "Co", "Cs", "Cn"})
_ALLOWED_CONTROL_CHARS = frozenset({"\t", "\n", "\r"})

# Enclosed-alphanumeric / lookalike ranges used to smuggle instructions past
# naive keyword filters (circled digits/letters, parenthesized numbers,
# CJK-compatibility enclosed forms, enclosed alphanumeric supplement).
# Precise codepoint ranges only -- NOT a blanket category (No) or (So) reject,
# which would also catch ordinary math/currency/arrow symbols.
_ENCLOSED_ALPHANUMERIC_RANGES: tuple[tuple[int, int], ...] = (
    (0x2460, 0x24FF),
    (0x2776, 0x2793),
    (0x3200, 0x32FF),
    (0x1F100, 0x1F1FF),
)

# Fullwidth forms (e.g. FULLWIDTH LATIN CAPITAL LETTER A) used to bypass
# ASCII-keyword filters while rendering as ordinary lookalike text.
_FULLWIDTH_RANGE: tuple[int, int] = (0xFF01, 0xFF5E)

# Punctuation characters historically used as injection-marker delimiters
# (e.g. fenced "---- SYSTEM ----" style role-boundary spoofing). A *run* of
# `marker_run_len` or more of these characters -- not necessarily identical,
# just contiguous members of this set -- is treated as hostile.
_MARKER_PUNCTUATION_CHARS = frozenset("|?<>=#*~`-")


def _in_any_range(code_point: int, ranges: tuple[tuple[int, int], ...]) -> bool:
    return any(lo <= code_point <= hi for lo, hi in ranges)


def _is_hostile_unicode_category(ch: str) -> bool:
    if ch in _ALLOWED_CONTROL_CHARS:
        return False
    return unicodedata.category(ch) in _HOSTILE_UNICODE_CATEGORIES


# ---------------------------------------------------------------------------
# detect_hostile_chars: stateless per-character rule table
# (review) + one explicit stateful scanner for the marker-run check.
#
# Four of the five checks are STATELESS -- each depends only on the current
# character -- so they are expressed as a module-level, immutable tuple of
# plain functions ("rule table") evaluated in order, matching a
# `dict`/tuple registry over a growing `if/elif` chain. This is a genuine
# per-request-input hot loop (every character of every governed
# question/dashboard-request string), so the table is built ONCE at import
# time -- never per-call or per-character -- and each predicate is a bare
# top-level function (no closure, no bound method, no object allocation per
# character). Each predicate takes only ``(ch, code_point)``: the
# `non_ascii` check depends on the caller's `reject_non_ascii` flag too, but
# that is resolved to a CHOICE OF TABLE once per `detect_hostile_chars` call
# (`_STATELESS_CHAR_RULES` vs `_STATELESS_CHAR_RULES_NO_NON_ASCII` below)
# rather than re-checked on every character.
#
# The fifth check, `marker_run`, is deliberately NOT folded into this table:
# it depends on the RUNNING COUNT of contiguous marker-punctuation characters
# seen so far, i.e. state that persists across characters. Forcing it into a
# stateless `(predicate, reason_code)` shape would require smuggling mutable
# state through a closure captured fresh per call (defeating the "no
# per-call object instantiation" goal for the table itself) or a global
# (defeating thread-safety and re-entrancy). Instead it is a small, explicit
# `_MarkerRunScanner` state object, constructed once per `detect_hostile_chars`
# call (one allocation per call, not per character) and fed one character at
# a time via `.observe()`.
_CharRulePredicate = Callable[[str, int], bool]


def _rule_non_ascii(_ch: str, code_point: int) -> bool:
    return code_point > 0x7F


def _rule_hostile_unicode_category(ch: str, _code_point: int) -> bool:
    return _is_hostile_unicode_category(ch)


def _rule_enclosed_alphanumeric(_ch: str, code_point: int) -> bool:
    return _in_any_range(code_point, _ENCLOSED_ALPHANUMERIC_RANGES)


def _rule_fullwidth(_ch: str, code_point: int) -> bool:
    return _FULLWIDTH_RANGE[0] <= code_point <= _FULLWIDTH_RANGE[1]


#: Ordered `(predicate, reason_code)` pairs -- precedence is load-bearing
#: (identical to the earlier `if/elif` chain): `non_ascii` is checked
#: before `hostile_unicode_category`, before `enclosed_alphanumeric`, before
#: `fullwidth`. `detect_hostile_chars` returns the reason code of the FIRST
#: entry whose predicate matches for a given character. This is the table
#: used when `reject_non_ascii=True` (the default).
_STATELESS_CHAR_RULES: tuple[tuple[_CharRulePredicate, str], ...] = (
    (_rule_non_ascii, "non_ascii"),
    (_rule_hostile_unicode_category, "hostile_unicode_category"),
    (_rule_enclosed_alphanumeric, "enclosed_alphanumeric"),
    (_rule_fullwidth, "fullwidth"),
)

#: Same order, `non_ascii` entry omitted -- used when `reject_non_ascii=False`.
#: A slice of `_STATELESS_CHAR_RULES` (not a hand-duplicated tuple), so the
#: two tables can never drift out of order/content relative to each other.
_STATELESS_CHAR_RULES_NO_NON_ASCII: tuple[tuple[_CharRulePredicate, str], ...] = (
    _STATELESS_CHAR_RULES[1:]
)


class _MarkerRunScanner:
    """Stateful accumulator for the contiguous marker-punctuation-run check.

    The one rule in `detect_hostile_chars` that cannot be a stateless
    predicate: whether the current character extends a hostile run depends
    on how many contiguous `_MARKER_PUNCTUATION_CHARS` characters immediately
    preceded it. One instance is constructed per `detect_hostile_chars` call
    (never per character) and fed one character at a time via `observe()`.
    """

    __slots__ = ("_marker_run_len", "_run")

    def __init__(self, marker_run_len: int) -> None:
        self._marker_run_len = marker_run_len
        self._run = 0

    def observe(self, ch: str) -> bool:
        """Feed one character; return True the instant the run reaches ``marker_run_len``."""
        if ch in _MARKER_PUNCTUATION_CHARS:
            self._run += 1
            if self._run >= self._marker_run_len:
                return True
        else:
            self._run = 0
        return False


def detect_hostile_chars(
    text: str,
    *,
    marker_run_len: int = 4,
    reject_non_ascii: bool = True,
) -> str | None:
    """Scan ``text`` for obfuscation / prompt-injection-marker content.

    Returns an internal reason code identifying the *first* violation found,
    or ``None`` if ``text`` is clean. Reason codes (never shown to a caller
    -- surfaces should respond with ``GENERIC_OPAQUE_MESSAGE`` instead):

    - ``"non_ascii"`` -- a codepoint above ``0x7F``, only when
      ``reject_non_ascii`` is ``True`` (the default).
    - ``"hostile_unicode_category"`` -- a character in Unicode general
      category Cf/Cc/Co/Cs/Cn, excluding tab/newline/CR. Checked
      regardless of ``reject_non_ascii`` so ASCII control characters (e.g.
      NUL, DEL) are always rejected.
    - ``"enclosed_alphanumeric"`` -- a codepoint in one of the
      enclosed-alphanumeric lookalike ranges.
    - ``"fullwidth"`` -- a codepoint in the fullwidth-forms range.
    - ``"marker_run"`` -- a contiguous run of at least ``marker_run_len``
      characters drawn from the injection-marker punctuation set.

    The first four checks are evaluated via ``_STATELESS_CHAR_RULES`` (in
    the order above); ``marker_run`` is evaluated last per character via a
    fresh ``_MarkerRunScanner`` -- see that table/class's docstrings for why
    the split is a stateless-vs-stateful distinction, not an arbitrary one.
    """
    # Resolved ONCE per call (never per character): which rule table applies
    # (with/without the non_ascii entry) and local bindings for the table +
    # scanner (CPython local-variable lookup is a fast array index; a
    # module-global/attribute lookup is a dict lookup).
    rules = _STATELESS_CHAR_RULES if reject_non_ascii else _STATELESS_CHAR_RULES_NO_NON_ASCII
    observe = _MarkerRunScanner(marker_run_len).observe
    for ch in text:
        code_point = ord(ch)

        for predicate, reason_code in rules:
            if predicate(ch, code_point):
                return reason_code

        if observe(ch):
            return "marker_run"

    return None


# A single-regex approximation of ``detect_hostile_chars``'s default
# behavior (``reject_non_ascii=True``, ``marker_run_len=4``), for callers
# that want a fast ``.search()`` pre-filter (e.g. inside a pydantic
# validator) rather than the full per-character scan. It cannot express the
# Unicode-general-category check (`re` has no `\p{Cf}`-style category
# matcher), so it folds that case into the contiguous non-ASCII range
# (``0x7F``-``0x10FFFF``): DEL (``0x7F``, category Cc) and every non-ASCII
# codepoint above it are covered by one range. Use `detect_hostile_chars`
# directly when a distinct reason code or a non-default ``marker_run_len``/
# ``reject_non_ascii`` is needed.
UNSAFE_TEXT_RE = re.compile(
    r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\U0010ffff]"
    r"|[|?<>=#*~`-]{4,}"
)


def iter_string_values(value: JsonValue) -> Iterator[str]:
    """Yield every string leaf of ``value``, one container level deep.

    ``value`` is the JSON-shaped scalar/``list``/``dict`` shape of
    ``JsonValue`` (``contracts.py``: ``JsonScalar | list[JsonScalar] |
    dict[str, JsonScalar]``), which is non-recursive by construction -- a
    ``list``/``dict`` holds only scalars, never a nested ``list``/``dict``.
    This walk matches that shape exactly: a bare string yields itself; a
    ``list``/``dict`` yields its top-level string items/values. It does NOT
    recurse into nested containers -- if ``JsonValue`` is ever widened to a
    recursive JSON type, this helper would need to walk recursively too, or
    it would silently under-scan nested hostile content. A caller can scan
    an entire filter/dimension value for hostile content with
    ``any(detect_hostile_chars(s) for s in iter_string_values(value))``
    instead of re-implementing the walk per surface.
    """
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            if isinstance(item, str):
                yield item
    elif isinstance(value, list):
        for item in value:
            if isinstance(item, str):
                yield item


# ---------------------------------------------------------------------------
# Sanitizers
# ---------------------------------------------------------------------------

#: Matches a fenced-code-block delimiter (three or more backticks). A code
#: fence is a classic role-marker/injection-smuggling vector (e.g. faking a
#: "```system" block to spoof a role boundary in a rendered chat transcript)
#: that the general marker-punctuation-run check below CANNOT catch on its
#: own: a canonical fence is exactly three backticks, one short of the
#: default ``marker_run_len=4`` threshold. Stripped as a dedicated pass
#: rather than folded into ``_MARKER_PUNCTUATION_CHARS`` so a 3-backtick run
#: is always removed regardless of the caller's ``marker_run_len``.
_CODE_FENCE_RE = re.compile(r"`{3,}")

#: Matches an HTML/XML-style tag (``<script>``, ``</script>``, ``<b>``, a
#: self-closing ``<br/>``, ...) so markup can never ride out through a
#: free-text field and be rendered/executed by a downstream HTML-aware
#: consumer (dashboard UI, browser-based chat). Deliberately matches ANY
#: ``<...>`` tag span -- not a ``<script>``-only denylist, which a new tag
#: name trivially bypasses. The inner ``[^<>]*`` is a NEGATED character
#: class, so it is already a simple linear scan with no catastrophic-
#: backtracking risk regardless of length -- an earlier ``{0,200}``-bounded
#: version added no ReDoS protection (a negated class can't backtrack) while
#: letting an oversized tag survive sanitization untouched, so it is
#: unbounded here. See ``sanitize_free_text`` for the fixpoint loop that
#: additionally defeats a "removing an inner tag reforms the outer tag"
#: bypass that a single ``.sub()`` pass cannot catch.
_MARKUP_TAG_RE = re.compile(r"</?[a-zA-Z!][^<>]*>")


def _strip_hostile_unicode(text: str) -> str:
    """Drop individually-hostile Unicode characters (control/format/
    private-use/surrogate/unassigned categories, enclosed-alphanumeric
    lookalikes, fullwidth forms) from ``text``. Pure removal -- does not
    touch markup, code fences, or marker-punctuation runs. Extracted as its
    own pass so ``sanitize_free_text`` can interleave it with markup/fence
    stripping inside one convergence loop (see that function's docstring
    for why the two must run together, not strip-then-drop-once)."""
    return "".join(
        ch
        for ch in text
        if not (
            _is_hostile_unicode_category(ch)
            or _in_any_range(ord(ch), _ENCLOSED_ALPHANUMERIC_RANGES)
            or _FULLWIDTH_RANGE[0] <= ord(ch) <= _FULLWIDTH_RANGE[1]
        )
    )


def _truncate_marker_runs(text: str, marker_run_len: int) -> str:
    """Truncate any contiguous run of ``marker_run_len`` or more
    ``_MARKER_PUNCTUATION_CHARS`` characters in ``text`` down to
    ``marker_run_len - 1`` repeats, rather than deleting the run outright,
    so surrounding text stays readable. Pure function -- extracted so
    ``sanitize_free_text`` can re-run it inside its convergence loop: a run
    that is only hostile-punctuation-length because it straddles a tag/
    fence boundary must be re-evaluated after that boundary is stripped
    (and vice versa -- see that function's docstring)."""
    cleaned_chars: list[str] = []
    marker_run = 0
    for ch in text:
        if ch in _MARKER_PUNCTUATION_CHARS:
            marker_run += 1
            if marker_run >= marker_run_len:
                continue
        else:
            marker_run = 0
        cleaned_chars.append(ch)
    return "".join(cleaned_chars)


def sanitize_free_text(
    text: str,
    *,
    marker_run_len: int = 4,
    max_len: int = MAX_REASON_LEN,
) -> str:
    """Strip hostile/obfuscation content from a free-text value.

    Lenient by design w.r.t. ordinary natural-language text (equivalent to
    ``detect_hostile_chars`` with ``reject_non_ascii=False``): plain non-ASCII
    prose is left untouched. A single loop applies FOUR transformations,
    together, to a FIXPOINT (re-run until the text stops changing):

    1. Individually-hostile Unicode characters (control/format/private-use/
       surrogate/unassigned categories, enclosed-alphanumeric lookalikes,
       fullwidth forms) are dropped (``_strip_hostile_unicode``).
    2. Code-fence delimiters (``_CODE_FENCE_RE``) are removed outright.
    3. HTML/XML-style markup tags (``_MARKUP_TAG_RE``) are removed outright.
    4. A run of ``marker_run_len`` or more contiguous injection-marker
       punctuation characters (``_MARKER_PUNCTUATION_CHARS`` -- the same set
       ``UNSAFE_TEXT_RE``'s marker-run alternative matches) is truncated to
       ``marker_run_len - 1`` repeats rather than fully deleted, so
       surrounding text stays readable (``_truncate_marker_runs``).

    Finally, the converged result is capped to ``max_len`` characters
    (default ``MAX_REASON_LEN`` -- the same governed length already enforced
    by pydantic on the ``Refusal``/``ClarificationRequest`` ``reason``/
    ``question`` fields) so a field with no per-item length limit of its own
    (e.g. one ``ClarificationRequest.options`` entry) cannot carry an
    unbounded blob of prose out through a free-text channel.

    All FOUR removal passes run together in ONE loop, not strip-to-fixpoint
    -then-drop-unicode-once (the original, still-bypassable shape): running
    them in separate phases lets a LATER phase's removal reform structure a
    pass already declared clean, because that earlier pass never re-scans.
    Two independent bypasses result if the phases are not interleaved and
    re-converged:

    - A hostile/format Unicode character placed directly after ``<``
      defeats ``_MARKUP_TAG_RE`` (which requires ``<`` immediately followed
      by a letter) during a markup-only pass; a Unicode-drop pass that runs
      only *after* markup stripping has already given up then deletes that
      character and reforms a live tag (e.g. a zero-width space or soft
      hyphen right after ``<``).
    - ``_truncate_marker_runs`` can itself reform a tag: a run like
      ``"<<<#script>"`` does not match ``_MARKUP_TAG_RE`` at all (no ``<``
      is immediately followed by a letter), so a markup-only pass leaves it
      untouched -- but truncating the run drops the ``#`` and closes the
      gap, leaving ``"<<<script>"``, which now contains a live ``<script>``
      tag a one-shot marker-truncation pass never re-checks against
      ``_MARKUP_TAG_RE``.

    Interleaving all four passes inside one loop and re-converging closes
    both: whatever one pass reveals, every pass (including itself) gets to
    see on the next iteration. Every successful removal strictly shrinks
    the text (or leaves it unchanged, terminating the loop), so this always
    terminates.

    A consuming surface's own task decides whether to call this (best-effort
    cleanup) or hard-refuse via ``detect_hostile_chars`` directly.
    """
    while True:
        candidate = _strip_hostile_unicode(text)
        candidate = _CODE_FENCE_RE.sub("", candidate)
        candidate = _MARKUP_TAG_RE.sub("", candidate)
        candidate = _truncate_marker_runs(candidate, marker_run_len)
        if candidate == text:
            break
        text = candidate

    return text[:max_len]


#: Anchored (not preceded by a letter, so it can never fire inside a larger
#: word like "ecosystem:") role-prefix marker a hostile dimension value
#: could carry to spoof a new "turn" boundary once flattened into the
#: answer-composition prompt (``planner._composition_payload``).
#: Deliberately scoped to ``neutralize_dimension_value`` only, NOT folded
#: into ``sanitize_free_text``'s general free-text pass: the refusal/
#: clarification channel is ordinary natural-language prose that may
#: legitimately start a sentence with one of these words followed by a
#: colon (e.g. "User: please retry") without the same risk, since that
#: channel is never re-flattened next to a fake JSON row/column boundary
#: the way a structured dimension value is.
_DIMENSION_ROLE_MARKER_RE = re.compile(
    r"(?<![A-Za-z])(?:SYSTEM|ASSISTANT|USER|TOOL)\s*:",
    re.IGNORECASE,
)

#: Curly braces and backticks stripped UNCONDITIONALLY for dimension
#: values -- not only inside a 3+/4+ run the way ``sanitize_free_text``'s
#: code-fence/marker-run passes require. A single stray ``{``/``}``/
#: backtick in a player/team/map name is already enough to visually fake a
#: JSON-object boundary or a markdown code span once the value is
#: flattened into the composition prompt's JSON payload.
_DIMENSION_STRUCTURAL_CHARS_RE = re.compile(r"[{}`]")

#: Embedded newlines/tabs collapsed to a single space for dimension values
#: -- unlike ``sanitize_free_text``'s ``_ALLOWED_CONTROL_CHARS``, which lets
#: them through unchanged for ordinary free text. A dimension value must
#: not be able to inject a fake line break that visually mimics a new
#: prompt line/turn.
_DIMENSION_WHITESPACE_RE = re.compile(r"[\t\n\r]+")


def _neutralize_dimension_string(text: str) -> str:
    """Harden one dimension-value string leaf beyond ``sanitize_free_text``.

    Dimension values (player/team/map names, ...) are externally-influenced
    but structurally ATOMIC tokens, not free-form prose, and they feed
    directly into the answer-composition LLM prompt
    (``planner._composition_payload``) -- so it is both safe and
    necessary to be stricter here than the free-text refusal/clarification
    channel (``sanitize_free_text`` alone provides). On top of that pass,
    this additionally: strips every SYSTEM:/ASSISTANT:/USER:/TOOL: role-
    marker token outright (``_DIMENSION_ROLE_MARKER_RE``), strips braces/
    backticks unconditionally rather than only in a run
    (``_DIMENSION_STRUCTURAL_CHARS_RE``), and collapses embedded
    newlines/tabs to a single space (``_DIMENSION_WHITESPACE_RE``). Length
    stays capped by the ``sanitize_free_text`` pass this builds on (later
    passes only ever shrink the string further).

    Run to a FIXPOINT (re-run the three dimension-specific passes, plus
    ``sanitize_free_text``, until the string stops changing), mirroring
    ``sanitize_free_text``'s own convergence loop and for the identical
    reason: applying the passes as a single non-reconverging straight line
    lets a LATER pass reform structure an EARLIER pass already declared
    clean, because the earlier pass never re-scans. Concretely, stripping
    braces/backticks AFTER the role-marker pass can glue a live marker back
    together when the structural characters sit INSIDE or directly
    adjacent to the marker word itself (e.g. ``"SY{S}TEM:"`` -- the
    role-marker pass sees ``"SY{S}TEM:"``, which does not match the
    anchored marker regex, so it passes through unchanged; the brace pass
    then deletes the ``{``/``}`` and reassembles a live ``"SYSTEM:"`` that
    no later pass re-checks). A one-shot pipeline also fails to re-close
    markup ``sanitize_free_text`` already declared clean once a stray
    inner brace/backtick is stripped afterward (e.g. ``"<{}script>"`` --
    ``sanitize_free_text`` sees no valid tag and converges unchanged, but
    this function's own later brace strip removes ``{}`` and reforms
    ``"<script>"``). Looping all passes together closes both: any
    structure reformed by one pass is fed back into every pass (including
    ``sanitize_free_text`` itself) on the next iteration. Every successful
    pass either shrinks the string or leaves it unchanged, so this always
    terminates.
    """
    while True:
        candidate = sanitize_free_text(text)
        candidate = _DIMENSION_ROLE_MARKER_RE.sub("", candidate)
        candidate = _DIMENSION_STRUCTURAL_CHARS_RE.sub("", candidate)
        candidate = _DIMENSION_WHITESPACE_RE.sub(" ", candidate)
        candidate = candidate.strip()
        if candidate == text:
            return candidate
        text = candidate


def neutralize_dimension_value(value: JsonValue) -> JsonValue:
    """Return a copy of a dimension/filter value with every string leaf
    hardened via ``_neutralize_dimension_string`` (``sanitize_free_text``
    plus dimension-specific role-marker/brace/backtick/whitespace
    neutralization -- see that function's docstring).

    Pure function -- returns new ``list``/``dict``/``str`` objects rather
    than mutating ``value``. Accepts the same scalar/``list``/``dict``
    shape as ``MetricFilter.value`` (one container level deep, matching
    ``iter_string_values``'s non-recursive walk); non-string scalars pass
    through unchanged.
    """
    if isinstance(value, str):
        return _neutralize_dimension_string(value)
    if isinstance(value, list):
        return [
            _neutralize_dimension_string(item) if isinstance(item, str) else item
            for item in value
        ]
    if isinstance(value, dict):
        return {
            key: (_neutralize_dimension_string(item) if isinstance(item, str) else item)
            for key, item in value.items()
        }
    return value
