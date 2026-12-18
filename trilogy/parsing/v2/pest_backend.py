from __future__ import annotations

import re
from bisect import bisect_right
from collections.abc import Callable

from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.parsing.v2.errors import (
    NESTING_LIMIT_MESSAGE,
    create_generic_syntax_error,
    create_syntax_error,
    detect_align_missing_and,
    detect_by_on_non_aggregate,
    detect_by_on_wrapped_aggregate,
    detect_clause_after_join,
    detect_definition_after_clause,
    detect_derivation_as_connector,
    detect_group_by,
    detect_grouping_call_shape,
    detect_import_file_path,
    detect_join_after_trailing_where,
    detect_join_comma_group,
    detect_join_missing_key,
    detect_missing_signature_semicolon,
    detect_named_function_missing_at,
    detect_paren_select_after_from,
    detect_select_distinct,
    detect_select_level_by,
    detect_star_argument,
    detect_subselect,
    detect_unparenthesized_by_expr,
    detect_unquoted_path_target,
    misplaced_join_candidate,
)
from trilogy.parsing.v2.syntax import (
    LARK_NODE_KIND,
    LARK_TOKEN_KIND,
    SyntaxDocument,
    SyntaxElement,
    SyntaxNode,
    SyntaxToken,
    SyntaxTokenKind,
)

# Lark only captures comments via PARSE_COMMENT at three positions:
#   start: ( block | show_statement | PARSE_COMMENT )*
#   block: ... PARSE_COMMENT*
#   inline_property_list: inline_property ("," PARSE_COMMENT? inline_property)* ...
# Anywhere else, COMMENT is `%ignore`d and silently dropped. Pest also drops
# comments at the grammar level, so the fused walker replicates lark's
# gobbler behavior by re-scanning source gaps and injecting synthetic COMMENT
# tokens into the nearest gobbler child or current gobbler node.
_COMMENT_GOBBLERS: frozenset[str] = frozenset(
    {"start", "block", "inline_property_list"}
)


def _scan_comments(text: str, start: int, end: int) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    pos = start
    while pos < end:
        c = text[pos]
        if c.isspace():
            pos += 1
            continue
        if c == "#" or (c == "/" and pos + 1 < end and text[pos + 1] == "/"):
            cmt_start = pos
            nl = text.find("\n", pos, end)
            cmt_end = end if nl == -1 else nl + 1
            spans.append((cmt_start, cmt_end))
            pos = cmt_end
        elif c == "/" and pos + 1 < end and text[pos + 1] == "*":
            cmt_start = pos
            close = text.find("*/", pos + 2, end)
            cmt_end = end if close == -1 else close + 2
            spans.append((cmt_start, cmt_end))
            pos = cmt_end
        else:
            pos += 1
    return spans


def _compute_line_starts(text: str) -> list[int]:
    starts = [0]
    for i, ch in enumerate(text):
        if ch == "\n":
            starts.append(i + 1)
    return starts


def _append_comment_tokens(
    dest: list[SyntaxElement],
    spans: list[tuple[int, int]],
    text: str,
    line_starts: list[int],
) -> None:
    for s, e in spans:
        line_idx = bisect_right(line_starts, s) - 1
        end_line_idx = bisect_right(line_starts, e) - 1
        dest.append(
            SyntaxToken(
                "PARSE_COMMENT",
                text[s:e],
                line_idx + 1,
                s - line_starts[line_idx] + 1,
                end_line_idx + 1,
                e - line_starts[end_line_idx] + 1,
                s,
                e,
                SyntaxTokenKind.COMMENT,
            )
        )


def _tuple_to_syntax(
    element: tuple,
    text: str,
    line_starts: list[int],
    _node_cls: type = SyntaxNode,
    _token_cls: type = SyntaxToken,
    _node_kind: dict = LARK_NODE_KIND,
    _token_kind: dict = LARK_TOKEN_KIND,
    _gobblers: frozenset = _COMMENT_GOBBLERS,
) -> SyntaxElement:
    """Single-pass walk over rust tuple output: builds `SyntaxNode`/`SyntaxToken`
    and injects comment tokens at gobbler boundaries.

    Tuple layout from `parse_trilogy_syntax_tuple`:
      node:  (name, children_tuple, line, col, end_line, end_col, start_pos, end_pos)
      token: (name, value_str,      line, col, end_line, end_col, start_pos, end_pos)
    Position fields are stored directly on SyntaxNode/SyntaxToken — there is
    no SyntaxMeta allocation. Default-arg bindings hoist class and dict
    lookups into fast locals.
    """
    name = element[0]
    second = element[1]
    if type(second) is str:
        return _token_cls(
            name,
            second,
            element[2],
            element[3],
            element[4],
            element[5],
            element[6],
            element[7],
            _token_kind.get(name),
        )

    children: list[SyntaxElement] = []
    node_start = element[6]
    node_end = element[7]
    is_gobbler = name in _gobblers
    cursor = node_start
    prev_gobbler_children: list[SyntaxElement] | None = None

    for child in second:
        cs = child[6]
        if cs > cursor:
            spans = _scan_comments(text, cursor, cs)
            if spans:
                if prev_gobbler_children is not None:
                    _append_comment_tokens(
                        prev_gobbler_children, spans, text, line_starts
                    )
                elif is_gobbler:
                    _append_comment_tokens(children, spans, text, line_starts)
        sub = _tuple_to_syntax(child, text, line_starts)
        children.append(sub)
        cursor = child[7]
        if type(child[1]) is tuple and child[0] in _gobblers:
            prev_gobbler_children = sub.children  # type: ignore[union-attr]
        else:
            prev_gobbler_children = None

    if cursor < node_end:
        trailing = _scan_comments(text, cursor, node_end)
        if trailing:
            if prev_gobbler_children is not None:
                _append_comment_tokens(
                    prev_gobbler_children, trailing, text, line_starts
                )
            elif is_gobbler:
                _append_comment_tokens(children, trailing, text, line_starts)

    return _node_cls(
        name,
        children,
        element[2],
        element[3],
        element[4],
        element[5],
        node_start,
        node_end,
        _node_kind.get(name),
    )


_PEST_ERROR_POS_RE = re.compile(r"-->\s*(\d+):(\d+)")


def _pest_error_char_pos(raw_error: str, text: str) -> int:
    m = _PEST_ERROR_POS_RE.search(raw_error)
    if not m:
        return 0
    line = int(m.group(1))
    col = int(m.group(2))
    pos = 0
    for _ in range(line - 1):
        nl = text.find("\n", pos)
        if nl < 0:
            return len(text)
        pos = nl + 1
    return min(pos + col - 1, len(text))


def _pest_parses(text: str) -> bool:
    from _preql_import_resolver import parse_trilogy_syntax_tuple

    try:
        parse_trilogy_syntax_tuple(text)
        return True
    except ValueError:
        return False


_Detector = Callable[[str, int], int | None]


def _detect_unparenthesized_by(text: str, pos: int) -> int | None:
    return detect_unparenthesized_by_expr(text, pos, _pest_parses)


# Tried in order. 229 leads: it is the most specific, and pest reports it as a
# bare `expected IMPORT_DOT` on the path's first segment.
_SHAPE_DETECTORS: tuple[tuple[int, _Detector], ...] = (
    (229, detect_import_file_path),
    (232, detect_unquoted_path_target),
    (235, detect_grouping_call_shape),
    (233, detect_select_level_by),
    (211, _detect_unparenthesized_by),
    (212, detect_by_on_wrapped_aggregate),
    (213, detect_by_on_non_aggregate),
    (223, detect_star_argument),
    (227, detect_named_function_missing_at),
    (224, detect_select_distinct),
    (228, detect_paren_select_after_from),
    (102, detect_subselect),
    (103, detect_group_by),
    (104, detect_definition_after_clause),
    (105, detect_derivation_as_connector),
    (220, detect_clause_after_join),
    (231, detect_join_after_trailing_where),
)

_JOIN_KEY_DETECTORS: tuple[tuple[int, _Detector], ...] = (
    (225, detect_join_missing_key),
    (221, detect_align_missing_and),
)


def _first_detected(
    detectors: tuple[tuple[int, _Detector], ...], text: str, pos: int
) -> InvalidSyntaxException | None:
    for code, detect in detectors:
        found = detect(text, pos)
        if found is not None:
            return create_syntax_error(code, found, text)
    return None


def _diagnose_leading_from(text: str, pos: int) -> InvalidSyntaxException | None:
    if text[pos : pos + 4].upper() != "FROM":
        return None
    trailing = text[pos + 4 : pos + 5]
    if not trailing or not (trailing.isalnum() or trailing == "_"):
        return create_syntax_error(101, pos, text)
    return None


def _diagnose_misplaced_join(text: str, pos: int) -> InvalidSyntaxException | None:
    # 226: a well-formed join in the wrong place; a malformed key falls to 225.
    misplaced = misplaced_join_candidate(text, pos)
    if misplaced is not None and _pest_parses(
        f"select 1 as trilogy_join_probe {misplaced[1]};"
    ):
        return create_syntax_error(226, misplaced[0], text)
    return None


def _diagnose_missing_terminator(text: str, pos: int) -> InvalidSyntaxException | None:
    # 202, hoisted above 225: `detect_join_missing_key` cannot rule out an
    # unterminated post-select join. EOF-gated and append-probe-confirmed, so
    # it cannot mask a mid-stream failure.
    if text[pos:].strip() == "" and _pest_parses(text + ";"):
        return create_syntax_error(202, pos, text)
    return None


def _diagnose_signature_semicolon(text: str, pos: int) -> InvalidSyntaxException | None:
    # 222: confirm by terminating the PREFIX only. A second, downstream error
    # (e.g. a bad consuming `select`) would defeat a whole-file reparse and
    # leave the raw pest error, a caret inside `-> (...)` reading as "add a
    # data_type".
    sig_pos = detect_missing_signature_semicolon(text, pos)
    if sig_pos is not None and _pest_parses(text[:sig_pos] + ";"):
        return create_syntax_error(222, sig_pos, text)
    return None


def _diagnose_missing_alias(text: str, pos: int) -> InvalidSyntaxException | None:
    # 201: truncate and commit a probe alias, mirroring lark's AS + IDENTIFIER
    # feed. Inserting instead over-rejects chained aliases (`SELECT a b c`).
    if _pest_parses(text[:pos] + "as trilogy_alias_probe;"):
        return create_syntax_error(201, pos, text)
    return None


def _diagnose_missing_arrow(text: str, pos: int) -> InvalidSyntaxException | None:
    if _derivation_missing_arrow(text, pos):
        return create_syntax_error(203, pos, text)
    return None


def _diagnose_pest_error(text: str, raw_error: str) -> InvalidSyntaxException:
    # Replicates lark's rich error codes via source-level fixup probes: pest
    # has no interactive-parser recovery, so mutate the source and reparse.
    pos = _pest_error_char_pos(raw_error, text)
    return (
        _diagnose_leading_from(text, pos)
        or _first_detected(_SHAPE_DETECTORS, text, pos)
        or _diagnose_misplaced_join(text, pos)
        or _first_detected(((230, detect_join_comma_group),), text, pos)
        or _diagnose_missing_terminator(text, pos)
        or _first_detected(_JOIN_KEY_DETECTORS, text, pos)
        or _diagnose_signature_semicolon(text, pos)
        or _diagnose_missing_alias(text, pos)
        or _diagnose_missing_arrow(text, pos)
        or create_generic_syntax_error(raw_error, pos, text)
    )


_DERIVATION_HEAD_RE = re.compile(
    r"\b(auto|metric|property|rowset)\s+[A-Za-z_][\w.]*\s*$",
    re.IGNORECASE,
)


def _derivation_missing_arrow(text: str, pos: int) -> bool:
    """Pest reports the error column slightly before the missing arrow's
    position (often at the identifier or its trailing space), so scan the
    line up to and PAST pos to find a `<keyword> <name>` head, then probe."""
    line_end = text.find("\n", pos)
    if line_end == -1:
        line_end = len(text)
    match = _DERIVATION_HEAD_RE.search(text[:line_end])
    if not match:
        return False
    # rowset/with take a select; the others take an expression.
    rhs = " <- select 1 as one;\n" if match.group(1).lower() == "rowset" else " <- 1;\n"
    return _pest_parses(text[:line_end] + rhs + text[line_end:])


def parse_pest(text: str) -> SyntaxDocument:
    # Pest parse failures arrive as pyo3 ValueError; we normalize them here and run
    # the rich-error probe so users see the same 101/201/202 codes as under lark.
    from _preql_import_resolver import parse_trilogy_syntax_tuple

    try:
        tree = parse_trilogy_syntax_tuple(text)
    except ValueError as e:
        raw = str(e)
        if NESTING_LIMIT_MESSAGE in raw:
            pos = _pest_error_char_pos(raw, text)
            raise create_syntax_error(234, pos, text) from e
        raise _diagnose_pest_error(text, raw) from e
    line_starts = _compute_line_starts(text)
    syntax = _tuple_to_syntax(tree, text, line_starts)
    if not isinstance(syntax, SyntaxNode):
        raise InvalidSyntaxException("pest root element is not a SyntaxNode")
    return SyntaxDocument(text=text, tree=syntax)
