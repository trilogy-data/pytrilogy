from __future__ import annotations

from collections.abc import Callable
from os.path import dirname, join
from re import IGNORECASE
from typing import TYPE_CHECKING, cast

from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.parsing.v2.errors import (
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
)
from trilogy.utility import safe_open

if TYPE_CHECKING:
    from lark import Lark, Token, Tree
    from lark.exceptions import UnexpectedToken

_PARSER: Lark | None = None


def syntax_from_parser(element: Tree[Token] | Token) -> SyntaxElement:
    # lark's Token subclasses str, which keeps lark itself off the import path.
    if isinstance(element, str):
        return SyntaxToken(
            element.type,
            element.value,
            element.line,
            element.column,
            element.end_line,
            element.end_column,
            element.start_pos,
            element.end_pos,
            LARK_TOKEN_KIND.get(element.type),
        )
    meta = element.meta
    return SyntaxNode(
        element.data,
        [syntax_from_parser(child) for child in element.children],
        None if meta.empty else meta.line,
        None if meta.empty else meta.column,
        None if meta.empty else meta.end_line,
        None if meta.empty else meta.end_column,
        None if meta.empty else meta.start_pos,
        None if meta.empty else meta.end_pos,
        LARK_NODE_KIND.get(element.data),
    )


def syntax_document_from_parser(text: str, tree: Tree[Token]) -> SyntaxDocument:
    return SyntaxDocument(text=text, tree=cast(SyntaxNode, syntax_from_parser(tree)))


def _grammar_path() -> str:
    return join(dirname(dirname(__file__)), "trilogy.lark")


def _get_parser() -> Lark:
    global _PARSER
    if _PARSER is None:
        from lark import Lark

        with safe_open(_grammar_path()) as f:
            _PARSER = Lark(
                f.read(),
                start="start",
                propagate_positions=True,
                g_regex_flags=IGNORECASE,
                parser="lalr",
                cache=True,
            )
    return _PARSER


def parse_lark(text: str) -> SyntaxDocument:
    from lark.exceptions import (
        UnexpectedCharacters,
        UnexpectedEOF,
        UnexpectedInput,
        UnexpectedToken,
    )

    try:
        return syntax_document_from_parser(text=text, tree=_get_parser().parse(text))
    except UnexpectedToken as e:
        _handle_unexpected_token(e, text)
        raise  # unreachable — _handle_unexpected_token always raises
    except (UnexpectedCharacters, UnexpectedEOF, UnexpectedInput) as e:
        raise create_generic_syntax_error(str(e), e.pos_in_stream or 0, text) from e


def _lark_parses(text: str) -> bool:
    try:
        _get_parser().parse(text)
        return True
    except Exception:
        return False


_Detector = Callable[[str, int], int | None]


def _detect_unparenthesized_by(text: str, pos: int) -> int | None:
    return detect_unparenthesized_by_expr(text, pos, _lark_parses)


# Tried in order before the derivation-arrow check. 229 leads: it is the most
# specific, and the raw error names IMPORT_DOT, the *leading* relative-dot
# token, which reads as "add dots at the front".
_SHAPE_DETECTORS: tuple[tuple[int, _Detector], ...] = (
    (229, detect_import_file_path),
    (232, detect_unquoted_path_target),
    (235, detect_grouping_call_shape),
)

_CLAUSE_DETECTORS: tuple[tuple[int, _Detector], ...] = (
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


def _diagnose_leading_from(
    e: UnexpectedToken, text: str, pos: int
) -> InvalidSyntaxException | None:
    parsed_tokens = [x.value for x in e.token_history if x] if e.token_history else []
    if parsed_tokens == ["FROM"]:
        return create_syntax_error(101, pos, text)
    return None


def _diagnose_derivation_arrow(
    e: UnexpectedToken, text: str, pos: int
) -> InvalidSyntaxException | None:
    # `__ANON_0` is Lark's auto-name for the inline "<-" literal, only expected
    # in a derivation context (auto/property/metric/rowset NAME) that stopped
    # before the arrow + expression.
    if "__ANON_0" not in e.expected:
        return None
    as_pos = detect_derivation_as_connector(text, pos)
    if as_pos is not None:
        return create_syntax_error(105, as_pos, text)
    return create_syntax_error(203, pos, text)


def _diagnose_misplaced_join(text: str, pos: int) -> InvalidSyntaxException | None:
    # 226: a well-formed join in the wrong place; a malformed key falls to 225.
    misplaced = misplaced_join_candidate(text, pos)
    if misplaced is not None and _lark_parses(
        f"select 1 as trilogy_join_probe {misplaced[1]};"
    ):
        return create_syntax_error(226, misplaced[0], text)
    return None


def _last_token_end(e: UnexpectedToken, pos: int) -> int:
    state = e.interactive_parser.lexer_thread.state
    if state and state.last_token:
        return state.last_token.end_pos or pos
    return pos


def _diagnose_missing_terminator(
    e: UnexpectedToken, text: str, pos: int
) -> InvalidSyntaxException | None:
    # 202, hoisted above 225: `detect_join_missing_key` cannot rule out an
    # unterminated post-select join. Gated on `$END` and confirmed by feeding
    # the terminator, so it cannot mask a mid-stream failure.
    from lark import Token
    from lark.exceptions import UnexpectedToken as _UnexpectedToken

    state = e.interactive_parser.lexer_thread.state
    if not (state and state.last_token) or e.token.type != "$END":
        return None
    try:
        e.interactive_parser.feed_token(Token("_TERMINATOR", ";"))
    except _UnexpectedToken:
        return None
    return create_syntax_error(202, _last_token_end(e, pos), text)


def _diagnose_signature_semicolon(text: str, pos: int) -> InvalidSyntaxException | None:
    # 222: confirm by terminating the PREFIX only; a second, downstream error
    # would defeat a whole-file reparse. (See the pest_backend 222 note.)
    sig_pos = detect_missing_signature_semicolon(text, pos)
    if sig_pos is not None and _lark_parses(text[:sig_pos] + ";"):
        return create_syntax_error(222, sig_pos, text)
    return None


def _diagnose_missing_alias(
    e: UnexpectedToken, text: str, pos: int
) -> InvalidSyntaxException | None:
    from lark import Token
    from lark.exceptions import UnexpectedToken as _UnexpectedToken

    try:
        e.interactive_parser.feed_token(Token("AS", "AS"))
        new_pos = _last_token_end(e, pos)
        e.interactive_parser.feed_token(Token("IDENTIFIER", e.token.value))
    except _UnexpectedToken:
        return None
    return create_syntax_error(201, new_pos, text)


def _handle_unexpected_token(e: UnexpectedToken, text: str) -> None:
    pos = e.pos_in_stream or 0
    raise (
        _diagnose_leading_from(e, text, pos)
        or _first_detected(_SHAPE_DETECTORS, text, pos)
        or _diagnose_derivation_arrow(e, text, pos)
        or _first_detected(_CLAUSE_DETECTORS, text, pos)
        or _diagnose_misplaced_join(text, pos)
        or _first_detected(((230, detect_join_comma_group),), text, pos)
        or _diagnose_missing_terminator(e, text, pos)
        or _first_detected(_JOIN_KEY_DETECTORS, text, pos)
        or _diagnose_signature_semicolon(text, pos)
        or _diagnose_missing_alias(e, text, pos)
        or create_generic_syntax_error(str(e), pos, text)
    )
