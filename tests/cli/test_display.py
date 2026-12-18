import importlib
import io
import re
import sys
from contextlib import contextmanager
from datetime import timedelta
from io import StringIO

import pytest

from trilogy.scripts import display, display_core

RICH_AVAILABLE = False
if importlib.util.find_spec("rich") is not None:
    RICH_AVAILABLE = True


def strip_ansi(text):
    """Remove ANSI escape sequences from text."""
    ansi_escape = re.compile(r"\x1b\[[0-9;]*m")
    return ansi_escape.sub("", text)


@pytest.mark.skipif(not RICH_AVAILABLE, reason="Rich library not available")
def test_rich_available():
    """Test Rich availability functionality - only runs when Rich is available."""
    assert display.is_rich_available() is True
    with display.set_rich_mode(False):
        assert display.is_rich_available() is False
    assert display.is_rich_available() is True
    with display.set_rich_mode(True):
        assert display.is_rich_available() is True
    assert display.is_rich_available() is True
    display_core.RICH_AVAILABLE = False
    assert display.is_rich_available() is False
    with display.set_rich_mode(True):
        assert display.is_rich_available() is True
    assert display.is_rich_available() is False
    with display.set_rich_mode(False):
        assert display.is_rich_available() is False
    assert display.is_rich_available() is False
    display_core.RICH_AVAILABLE = True


@pytest.fixture(params=[True, False], ids=["rich_enabled", "rich_disabled"])
def rich_mode(request):
    """
    Parameterized fixture that runs each test with Rich enabled and disabled.
    When Rich is not available, only runs with rich_disabled.

    Args:
        request.param: True for Rich enabled, False for Rich disabled

    Yields:
        bool: Actual Rich mode state (may differ from request if Rich unavailable)
    """
    # Skip Rich enabled tests if Rich is not available
    if request.param and not RICH_AVAILABLE:
        pytest.skip("Rich library not available, skipping rich_enabled test")

    # Store original state
    original_state = display.is_rich_available()

    # Attempt to set the Rich mode using dynamic switching
    display.set_rich_mode(request.param)

    yield request.param

    # Cleanup: restore original state
    display.set_rich_mode(original_state)


@contextmanager
def capture_all_output():
    """Capture both stdout and stderr to catch all possible output."""
    old_stdout = sys.stdout
    old_stderr = sys.stderr
    stdout_capture = StringIO()
    stderr_capture = StringIO()

    try:
        sys.stdout = stdout_capture
        sys.stderr = stderr_capture
        yield stdout_capture, stderr_capture
    finally:
        sys.stdout = old_stdout
        sys.stderr = old_stderr


@contextmanager
def capture_rich_console_output():
    """Create a Rich console that captures to a StringIO buffer."""
    if display.is_rich_available() and RICH_AVAILABLE:
        from rich.console import Console

        # Create a console that writes to a string buffer. `no_color=False`
        # overrides an ambient NO_COLOR: rich honours that env var by stripping
        # colour while keeping bold, which collapses success/warning/error to
        # the same bytes and makes the styling assertions depend on whoever's
        # shell is running the suite.
        output_buffer = StringIO()
        test_console = Console(
            file=output_buffer, force_terminal=True, width=80, no_color=False
        )

        # Patch both consoles so print_info AND print_error/print_warning
        # land in the same buffer for assertion (the production split is
        # stdout vs stderr; the test only cares about the rendered text).
        original_console = display_core.console
        original_error_console = display_core.error_console
        display_core.console = test_console
        display_core.error_console = test_console

        try:
            yield output_buffer
        finally:
            display_core.console = original_console
            display_core.error_console = original_error_console
    else:
        # If Rich isn't available, just use regular output capture
        with capture_all_output() as (stdout, _stderr):
            yield stdout


class TestPrintFunctions:
    """Test all print functions in both Rich and fallback modes."""

    def test_print_success(self, rich_mode):
        """Test print_success outputs correctly in both modes."""
        message = "Test success message"

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_success(message)
                captured = output.getvalue()
                assert message in captured
                # Rich output should contain ANSI escape codes for styling
                assert "\x1b[" in captured  # ANSI escape sequence for color
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_success(message)
                captured = stdout.getvalue() + stderr.getvalue()
                assert message in captured

    def test_print_info(self, rich_mode):
        """Test print_info outputs correctly in both modes."""
        message = "Test info message"

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_info(message)
                captured = output.getvalue()
                assert message in captured
                assert "\x1b[" in captured  # Should have color codes
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_info(message)
                captured = stdout.getvalue() + stderr.getvalue()
                assert message in captured

    def test_print_warning(self, rich_mode):
        """Test print_warning outputs correctly in both modes."""
        message = "Test warning message"

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_warning(message)
                captured = output.getvalue()
                assert message in captured
                assert "\x1b[" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_warning(message)
                captured = stdout.getvalue() + stderr.getvalue()
                assert message in captured

    def test_print_error(self, rich_mode):
        """Test print_error outputs correctly in both modes."""
        message = "Test error message"

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_error(message)
                captured = output.getvalue()
                assert message in captured
                assert "\x1b[" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_error(message)
                captured = stdout.getvalue() + stderr.getvalue()
                assert message in captured

    def test_print_header(self, rich_mode):
        """Test print_header outputs correctly in both modes."""
        message = "Test header message"

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_header(message)
                captured = output.getvalue()
                assert message in captured
                assert "\x1b[" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_header(message)
                captured = stdout.getvalue() + stderr.getvalue()
                assert message in captured

    def test_different_styles_produce_different_output(self, rich_mode):
        """Test that different print functions produce visibly different output."""
        if not rich_mode or not RICH_AVAILABLE:
            pytest.skip(
                "Rich styling test only meaningful when Rich is available and enabled"
            )

        message = "Same message"

        with capture_rich_console_output() as output:
            display.print_success(message)
            success_output = output.getvalue()

        with capture_rich_console_output() as output:
            display.print_error(message)
            error_output = output.getvalue()

        with capture_rich_console_output() as output:
            display.print_warning(message)
            warning_output = output.getvalue()

        # All should contain the message
        assert message in success_output
        assert message in error_output
        assert message in warning_output

        # But the styling should be different (different ANSI codes)
        assert success_output != error_output
        assert success_output != warning_output
        assert error_output != warning_output


class TestUtilityFunctions:
    """Test utility functions."""

    def test_format_duration_milliseconds(self, rich_mode):
        """Test duration formatting for milliseconds."""
        duration = timedelta(milliseconds=500)
        result = display.format_duration(duration)
        assert result == "500ms"

    def test_format_duration_seconds(self, rich_mode):
        """Test duration formatting for seconds."""
        duration = timedelta(seconds=2.5)
        result = display.format_duration(duration)
        assert result == "2.50s"

    def test_format_duration_minutes(self, rich_mode):
        """Test duration formatting for minutes."""
        duration = timedelta(seconds=125.75)
        result = display.format_duration(duration)
        assert result == "2m 5.75s"

    def test_is_rich_available_reflects_mode(self, rich_mode):
        """Test that is_rich_available reflects the current mode."""
        expected = rich_mode and RICH_AVAILABLE
        assert display.is_rich_available() == expected


class TestDisplayFunctions:
    """Test display functions in both modes."""

    def test_show_execution_info(self, rich_mode):
        """Test show_execution_info display outputs correctly."""
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_info(
                    input_type="file",
                    input_name="test.sql",
                    dialect="postgresql",
                    debug=True,
                )
                captured = output.getvalue()
                assert "test.sql" in captured
                assert "postgresql" in captured
                assert "Debug" in captured
                # Rich output should have box drawing characters for panels
                assert any(
                    char in captured
                    for char in ["┌", "│", "┐", "└", "┘", "╭", "╮", "╯", "╰"]
                )
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_info(
                    input_type="file",
                    input_name="test.sql",
                    dialect="postgresql",
                    debug=True,
                )
                captured = stdout.getvalue() + stderr.getvalue()
                assert "test.sql" in captured
                assert "postgresql" in captured
                assert "Debug" in captured

    def test_show_environment_params_with_params(self, rich_mode):
        """Test show_environment_params with parameters."""
        env_params = {"key1": "value1", "key2": "value2"}

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_environment_params(env_params)
                captured = output.getvalue()
                assert "Environment parameters" in captured
                assert "key1" in captured
                assert "value1" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_environment_params(env_params)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Environment parameters" in captured
                assert "key1" in captured

    def test_show_environment_params_empty(self, rich_mode):
        """Test show_environment_params with empty dict."""
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_environment_params({})
                captured = output.getvalue()
                assert captured.strip() == ""  # Should be empty
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_environment_params({})
                captured = stdout.getvalue() + stderr.getvalue()
                assert captured.strip() == ""  # Should be empty

    def test_show_debug_mode(self, rich_mode):
        """Test show_debug_mode display."""
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_debug_mode()
                captured = output.getvalue()
                assert "Debug mode enabled" in captured
                # Should have panel formatting
                assert any(
                    char in captured
                    for char in ["┌", "│", "┐", "└", "┘", "╭", "╮", "╯", "╰"]
                )
        else:
            # Fallback mode doesn't implement this function - skip test
            pytest.skip("show_debug_mode not implemented in fallback mode")

    def test_show_statement_type(self, rich_mode):
        """Test show_statement_type with different configurations."""
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_statement_type(idx=0, total=3, statement_type="SELECT")
                captured = output.getvalue()
                assert "Statement" in captured
                assert "SELECT" in captured
                assert "\x1b[" in captured  # Should have styling
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_statement_type(idx=0, total=3, statement_type="SELECT")
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Statement 1/3" in captured
                assert "SELECT" in captured


class TestProgressAndExecution:
    """Test progress and execution display functions."""

    def test_show_execution_start(self, rich_mode):
        """Test show_execution_start with different statement counts."""
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_start(1)
                captured = output.getvalue()
                assert "1 statement" in strip_ansi(captured)
                assert "\x1b[" in captured  # Bold formatting

            with capture_rich_console_output() as output:
                display.show_execution_start(5)
                captured = output.getvalue()
                assert "5 statements" in strip_ansi(captured)
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_start(1)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "1 statement" in captured

            with capture_all_output() as (stdout, stderr):
                display.show_execution_start(5)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "5 statements" in captured

    def test_show_statement_result_success_with_results(self, rich_mode):
        """Test show_statement_result for successful execution with results."""
        duration = timedelta(seconds=1.5)

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_statement_result(
                    idx=0, total=2, duration=duration, has_results=True, error=None
                )
                captured = output.getvalue()
                assert "Statement 1/2" in strip_ansi(captured)
                assert "Results" in strip_ansi(captured)
                assert "1.50s" in strip_ansi(captured)
                assert "\x1b[" in captured  # Styling
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_statement_result(
                    idx=0, total=2, duration=duration, has_results=True, error=None
                )
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Statement 1/2" in captured
                assert "1.50s" in captured

    def test_show_statement_result_success_no_results(self, rich_mode):
        """Test show_statement_result for successful execution without results."""
        duration = timedelta(seconds=0.8)

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_statement_result(
                    idx=1, total=2, duration=duration, has_results=False, error=None
                )
                captured = output.getvalue()
                assert "Statement 2/2" in strip_ansi(captured)
                assert "completed" in strip_ansi(captured)
                assert "800ms" in strip_ansi(captured)
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_statement_result(
                    idx=1, total=2, duration=duration, has_results=False, error=None
                )
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Statement 2/2" in captured
                assert "completed" in captured
                assert "800ms" in captured

    def test_show_statement_result_error(self, rich_mode):
        """Test show_statement_result for failed execution."""
        duration = timedelta(seconds=0.1)

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_statement_result(
                    idx=0,
                    total=1,
                    duration=duration,
                    has_results=False,
                    error="Syntax error near 'SELECT'",
                    exception_type=ValueError,
                )
                captured = output.getvalue()
                assert "Statement 1" in strip_ansi(captured)
                assert "failed" in strip_ansi(captured)
                assert "Syntax error near 'SELECT'" not in strip_ansi(captured)
                assert "\x1b[" in captured  # Error styling
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_statement_result(
                    idx=0,
                    total=1,
                    duration=duration,
                    has_results=False,
                    error="Syntax error near 'SELECT'",
                    exception_type=ValueError,
                )
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Statement 1" in captured
                assert "failed" in captured
                assert "Syntax error near 'SELECT'" not in captured

    def test_show_execution_summary(self, rich_mode):
        """Test show_execution_summary."""
        total_duration = timedelta(seconds=10.5)

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_summary(3, total_duration, True)
                captured = output.getvalue()
                assert "Execution Complete" in captured
                assert "10.50s" in captured
                assert "3" in captured
                # Should have panel formatting
                assert any(
                    char in captured
                    for char in ["┌", "│", "┐", "└", "┘", "╭", "╮", "╯", "╰"]
                )
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_summary(3, total_duration, True)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Statements: 3" in captured
                assert "10.50s" in captured

    def test_show_formatting_result(self, rich_mode):
        """Test show_formatting_result."""
        duration = timedelta(seconds=2.3)

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_formatting_result(num_queries=5, duration=duration)
                captured = output.getvalue()
                assert "5" in captured
                assert "2.30s" in strip_ansi(captured)
                assert "\x1b[" in captured  # Should have styling
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_formatting_result(num_queries=5, duration=duration)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "5 statements" in captured
                assert "2.30s" in captured


class TestResultsTable:
    """Test results table functionality."""

    def test_print_results_table_no_results(self, rich_mode):
        results = display.ResultSet(rows=[], columns=["col1", "col2"])
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_results_table(results)
                captured = output.getvalue()
                assert "No results returned" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_results_table(results)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Install rich for prettier table output" in captured
                assert "col1, col2" in captured

    def test_print_results_table_with_results(self, rich_mode):
        """Test print_results_table with actual data."""

        results = display.ResultSet(
            rows=[
                ("value1", "value2"),
                ("value3", None),
                ("value4", "value5"),
            ],
            columns=["column1", "column2"],
        )
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_results_table(results)
                captured = output.getvalue()
                assert "value1" in captured
                assert "value2" in captured
                assert "value3" in captured
                assert "column1" in captured
                assert "column2" in captured
                # Rich tables have box drawing characters
                assert any(
                    char in captured
                    for char in ["┌", "│", "┐", "└", "┘", "─", "┼", "├", "┤"]
                )
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_results_table(results)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Install rich for prettier table output" in captured
                assert "column1, column2" in captured
                assert "value1" in captured
                assert "---" in captured  # Separator

    def test_print_results_table_large_dataset(self, rich_mode):
        """Truncation now middle-truncates: head + ellipsis + tail, with a
        footer reporting displayed-vs-total. Lets the agent confirm result
        size without bumping --displayed-rows looking for a tail that may
        not exist."""

        large_results = [(f"row{i}", f"data{i}") for i in range(100)]

        results = display.ResultSet(rows=large_results, columns=["col1", "col2"])
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_results_table(results)
                captured = strip_ansi(output.getvalue())
                # Footer reports the real total.
                assert "50 of 100 rows shown" in captured
                # Middle truncation keeps both head (row0) and tail (row99).
                assert "row0" in captured
                assert "row99" in captured
                # And drops a middle row.
                assert "row50" not in captured
                # Box drawing characters for table
                assert any(char in captured for char in ["┌", "│", "┐", "└", "┘", "─"])
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_results_table(results)
                captured = stdout.getvalue() + stderr.getvalue()
                # Fallback path also middle-truncates and reports the total.
                assert "row0" in captured
                assert "row99" in captured
                assert "row50" not in captured
                assert "50 of 100 rows shown" in captured


class TestResultsFooter:
    """Footer line under every result table — displayed vs. total rows."""

    def test_footer_shows_exact_count_when_no_truncation(self, rich_mode):
        small_results = [(f"r{i}",) for i in range(5)]
        results = display.ResultSet(rows=small_results, columns=["x"])
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_results_table(results, row_limit=10)
                captured = strip_ansi(output.getvalue())
                assert "5 row(s)" in captured
                # No middle-truncation footer wording.
                assert "rows shown" not in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_results_table(results, row_limit=10)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "5 row(s)" in captured

    def test_footer_warns_when_fetch_ceiling_hit(self, rich_mode, monkeypatch):
        """When the result set hits the fetch ceiling, a loud warning fires
        so the caller knows the total is approximate (>= ceiling)."""
        import trilogy.scripts.display_core as core_mod

        monkeypatch.setattr(core_mod, "DISPLAY_FETCH_CEILING", 20)
        # 20 rows = ceiling; we report ">= 20" not "= 20".
        results = display.ResultSet(rows=[(f"r{i}",) for i in range(20)], columns=["x"])
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_results_table(results, row_limit=4)
                captured = strip_ansi(output.getvalue())
                assert "WARNING" in captured
                assert "fetch ceiling" in captured
                assert "20+" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_results_table(results, row_limit=4)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "WARNING" in captured
                assert "fetch ceiling" in captured


class TestContextManagers:
    """Test context managers with actual output."""

    def test_with_status_context_manager(self, rich_mode):
        """Test with_status as context manager."""
        if rich_mode and RICH_AVAILABLE:
            with (
                capture_rich_console_output(),
                display.with_status("Testing operation"),
            ):
                pass
                # Rich status doesn't write to output until completion
                # But we can test it doesn't crash
        else:
            with capture_all_output() as (stdout, stderr):
                with display.with_status("Testing operation"):
                    pass
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Testing operation" in captured

    def test_with_status_exception_handling(self, rich_mode):
        """Test with_status handles exceptions properly."""
        try:
            with display.with_status("Operation with error"):
                raise ValueError("Test exception")
        except ValueError:
            pass  # Expected
        # Main test is that no additional exceptions are raised


class TestDynamicSwitching:
    """Test dynamic mode switching functionality with actual output validation."""

    @pytest.mark.skipif(not RICH_AVAILABLE, reason="Rich library not available")
    def test_mode_switching_changes_output_behavior(self):
        """Test that mode switching actually changes output behavior."""
        original_state = display.is_rich_available()
        message = "Test message"

        try:
            # Test fallback mode output
            display.set_rich_mode(False)
            with capture_all_output() as (stdout, stderr):
                display.print_success(message)
                fallback_output = stdout.getvalue() + stderr.getvalue()

            # Test Rich mode output (if available)
            display.set_rich_mode(True)
            if display.is_rich_available():
                with capture_rich_console_output() as output:
                    display.print_success(message)
                    rich_output = output.getvalue()

                # Both should contain the message but be formatted differently
                assert message in fallback_output
                assert message in rich_output

                # Rich output should have ANSI codes, fallback might not (depends on click)
                # At minimum, they should be different if Rich adds any formatting
                if "\x1b[" in rich_output:
                    assert rich_output != fallback_output
        finally:
            # Restore original state
            display.set_rich_mode(original_state)


class TestActualFormattingDifferences:
    """Test that Rich and fallback modes actually produce different formatted output."""

    def test_panel_vs_plain_output(self, rich_mode):
        """Test that Rich panels look different from fallback output."""
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_info(
                    input_type="file",
                    input_name="test.sql",
                    dialect="postgresql",
                    debug=False,
                )
                rich_output = output.getvalue()

                # Rich should have box drawing characters
                has_box_chars = any(
                    char in repr(rich_output)
                    for char in ["┌", "|", "┐", "└", "┘", "╭", "╮", "╯", "╰"]
                )
                assert (
                    has_box_chars
                ), f"Expected box drawing characters in Rich output: {rich_output!r}"
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_info(
                    input_type="file",
                    input_name="test.sql",
                    dialect="postgresql",
                    debug=False,
                )
                fallback_output = stdout.getvalue() + stderr.getvalue()

                # Fallback should not have box drawing characters
                has_box_chars = any(
                    char in fallback_output
                    for char in ["┌", "│", "┐", "└", "┘", "╭", "╮", "╯", "╰"]
                )
                assert (
                    not has_box_chars
                ), f"Did not expect box drawing characters in fallback output: {fallback_output!r}"

    def test_table_vs_plain_list_output(self, rich_mode):
        """Test that Rich tables look different from fallback output."""

        query = display.ResultSet(
            rows=[("Alice", 30), ("Bob", 25)], columns=["name", "age"]
        )

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.print_results_table(query)
                rich_output = output.getvalue()

                # Rich tables should have table formatting characters
                has_table_chars = any(
                    char in repr(rich_output)
                    for char in ["┌", "│", "┐", "└", "┘", "─", "┼", "├", "┤"]
                )
                assert (
                    has_table_chars
                ), f"Expected table characters in Rich output: {rich_output!r}"
        else:
            with capture_all_output() as (stdout, stderr):
                display.print_results_table(query)
                fallback_output = stdout.getvalue() + stderr.getvalue()

                # Fallback should have comma-separated headers and simple tuples
                assert "name, age" in fallback_output
                assert "Alice" in fallback_output
                assert "---" in fallback_output  # Simple separator

                # Should not have table drawing characters
                has_table_chars = any(
                    char in fallback_output
                    for char in ["┌", "│", "┐", "└", "┘", "─", "┼", "├", "┤"]
                )
                assert (
                    not has_table_chars
                ), f"Did not expect table characters in fallback output: {fallback_output!r}"


class TestShowWatermarks:
    """Test show_watermarks in both Rich and fallback modes."""

    def _make_watermarks(self):
        from datetime import datetime

        from trilogy.core.models.datasource.freshness import UpdateKey, UpdateKeyType
        from trilogy.execution.state.watermarks import DatasourceWatermark

        return {
            "source_a": DatasourceWatermark(
                keys={
                    "ts_field": UpdateKey(
                        concept_name="ts_field",
                        type=UpdateKeyType.UPDATE_TIME,
                        value=datetime(2026, 1, 1),
                    )
                }
            ),
            "source_b": DatasourceWatermark(keys={}),
        }

    def _make_env_max(self):
        from datetime import datetime

        from trilogy.core.models.datasource.freshness import UpdateKey, UpdateKeyType

        return {
            "ts_field": UpdateKey(
                concept_name="ts_field",
                type=UpdateKeyType.INCREMENTAL_KEY,
                value=datetime(2026, 3, 1),
            )
        }

    def test_show_watermarks_without_env_max(self, rich_mode):
        watermarks = self._make_watermarks()

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_watermarks(watermarks)
                captured = output.getvalue()
                assert "source_a" in captured
                assert "ts_field" in captured
                assert "2026-01-01" in captured
                assert "Environment Max" not in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_watermarks(watermarks)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "source_a" in captured
                assert "ts_field" in captured
                assert "Environment max" not in captured

    def test_show_watermarks_with_env_max(self, rich_mode):
        watermarks = self._make_watermarks()
        env_max = self._make_env_max()

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_watermarks(watermarks, env_max)
                captured = output.getvalue()
                assert "source_a" in captured
                assert "ts_field" in captured
                assert "Environment Max Watermarks" in captured
                assert "2026-03-01" in captured
                assert "incremental_key" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_watermarks(watermarks, env_max)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "source_a" in captured
                assert "Environment max watermarks" in captured
                assert "ts_field" in captured
                assert "2026-03-01" in captured
                assert "incremental_key" in captured

    def test_show_watermarks_empty_env_max(self, rich_mode):
        watermarks = self._make_watermarks()

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_watermarks(watermarks, {})
                captured = output.getvalue()
                assert "Environment Max" not in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_watermarks(watermarks, {})
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Environment max" not in captured

    def test_show_watermarks_no_keys_datasource(self, rich_mode):
        watermarks = self._make_watermarks()  # source_b has no keys

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_watermarks(watermarks)
                captured = output.getvalue()
                assert "source_b" in captured
                assert "no watermarks" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_watermarks(watermarks)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "source_b" in captured
                assert "no watermarks" in captured


def test_create_progress_context():
    """Test create_progress_context with different query counts."""
    original_state = display.is_rich_available()

    try:
        # Test with Rich enabled (if available)
        if RICH_AVAILABLE:
            display.set_rich_mode(True)
            context = display.create_progress_context()
            assert context is not None
            assert hasattr(context, "__enter__") and hasattr(context, "__exit__")
    finally:
        # Restore original state
        display.set_rich_mode(original_state)


class TestExecutionPlan:
    """Test show_execution_plan display function."""

    def test_show_execution_plan_basic(self, rich_mode):
        """Test show_execution_plan with basic data."""
        nodes = ["script1.preql", "script2.preql", "script3.preql"]
        edges = [("script1.preql", "script2.preql"), ("script2.preql", "script3.preql")]
        execution_order = [["script1.preql"], ["script2.preql"], ["script3.preql"]]

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_plan(nodes, edges, execution_order)
                captured = output.getvalue()
                assert "3" in captured  # Scripts count
                assert "2" in captured  # Dependencies count
                assert "script1.preql" in captured
                assert "script2.preql" in captured
                # Rich output should have box drawing characters for panels/tables
                assert any(
                    char in captured
                    for char in ["┌", "│", "┐", "└", "┘", "╭", "╮", "╯", "╰", "─"]
                )
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_plan(nodes, edges, execution_order)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Execution Plan:" in captured
                assert "Scripts: 3" in captured
                assert "Dependencies: 2" in captured
                assert "Execution Levels: 3" in captured
                assert "Level 1:" in captured
                assert "script1.preql" in captured
                assert "->" in captured

    def test_show_execution_plan_parallel_scripts(self, rich_mode):
        """Test show_execution_plan with scripts that can run in parallel."""
        nodes = ["a.preql", "b.preql", "c.preql", "d.preql"]
        edges = [("a.preql", "c.preql"), ("b.preql", "c.preql"), ("c.preql", "d.preql")]
        execution_order = [["a.preql", "b.preql"], ["c.preql"], ["d.preql"]]

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_plan(nodes, edges, execution_order)
                captured = output.getvalue()
                assert "a.preql" in captured
                assert "b.preql" in captured
                # Both a and b should appear together at level 1
                assert "Execution Order" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_plan(nodes, edges, execution_order)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Level 1: a.preql, b.preql" in captured
                assert "Level 2: c.preql" in captured
                assert "Level 3: d.preql" in captured

    def test_show_execution_plan_empty(self, rich_mode):
        """Test show_execution_plan with empty data."""
        nodes: list[str] = []
        edges: list[tuple[str, str]] = []
        execution_order: list[list[str]] = []

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_plan(nodes, edges, execution_order)
                captured = output.getvalue()
                assert "0" in captured  # Scripts count should be 0
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_plan(nodes, edges, execution_order)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Scripts: 0" in captured
                assert "Dependencies: 0" in captured
                assert "Execution Levels: 0" in captured

    def test_show_execution_plan_no_dependencies(self, rich_mode):
        """Test show_execution_plan with nodes but no dependencies."""
        nodes = ["standalone1.preql", "standalone2.preql"]
        edges: list[tuple[str, str]] = []
        execution_order = [["standalone1.preql", "standalone2.preql"]]

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_plan(nodes, edges, execution_order)
                captured = output.getvalue()
                assert "standalone1.preql" in captured
                assert "standalone2.preql" in captured
                # No dependency arrows should appear
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_plan(nodes, edges, execution_order)
                captured = stdout.getvalue() + stderr.getvalue()
                assert "Scripts: 2" in captured
                assert "Dependencies: 0" in captured
                # Should not have Dependencies section with arrows
                assert "->" not in captured


class TestAdditionalExecutionCoverage:
    """Cover remaining branches in display_execution."""

    def test_show_execution_info_with_debug_file_and_config(self, rich_mode):
        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_info(
                    "file",
                    "test.sql",
                    "duckdb",
                    debug=True,
                    debug_file="out.log",
                    config_path="/etc/trilogy.toml",
                )
                captured = output.getvalue()
            assert "out.log" in captured
            assert "trilogy.toml" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_info(
                    "file",
                    "test.sql",
                    "duckdb",
                    debug=True,
                    debug_file="out.log",
                    config_path="/etc/trilogy.toml",
                )
                captured = stdout.getvalue() + stderr.getvalue()
            assert "out.log" in captured
            assert "trilogy.toml" in captured

    def test_show_execution_summary_failed(self, rich_mode):
        from datetime import timedelta

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_summary(2, timedelta(seconds=3), False)
                captured = output.getvalue()
            assert "Failed" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_summary(2, timedelta(seconds=3), False)
                captured = stdout.getvalue() + stderr.getvalue()
            assert "failed" in captured

    def test_show_statement_result_unclear_error(self, rich_mode):
        from datetime import timedelta

        with capture_all_output() as (stdout, stderr):
            display.show_statement_result(
                idx=0,
                total=1,
                duration=timedelta(seconds=0.1),
                has_results=False,
                error="",
                exception_type=RuntimeError,
            )
            captured = stdout.getvalue() + stderr.getvalue()
        assert "Statement 1 failed" in captured

    def test_show_statement_result_null_error_no_type(self, rich_mode):
        from datetime import timedelta

        with capture_all_output() as (stdout, stderr):
            display.show_statement_result(
                idx=0,
                total=1,
                duration=timedelta(seconds=0.1),
                has_results=False,
                error="None",
            )
            captured = stdout.getvalue() + stderr.getvalue()
        assert "failed" in captured


class TestExecutionPlanRequiredFiles:
    """Cover required_files branches in show_execution_plan."""

    def test_show_execution_plan_with_required_files(self, rich_mode):
        nodes = ["a.preql"]
        edges: list = []
        order = [["a.preql"]]
        files = ["/path/to/lib.preql"]

        if rich_mode and RICH_AVAILABLE:
            with capture_rich_console_output() as output:
                display.show_execution_plan(nodes, edges, order, required_files=files)
                captured = output.getvalue()
            assert "lib.preql" in captured
        else:
            with capture_all_output() as (stdout, stderr):
                display.show_execution_plan(nodes, edges, order, required_files=files)
                captured = stdout.getvalue() + stderr.getvalue()
            assert "lib.preql" in captured


# Characters outside the cp1252 codepage; these are what bug-reported the
# UnicodeEncodeError out of rich on Windows legacy consoles.
NON_CP1252_MESSAGE = "Unexpected error: probe → max ✓ smart‑quote returned None"


@contextmanager
def _cp1252_strict_console():
    """Patch display_core.console with a Console writing to a cp1252-strict
    stream — i.e. one that *will* raise UnicodeEncodeError on '→'. This
    simulates the Windows legacy console path on any platform.

    Yields (cp1252_buffer, cp1252_stream); keep the stream reference alive
    until you've read the buffer, otherwise GC closes the BytesIO."""
    from rich.console import Console

    cp1252_buffer = io.BytesIO()
    cp1252_stream = io.TextIOWrapper(
        cp1252_buffer,
        encoding="cp1252",
        errors="strict",
        write_through=True,
    )
    test_console = Console(
        file=cp1252_stream,
        force_terminal=False,
        color_system=None,
        width=80,
    )

    original_console = display_core.console
    original_error_console = display_core.error_console
    original_available = display_core.RICH_AVAILABLE
    # Patch both consoles — print_error / print_warning go through
    # error_console; this test simulates a process where the underlying
    # stderr stream is also cp1252-strict, so both paths must survive.
    display_core.console = test_console
    display_core.error_console = test_console
    display_core.RICH_AVAILABLE = True
    try:
        yield cp1252_buffer, cp1252_stream
    finally:
        display_core.console = original_console
        display_core.error_console = original_error_console
        display_core.RICH_AVAILABLE = original_available


class _TextOnlyStream:
    encoding = "cp1252"


class TestNonCp1252Encoding:
    """Print helpers must never raise UnicodeEncodeError on characters
    outside the underlying stream's codepage. The error-display path is the
    most sensitive: a crash there masks the original exception (see the
    rich/cp1252 bug report)."""

    @pytest.mark.parametrize("stream", [None, _TextOnlyStream()])
    def test_safe_stdout_skips_streams_without_bytes(self, monkeypatch, stream):
        monkeypatch.setattr(sys, "stdout", stream)
        assert display_core._make_safe_stdout() is None

    @pytest.mark.skipif(not RICH_AVAILABLE, reason="Rich library not available")
    @pytest.mark.parametrize(
        "fn",
        [
            display.print_success,
            display.print_info,
            display.print_warning,
            display.print_error,
            display.print_header,
        ],
    )
    def test_print_helpers_survive_cp1252_strict_console(self, fn, capsys):
        with _cp1252_strict_console() as (buffer, stream):
            fn(NON_CP1252_MESSAGE)
            stream.flush()
            decoded = buffer.getvalue().decode("cp1252", errors="replace")

        # Two valid outcomes:
        #  1. Rich's strict stream raised UnicodeEncodeError → our
        #     belt-and-suspenders fallback emits ASCII via click.echo to
        #     the real stdout (captured by capsys).
        #  2. Rich rendered fine (newer rich versions sanitize internally)
        #     → '→' must not appear literally in the cp1252 output.
        captured = capsys.readouterr()
        combined = decoded + captured.out + captured.err
        assert "Unexpected error" in combined
        assert "→" not in combined  # must have been replaced or scrubbed

    @pytest.mark.skipif(not RICH_AVAILABLE, reason="Rich library not available")
    def test_safe_stdout_wrapper_replaces_unencodable(self):
        cp1252_buffer = io.BytesIO()
        cp1252_stream = io.TextIOWrapper(
            cp1252_buffer,
            encoding="cp1252",
            errors="strict",
            write_through=True,
        )

        class _FakeStdout:
            buffer = cp1252_stream.buffer
            encoding = "cp1252"

            def isatty(self) -> bool:
                return False

        original_stdout = sys.stdout
        sys.stdout = _FakeStdout()  # type: ignore[assignment]
        try:
            wrapper = display_core._make_safe_stdout()
        finally:
            sys.stdout = original_stdout

        assert wrapper is not None
        assert wrapper.errors == "replace"
        wrapper.write("probe → max")
        wrapper.flush()
        decoded = cp1252_buffer.getvalue().decode("cp1252")
        assert "probe" in decoded
        assert "→" not in decoded  # replaced by '?'
        assert "?" in decoded

    def test_print_error_fallback_mode_handles_non_cp1252(self):
        """In rich-disabled mode the click echo path still has to survive
        non-cp1252 characters. print_error now writes to stderr, so patch
        sys.stderr (not stdout) to the cp1252-strict stream."""
        cp1252_buffer = io.BytesIO()
        cp1252_stream = io.TextIOWrapper(
            cp1252_buffer,
            encoding="cp1252",
            errors="strict",
            write_through=True,
        )

        original_stderr = sys.stderr
        original_available = display_core.RICH_AVAILABLE
        original_console = display_core.console
        sys.stderr = cp1252_stream
        display_core.RICH_AVAILABLE = False
        display_core.console = None
        try:
            display.print_error(NON_CP1252_MESSAGE)
        finally:
            sys.stderr = original_stderr
            display_core.RICH_AVAILABLE = original_available
            display_core.console = original_console

        cp1252_stream.flush()
        decoded = cp1252_buffer.getvalue().decode("cp1252", errors="replace")
        assert "Unexpected error" in decoded
        assert "→" not in decoded


class TestExecutionJsonMode:
    @pytest.fixture(autouse=True)
    def _json(self):
        display_core.set_output_format("json")
        try:
            yield
        finally:
            display_core.set_output_format("rich")

    @staticmethod
    def _events(text):
        import json

        decoder = json.JSONDecoder()
        events, idx, n = [], 0, len(text)
        while idx < n:
            while idx < n and text[idx].isspace():
                idx += 1
            if idx >= n:
                break
            obj, idx = decoder.raw_decode(text, idx)
            events.append(obj)
        return events

    def test_duration_ms_handles_non_timedelta(self):
        from trilogy.scripts.display_execution import _duration_ms

        assert _duration_ms(None) is None
        assert _duration_ms(timedelta(seconds=2)) == 2000.0

    def test_environment_params_emits_event(self, capsys):
        display.show_environment_params({"region": "us"})
        ev = self._events(capsys.readouterr().out)[0]
        assert ev["event"] == "environment_params"
        assert ev["params"] == {"region": "us"}

    def test_environment_params_elides_long_values(self, capsys):
        long_value = ",".join(["12345"] * 400)
        display.show_environment_params({"zips": long_value, "year": "1998"})
        ev = self._events(capsys.readouterr().out)[0]
        assert ev["params"]["year"] == "1998"
        shown = ev["params"]["zips"]
        assert len(shown) < 200
        assert shown.startswith("12345,")
        assert f"[{len(long_value)} chars total, elided]" in shown

    def test_debug_mode_emits_event(self, capsys):
        display.show_debug_mode()
        ev = self._events(capsys.readouterr().out)[0]
        assert ev["event"] == "debug_mode"
        assert ev["enabled"] is True

    def test_statement_result_emits_only_on_failure(self, capsys):
        display.show_statement_result(
            0, 2, timedelta(seconds=1), has_results=True, error=None
        )
        assert capsys.readouterr().out == ""
        display.show_statement_result(
            1,
            2,
            timedelta(seconds=1),
            has_results=False,
            error="boom",
            exception_type=ValueError,
        )
        ev = self._events(capsys.readouterr().out)[0]
        assert ev["event"] == "statement_result"
        assert ev["success"] is False
        assert ev["error"] == "boom"
        assert ev["error_type"] == "ValueError"

    def test_formatting_result_emits_event(self, capsys):
        display.show_formatting_result(3, timedelta(seconds=1), file_path="q.preql")
        ev = self._events(capsys.readouterr().out)[0]
        assert ev["event"] == "format_result"
        assert ev["statements"] == 3
        assert ev["ok"] is True

    def test_chart_terminal_emits_event(self, capsys):
        from trilogy.core.enums import ChartType
        from trilogy.core.statements.execute import (
            ProcessedChartLayer,
            ProcessedChartStatement,
        )

        layers = [[{"x": 1, "y": 2}]]
        statement = ProcessedChartStatement(
            layers=[
                ProcessedChartLayer(
                    layer_type=ChartType.LINE, x_fields=["x"], y_fields=["y"]
                )
            ]
        )
        assert display.print_chart_terminal(layers, statement) is True
        ev = self._events(capsys.readouterr().out)[0]
        assert ev["event"] == "chart"
        assert ev["layers"] == layers
        # The first layer's type flows through as its enum .value (was silently
        # always None under the old getattr(statement, "chart_type") shape).
        assert ev["chart_type"] == "line"


def test_print_chart_terminal_no_data_returns_true(capsys, monkeypatch):
    """In non-JSON mode with plotext present, empty layer data reports and
    returns True rather than attempting to render an empty chart."""
    import trilogy.rendering.terminal_renderer as tr

    monkeypatch.setattr(tr, "PLOTEXT_AVAILABLE", True)
    assert display.print_chart_terminal([[], []], object()) is True
    assert "produced no data" in capsys.readouterr().out
