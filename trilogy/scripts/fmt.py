"""Format command for Trilogy CLI."""

import multiprocessing
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path as PathLib

from click import Path, argument, pass_context

from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.environment.imports import EnvironmentConfig
from trilogy.parsing.render import Renderer
from trilogy.scripts.common import handle_execution_exception
from trilogy.scripts.display import print_success, show_formatting_result, with_status
from trilogy.utility import safe_open


def _format_environment(path: PathLib) -> Environment:
    # Imports resolve relative to the file's directory, not the caller's CWD.
    return Environment(
        working_path=path.parent,
        config=EnvironmentConfig(placeholder_parameters=True),
    )


def _reparse_error(path: PathLib, formatted: str, statements: int) -> str | None:
    """Why `formatted` cannot replace the file, or None when it can."""
    prefix = "the formatted output does not read back, so the file was not changed"
    try:
        _, reparsed = _format_environment(path).parse(formatted)
    except Exception as e:
        return f"{prefix}: {e}"
    if len(reparsed) != statements:
        return f"{prefix}: {statements} statements became {len(reparsed)}"
    return None


def render_file(file_path: str) -> tuple[str, str | None, int, str | None]:
    """Parse + render one file. Returns (path, formatted, query_count, error).

    Does NOT write the file — the caller writes after every file is rendered,
    so a parallel pool can't read a sibling mid-write (parser fails with
    ``Unable to import`` against an in-flight neighbour).
    """
    try:
        path = PathLib(file_path)
        with safe_open(file_path) as f:
            script = f.read()
        env = _format_environment(path)
        _, queries = env.parse(script)
        # Pass the environment so the renderer can resolve virtual
        # (``_virt_...``) concept refs back into their inline lineage.
        r = Renderer(environment=env)
        formatted = r.render_statement_string(queries) + "\n"
        if error := _reparse_error(path, formatted, len(queries)):
            return (file_path, None, 0, error)
        return (file_path, formatted, len(queries), None)
    except Exception as e:
        return (file_path, None, 0, str(e))


def find_preql_files(path: PathLib) -> list[str]:
    """Recursively find all .preql files in a directory."""
    return [str(p) for p in path.rglob("*.preql")]


@argument("input", type=Path(exists=True))
@pass_context
def fmt(ctx, input) -> None:
    """Format a Trilogy script file or directory."""
    start = datetime.now()
    input_path = PathLib(input)

    # Determine files to format
    if input_path.is_file():
        files = [str(input_path)]
    elif input_path.is_dir():
        files = find_preql_files(input_path)
        if not files:
            print_success(f"No .preql files found in {input}")
            return
    else:
        print_success(f"Invalid path: {input}")
        return

    total_files = len(files)
    total_queries = 0
    failed_files = []
    pending_writes: list[tuple[str, str]] = []

    with with_status(f"Formatting {total_files} file(s)"):
        try:
            if total_files > 1:
                # Two-phase: parse+render in parallel against the on-disk
                # originals (no writes yet, so the parser never reads a
                # mid-write file), then commit writes serially after every
                # worker has produced output.
                # spawn, not fork: a fork of a threaded caller (DuckDB, a test
                # runner) can deadlock or die in the child.
                spawn = multiprocessing.get_context("spawn")
                with ProcessPoolExecutor(mp_context=spawn) as executor:
                    futures = {executor.submit(render_file, f): f for f in files}
                    for future in as_completed(futures):
                        file_path, formatted, query_count, error = future.result()
                        if formatted is not None:
                            total_queries += query_count
                            pending_writes.append((file_path, formatted))
                        else:
                            failed_files.append((file_path, error))
            else:
                file_path, formatted, query_count, error = render_file(files[0])
                if formatted is not None:
                    total_queries += query_count
                    pending_writes.append((file_path, formatted))
                else:
                    failed_files.append((file_path, error))

            for file_path, formatted in pending_writes:
                with safe_open(file_path, "w", newline="\n") as f:
                    f.write(formatted)

            duration = datetime.now() - start
            if total_files == 1:
                file_path, error = failed_files[0] if failed_files else (files[0], None)
                show_formatting_result(
                    total_queries, duration, file_path=file_path, error=error
                )
            else:
                if failed_files:
                    for file_path, error in failed_files:
                        print_success(f"Failed to format {file_path}: {error}")
                print_success(
                    f"Formatted {total_files - len(failed_files)}/{total_files} files "
                    f"with {total_queries} statements in {duration}"
                )

        except Exception as e:
            handle_execution_exception(e, debug=ctx.obj["DEBUG"])
