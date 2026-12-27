"""What one probe has read of the warehouse, for every script it plans."""

import threading
from collections import defaultdict
from collections.abc import Callable, Collection, Hashable

from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.freshness import UpdateKey
from trilogy.execution.state.cache import InMemoryColumnStatsCache
from trilogy.execution.state.declaration import UPDATE_TIME_KEY
from trilogy.execution.state.watermarks import DatasourceWatermark


def _source(ds: Datasource) -> Hashable:
    """What a read of ``ds`` opens. Arguments by value: ``safe_address`` names a
    parameter without saying what it is."""
    address = ds.address
    if not isinstance(address, Address):
        return address
    return (
        address.type,
        *address.all_locations,
        address.source_name,
        *((arg.name, repr(arg.value)) for arg in address.arguments or []),
    )


def _columns(ds: Datasource, wanted: Collection[str]) -> dict[str, Hashable] | None:
    """The physical column behind each wanted key, or None if one has none (a
    watermark reached by lineage)."""
    columns: dict[str, Hashable] = {
        col.concept.address: (col.alias, str(col.concept.datatype))
        for col in ds.columns
        if isinstance(col.alias, str)
    }
    columns[UPDATE_TIME_KEY] = UPDATE_TIME_KEY
    if not wanted or not columns.keys() >= set(wanted):
        return None
    return {key: columns[key] for key in wanted}


class SharedReadings(InMemoryColumnStatsCache):
    """A ``ColumnStatsCache`` that also holds watermarks and freshness probe
    answers, so the stores of one probe ask the warehouse each question once.

    A watermark query reads a column of an address and nothing else of the
    datasource (not its ``where``), so that is what a reading is held by: scripts
    share it whatever they call the datasource, and whatever parameters they run
    with, unless one changes the address.

    Nothing here is ever invalidated. A store told that something changed stops
    sharing (``BaseStateStore``), and the next probe starts with its own.
    """

    def __init__(self) -> None:
        super().__init__()
        self._held: defaultdict[
            Hashable, dict[Hashable, tuple[UpdateKey, DatasourceWatermark]]
        ] = defaultdict(dict)
        self._probes: dict[str, bool] = {}
        self._lock = threading.Lock()
        # Two scripts wanting one reading at once: the second waits for it.
        self._reading: defaultdict[Hashable, threading.Lock] = defaultdict(
            threading.Lock
        )

    def _turn(self, key: Hashable) -> threading.Lock:
        with self._lock:
            return self._reading[key]

    def watermark(
        self,
        ds: Datasource,
        kind: str,
        wanted: Collection[str],
        read: Callable[[], DatasourceWatermark],
    ) -> DatasourceWatermark:
        """The ``wanted`` keys of ``ds``, from ``read`` unless all are held.
        ``kind`` tells apart the questions asked of one column."""
        columns = _columns(ds, wanted)
        if columns is None:
            return read()
        source = (kind, _source(ds))
        with self._turn(source):
            held = self._held[source]
            if not all(column in held for column in columns.values()):
                watermark = read()
                for key, column in columns.items():
                    if key in watermark.keys:
                        held[column] = (watermark.keys[key], watermark)
                return watermark
        parts = [held[column] for column in columns.values()]
        return DatasourceWatermark(
            keys={
                key: UpdateKey(concept_name=key, type=value.type, value=value.value)
                for key, (value, _) in zip(columns, parts)
            },
            unreadable=any(part.unreadable for _, part in parts),
            probed_at=min(part.probed_at for _, part in parts),
        )

    def freshness_probe(self, path: str, run: Callable[[str], bool]) -> bool:
        with self._turn(path):
            if path not in self._probes:
                self._probes[path] = run(path)
            return self._probes[path]
