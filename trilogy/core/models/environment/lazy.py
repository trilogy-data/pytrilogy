"""An environment parsed from its file on first read."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from trilogy.core.models.environment.environment import Environment
from trilogy.utility import safe_open


@dataclass
class LazyEnvironment(Environment):
    """Variant of environment to defer parsing of a path
    until relevant attributes accessed."""

    load_path: Path | None = None
    setup_queries: list = field(default_factory=list)
    loaded: bool = False

    def __post_init__(self) -> None:
        if self.load_path is None:
            raise ValueError("load_path is required")
        self.working_path = self.load_path.parent
        # skip _add_path_concepts (overridden as no-op below)
        super().__post_init__()

    @property
    def setup_path(self) -> Path:
        assert self.load_path is not None
        return self.load_path.parent / "setup.preql"

    def _add_path_concepts(self):
        pass

    def _load(self):
        if self.loaded:
            return
        from trilogy import parse

        assert self.load_path is not None
        env = Environment(working_path=self.load_path.parent)
        with safe_open(self.load_path) as f:
            env, _ = parse(f.read(), env)
        if self.setup_path.exists():
            with safe_open(self.setup_path) as f2:
                env, queries = parse(f2.read(), env)
                for query in queries:
                    self.setup_queries.append(query)
        self.loaded = True
        self.datasources = env.datasources
        self.concepts = env.concepts
        self.imports = env.imports
        self.namespace_source = env.namespace_source
        self.alias_origin_lookup = env.alias_origin_lookup
        self.functions = env.functions
        self.data_types = env.data_types
        self.cte_name_map = env.cte_name_map

    def __getattr__(self, name):
        return self.__getattribute__(name)

    def __getattribute__(self, name):
        if name not in (
            "datasources",
            "concepts",
            "imports",
            "functions",
            "datatypes",
            "cte_name_map",
        ) or name.startswith("_"):
            return super().__getattribute__(name)
        if not self.loaded:
            self._load()
        return super().__getattribute__(name)
