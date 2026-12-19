"""The Rust concept resolver against python hydration: every model under
tests/modeling resolved both ways must yield the same concepts and datatypes."""

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest
from _preql_import_resolver import resolve_concepts_json

from trilogy import Environment
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    EnumType,
    MapType,
    NumericType,
    StructType,
    TraitDataType,
    ValidatedType,
    arg_to_datatype,
)

ROOT = Path(__file__).parent.parent.parent
STD = ROOT / "trilogy" / "std"
EMBEDDED_STD = ROOT / "trilogy" / "scripts" / "dependency" / "src" / "semantic" / "std"
MODELS = sorted((ROOT / "tests" / "modeling").rglob("*.preql"))
UNKNOWN = {"kind": "scalar", "type": "unknown"}
# purpose and derivation are held to a floor, not to equality: see the crate README
SHAPE_FLOOR = 0.999


def bound(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def serialize(datatype: Any) -> dict[str, Any]:
    if isinstance(datatype, DataType):
        return {"kind": "scalar", "type": datatype.value}
    if isinstance(datatype, NumericType):
        return {
            "kind": "numeric",
            "precision": datatype.precision,
            "scale": datatype.scale,
        }
    if isinstance(datatype, TraitDataType):
        return {
            "kind": "trait",
            "type": serialize(datatype.type),
            "traits": sorted(datatype.traits),
        }
    if isinstance(datatype, ArrayType):
        return {"kind": "array", "value": serialize(datatype.value_data_type)}
    if isinstance(datatype, MapType):
        return {
            "kind": "map",
            "key": serialize(datatype.key_data_type),
            "value": serialize(datatype.value_data_type),
        }
    if isinstance(datatype, EnumType):
        return {
            "kind": "enum",
            "type": serialize(datatype.type),
            "values": list(datatype.values),
        }
    if isinstance(datatype, ValidatedType):
        return {
            "kind": "validated",
            "type": serialize(datatype.type),
            "ranges": [
                {"min": bound(r.min), "max": bound(r.max)} for r in datatype.ranges
            ],
            "pattern": datatype.pattern,
        }
    if isinstance(datatype, StructType):
        return {
            "kind": "struct",
            "fields": [
                {"name": name, "type": serialize(field)}
                for name, field in datatype.field_types.items()
            ],
        }
    return serialize(arg_to_datatype(datatype))


def normalize(datatype: Any) -> Any:
    if isinstance(datatype, list):
        return [normalize(x) for x in datatype]
    if not isinstance(datatype, dict):
        return datatype
    out = {key: normalize(value) for key, value in datatype.items()}
    if out.get("kind") == "trait":
        out["traits"] = sorted(out["traits"])
    return out


def authored(address: str, concept: Concept) -> bool:
    internal = concept.name.startswith("_") or (concept.namespace or "").startswith("_")
    return not internal and "_virt" not in address


def python_concepts(path: Path) -> dict[str, Concept] | None:
    env = Environment(working_path=path.parent)
    try:
        env.parse(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return {k: v for k, v in env.concepts.items() if authored(k, v)}


def rust_concepts(path: Path) -> dict[str, dict[str, Any]]:
    resolved = json.loads(
        resolve_concepts_json(path.read_text(encoding="utf-8"), str(path))
    )
    return {x["address"]: x for x in resolved["concepts"]}


def test_embedded_stdlib_matches_python() -> None:
    names = sorted(x.name for x in STD.glob("*.preql"))
    assert names == sorted(x.name for x in EMBEDDED_STD.glob("*.preql"))
    for name in names:
        assert (STD / name).read_bytes() == (EMBEDDED_STD / name).read_bytes(), name


def test_datatypes_match_python_hydration() -> None:
    compared = 0
    shapes = 0
    mismatches: list[str] = []
    for path in MODELS:
        expected = python_concepts(path)
        if expected is None:
            continue
        found = rust_concepts(path)
        label = path.relative_to(ROOT).as_posix()
        if set(found) != set(expected):
            mismatches.append(f"{label}: {sorted(set(found) ^ set(expected))[:5]}")
            continue
        for address, concept in expected.items():
            compared += 1
            datatype = serialize(concept.datatype)
            rust = found[address]
            if datatype != UNKNOWN and normalize(rust["datatype"]) != datatype:
                mismatches.append(f"{label} {address}: {rust['datatype_text']}")
            shapes += (
                rust["purpose"] == concept.purpose.value
                and rust["derivation"] == concept.derivation.value
            )
    assert not mismatches, mismatches[:20]
    assert compared > 10_000
    assert shapes / compared >= SHAPE_FLOOR


@pytest.mark.parametrize(
    "text,address,expected",
    [
        ("key id int; auto x <- id / 2;", "local.x", "double"),
        ("key d date; auto y <- d.year;", "local.y", "int::year"),
        ("key id int; select count(id) -> n;", "local.n", "int"),
        ("const xs <- [1, 2, 3]; auto x <- unnest(xs);", "local.x", "int"),
    ],
)
def test_resolves_text_without_a_file(text: str, address: str, expected: str) -> None:
    resolved = json.loads(resolve_concepts_json(text))
    found = {x["address"]: x["datatype_text"] for x in resolved["concepts"]}
    assert found[address] == expected


def test_reports_what_it_cannot_resolve() -> None:
    resolved = json.loads(resolve_concepts_json("auto x <- missing + 1;"))
    assert resolved["concepts"][0]["datatype_text"] == "unknown"
    assert resolved["diagnostics"] == [
        {"message": "Undefined concept: missing", "line": 1, "column": 11}
    ]
