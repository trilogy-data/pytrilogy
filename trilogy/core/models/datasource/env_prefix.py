"""A deployment environment's rename of a physical address, and its inverse.

The forward transform is the deployment environment's (``trilogy.execution.envs``);
the inverse is read by the model fingerprint, so both sit with the address."""

import posixpath


def _prefix_table(location: str, env_name: str) -> str:
    """``schema.table`` -> ``schema.{env}_table``; bare ``table`` -> ``{env}_table``."""
    parts = location.split(".")
    parts[-1] = f"{env_name}_{parts[-1]}"
    return ".".join(parts)


def _suffix_file(location: str, env_name: str) -> str:
    """``dir/name.parquet`` -> ``dir/name_{env}.parquet`` (scheme-preserving)."""
    scheme = ""
    rest = location
    if "://" in location:
        scheme_end = location.index("://") + 3
        scheme, rest = location[:scheme_end], location[scheme_end:]
    rest = rest.replace("\\", "/")
    parent = posixpath.dirname(rest)
    filename = posixpath.basename(rest)
    if not filename:
        return location
    stem, dot, ext = filename.rpartition(".")
    new_filename = f"{stem}_{env_name}{dot}{ext}" if stem else f"{filename}_{env_name}"
    new_rest = posixpath.join(parent, new_filename) if parent else new_filename
    return f"{scheme}{new_rest}"


def apply_env_prefix(location: str, env_name: str, is_file: bool = False) -> str:
    """The environment-namespaced version of a physical address."""
    if is_file:
        return _suffix_file(location, env_name)
    return _prefix_table(location, env_name)


def strip_env_prefix(location: str, env_name: str, is_file: bool = False) -> str:
    """Inverse of :func:`apply_env_prefix`, for an address whose ``env_label``
    records that the transform ran. Kept adjacent to the forward transform so
    the two cannot diverge. Returns the location unchanged when the expected
    prefix/suffix is absent (e.g. a file address the transform left alone)."""
    if not is_file:
        parts = location.split(".")
        prefix = f"{env_name}_"
        parts[-1] = parts[-1].removeprefix(prefix)
        return ".".join(parts)
    scheme = ""
    rest = location
    if "://" in location:
        scheme_end = location.index("://") + 3
        scheme, rest = location[:scheme_end], location[scheme_end:]
    rest = rest.replace("\\", "/")
    parent = posixpath.dirname(rest)
    filename = posixpath.basename(rest)
    stem, dot, ext = filename.rpartition(".")
    suffix = f"_{env_name}"
    if stem:
        if not stem.endswith(suffix):
            return location
        new_filename = f"{stem[: -len(suffix)]}{dot}{ext}"
    else:
        if not filename.endswith(suffix):
            return location
        new_filename = filename[: -len(suffix)]
    new_rest = posixpath.join(parent, new_filename) if parent else new_filename
    return f"{scheme}{new_rest}"
