"""Canonical manifest construction and versioned codec."""

from __future__ import annotations

import json
from collections.abc import Mapping

from pydantic import TypeAdapter
from pydantic import ValidationError as PydanticValidationError

from historian.domain.errors import DataInvariantError
from historian.domain.exports import ExportManifest, canonical_json_dumps

_ADAPTER = TypeAdapter(ExportManifest)


def build_manifest(**values: object) -> ExportManifest:
    try:
        return _ADAPTER.validate_python(values, strict=True)
    except PydanticValidationError:
        raise DataInvariantError() from None


def encode_manifest(manifest: ExportManifest) -> bytes:
    if manifest.version not in (1, 2) or (manifest.version == 1) != (manifest.lifecycle is None):
        raise DataInvariantError()
    return canonical_json_dumps(manifest).encode("utf-8")


def decode_manifest(value: object) -> ExportManifest:
    try:
        if isinstance(value, bytes):
            document = json.loads(value.decode("utf-8"))
        elif isinstance(value, str):
            document = json.loads(value)
        elif isinstance(value, Mapping):
            document = dict(value)
        else:
            raise TypeError
        manifest = _ADAPTER.validate_python(document)
        if (
            manifest.version not in (1, 2)
            or (manifest.version == 1) != (manifest.lifecycle is None)
            or manifest.request.version != manifest.version
            or manifest.request.lifecycle != manifest.lifecycle
            or any(
            artifact.relative_path.startswith(("/", "\\"))
            or ".." in artifact.relative_path.split("/")
            or len(artifact.sha256) != 64
            for artifact in manifest.artifacts
            )
        ):
            raise ValueError
        return manifest
    except (PydanticValidationError, TypeError, ValueError, json.JSONDecodeError):
        raise DataInvariantError() from None
