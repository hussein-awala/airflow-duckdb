"""Integrity checks for the local files shared by export and import tasks."""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def file_version(path: Path) -> tuple[int, int, int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


def validate_csv(is_csv: bool, delimiter: str | None, header: bool | None, null: str | None) -> None:
    if not is_csv and any(value is not None for value in (delimiter, header, null)):
        raise ValueError("CSV options require a .csv or .csv.gz file")
    if header is not None and type(header) is not bool:
        raise ValueError("csv_header must be a boolean")
    if delimiter is not None and (
        not isinstance(delimiter, str)
        or len(delimiter) != 1
        or not delimiter.isascii()
        or delimiter in '"\r\n\0'
    ):
        raise ValueError(
            "csv_delimiter must be one ASCII character excluding double quotes, NUL and newlines"
        )
    if null is not None and (
        not isinstance(null, str) or any(c in null for c in ('"', "\r", "\n", "\0", delimiter or ","))
    ):
        raise ValueError("csv_null must be a string without delimiters, double quotes, NUL or newlines")
