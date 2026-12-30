"""Project-wide constants."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Final

_USER_AGENT: str = (
    "wikistream-learning-bot/0.1 "
    "(https://github.com/agbulosk/wikimedia-streaming-pipeline)"
)


@dataclass(frozen=True)
class Constants:
    """Fixed values shared across the pipeline. Use the CONSTANTS instance."""

    url: str = "https://stream.wikimedia.org/v2/stream/recentchange"
    headers: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({"User-Agent": _USER_AGENT})
    )


CONSTANTS: Final = Constants()
