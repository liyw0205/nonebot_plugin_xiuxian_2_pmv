from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Iterable


@dataclass(frozen=True)
class ActivityCommandLink:
    label: str
    command: str


@dataclass(frozen=True)
class ActivityMessage:
    lines: tuple[tuple[str | ActivityCommandLink, ...], ...]
    trim: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "lines", tuple(tuple(line) for line in self.lines))

    @classmethod
    def from_lines(cls, lines: Iterable, *, trim: bool = False, compact: bool = False):
        expanded = []
        for line in lines:
            if isinstance(line, cls):
                nested = list(line.lines)
                if line.trim:
                    while nested and all(isinstance(part, str) and not part.strip() for part in nested[0]):
                        nested.pop(0)
                    while nested and all(isinstance(part, str) and not part.strip() for part in nested[-1]):
                        nested.pop()
                    if nested and nested[0] and isinstance(nested[0][0], str):
                        nested[0] = (nested[0][0].lstrip(), *nested[0][1:])
                    if nested and nested[-1] and isinstance(nested[-1][-1], str):
                        nested[-1] = (*nested[-1][:-1], nested[-1][-1].rstrip())
                expanded.extend(nested)
                continue
            parts = (line,) if isinstance(line, (str, ActivityCommandLink)) else tuple(line)
            expanded.append(parts)
        normalized = []
        for parts in expanded:
            if compact and parts == ("",) and (not normalized or normalized[-1] == ("",)):
                continue
            normalized.append(parts)
        return cls(tuple(normalized), trim)

    def render(self, link: Callable[[str, str], str]) -> str:
        text = "\n".join("".join(link(part.label, part.command) if isinstance(part, ActivityCommandLink)
                                else part for part in line) for line in self.lines)
        return text.strip() if self.trim else text

    @property
    def plain(self) -> str:
        return self.render(lambda label, command: label)

    @property
    def command_links(self) -> tuple[ActivityCommandLink, ...]:
        return tuple(part for line in self.lines for part in line if isinstance(part, ActivityCommandLink))


def command_row(commands: Iterable[tuple[str, str]]) -> tuple[str | ActivityCommandLink, ...]:
    parts = []
    for label, command in commands:
        if parts:
            parts.append(" | ")
        parts.append(ActivityCommandLink(label, command))
    return tuple(parts)
