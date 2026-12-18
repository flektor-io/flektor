"""Deterministic service-duration tables for the direct runtime campaign."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class HarnessError(ValueError):
    """Raised when duration table parameters are invalid."""


class SeededSampler:
    fallback_seed = 0x9E3779B9

    def __init__(self, seed: int) -> None:
        if not 0 <= seed < 2**32:
            raise HarnessError("seed must be an unsigned 32-bit integer")
        self.state = seed or self.fallback_seed

    def next_u32(self) -> int:
        self.state ^= (self.state << 13) & 0xFFFFFFFF
        self.state ^= self.state >> 17
        self.state ^= (self.state << 5) & 0xFFFFFFFF
        self.state &= 0xFFFFFFFF
        return self.state

    def unit(self) -> float:
        return (self.next_u32() + 1.0) / (2**32 + 1.0)

    def sample(self, mean_ms: float, std_ms: float, minimum_ms: int, maximum_ms: int) -> tuple[int, int]:
        duration_seed = self.state
        while True:
            first = self.unit()
            second = self.unit()
            normal = math.sqrt(-2.0 * math.log(first)) * math.cos(math.tau * second)
            candidate = mean_ms + std_ms * normal
            if not minimum_ms <= candidate <= maximum_ms:
                continue
            return math.floor(candidate + 0.5), duration_seed


@dataclass(frozen=True)
class Sizing:
    rate_per_second: float
    mean_service_seconds: float
    mean_in_flight: float
    p999_in_flight: int
    pre_allocated_vus: int
    max_vus: int
    first_limit: str | None

    def json(self) -> dict[str, Any]:
        return {
            "ratePerSecond": self.rate_per_second,
            "meanServiceSeconds": self.mean_service_seconds,
            "meanInFlight": self.mean_in_flight,
            "p999InFlight": self.p999_in_flight,
            "preAllocatedVUs": self.pre_allocated_vus,
            "maxVUs": self.max_vus,
            "firstLimit": self.first_limit,
        }


@dataclass(frozen=True)
class DurationTable:
    mean_seconds: float
    std_seconds: float
    seed: int
    count: int
    minimum_seconds: float
    maximum_seconds: float
    durations_ms: tuple[int, ...]
    duration_seeds: tuple[int, ...]

    @classmethod
    def create(
        cls,
        mean_seconds: float,
        std_seconds: float,
        seed: int,
        count: int,
        minimum_seconds: float = 0.0,
        maximum_seconds: float | None = None,
    ) -> DurationTable:
        upper = maximum_seconds if maximum_seconds is not None else mean_seconds + 6 * std_seconds
        if not math.isfinite(mean_seconds) or mean_seconds < 0:
            raise HarnessError("mean must be finite and non-negative")
        if not math.isfinite(std_seconds) or std_seconds < 0:
            raise HarnessError("standard deviation must be finite and non-negative")
        if not math.isfinite(minimum_seconds) or not math.isfinite(upper) or minimum_seconds < 0:
            raise HarnessError("truncation bounds must be finite and non-negative")
        if upper < minimum_seconds or count <= 0:
            raise HarnessError("duration bounds must be ordered and count must be positive")
        if std_seconds == 0 and not minimum_seconds <= mean_seconds <= upper:
            raise HarnessError("a zero-deviation duration must lie inside its bounds")
        if std_seconds > 0:
            lower_z = (minimum_seconds - mean_seconds) / std_seconds
            upper_z = (upper - mean_seconds) / std_seconds
            mass = (
                math.erf(upper_z / math.sqrt(2)) - math.erf(lower_z / math.sqrt(2))
            ) / 2
            if mass < 1e-12:
                raise HarnessError("truncation bounds retain too little probability mass to sample safely")

        generator = SeededSampler(seed)
        values: list[int] = []
        seeds: list[int] = []
        mean_ms = mean_seconds * 1000
        std_ms = std_seconds * 1000
        minimum_ms = minimum_seconds * 1000
        maximum_ms = upper * 1000
        if any(value != math.floor(value) for value in (minimum_ms, maximum_ms)):
            raise HarnessError("duration bounds must use whole milliseconds")
        while len(values) < count:
            if std_seconds == 0:
                value = math.floor(mean_ms + 0.5)
                duration_seed = generator.state
            else:
                value, duration_seed = generator.sample(
                    mean_ms, std_ms, int(minimum_ms), int(maximum_ms)
                )
            values.append(value)
            seeds.append(duration_seed)
        return cls(
            mean_seconds,
            std_seconds,
            seed,
            count,
            minimum_seconds,
            upper,
            tuple(values),
            tuple(seeds),
        )

    def effective_moments(self) -> dict[str, float | bool]:
        lower_z = (self.minimum_seconds - self.mean_seconds) / self.std_seconds if self.std_seconds else 0
        upper_z = (self.maximum_seconds - self.mean_seconds) / self.std_seconds if self.std_seconds else 0
        density = lambda value: math.exp(-(value * value) / 2) / math.sqrt(2 * math.pi)
        distribution = lambda value: (1 + math.erf(value / math.sqrt(2))) / 2
        if self.std_seconds == 0:
            truncated_mean = self.mean_seconds
            truncated_std = 0.0
        else:
            mass = distribution(upper_z) - distribution(lower_z)
            lower_density = density(lower_z)
            upper_density = density(upper_z)
            offset = (lower_density - upper_density) / mass
            truncated_mean = self.mean_seconds + self.std_seconds * offset
            variance_factor = (
                1
                + (lower_z * lower_density - upper_z * upper_density) / mass
                - offset * offset
            )
            truncated_std = self.std_seconds * math.sqrt(max(variance_factor, 0.0))
        empirical_mean = sum(self.durations_ms) / self.count / 1000
        variance = sum((value / 1000 - empirical_mean) ** 2 for value in self.durations_ms) / self.count
        return {
            "nominalMeanSeconds": self.mean_seconds,
            "nominalStdSeconds": self.std_seconds,
            "truncatedMeanSeconds": truncated_mean,
            "truncatedStdSeconds": truncated_std,
            "tableMeanSeconds": empirical_mean,
            "tableStdSeconds": math.sqrt(variance),
            "truncationRelevant": self.std_seconds > self.mean_seconds / 3,
        }

    def sizing(self, rate_per_second: float, limits: dict[str, int] | None = None) -> Sizing:
        if not math.isfinite(rate_per_second) or rate_per_second <= 0:
            raise HarnessError("rate must be finite and positive")
        effective_mean = float(self.effective_moments()["truncatedMeanSeconds"])
        in_flight = rate_per_second * effective_mean
        p999 = math.ceil(in_flight + 3.09 * math.sqrt(in_flight))
        pre_allocated = math.ceil(p999 * 1.05)
        max_vus = math.ceil(p999 * 1.25)
        first_limit = None
        for name, value in (limits or {}).items():
            if p999 > value:
                first_limit = name
                break
        return Sizing(rate_per_second, effective_mean, in_flight, p999, pre_allocated, max_vus, first_limit)

    def checksum(self) -> str:
        canonical = json.dumps(self.durations_ms, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(canonical).hexdigest()

    def document(self, rate_per_second: float | None = None) -> dict[str, Any]:
        return {
            "schemaVersion": 1,
            "seed": self.seed,
            "count": self.count,
            "minimumSeconds": self.minimum_seconds,
            "maximumSeconds": self.maximum_seconds,
            "durationsMs": self.durations_ms,
            "durationSeeds": self.duration_seeds,
            "checksumSha256": self.checksum(),
            "effectiveMoments": self.effective_moments(),
            "sizing": self.sizing(rate_per_second).json() if rate_per_second else None,
        }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mean", type=float, required=True, help="nominal mean service time in seconds")
    parser.add_argument("--std", type=float, required=True, help="nominal standard deviation in seconds")
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--minimum", type=float, default=0.0, help="lower rejection bound in seconds")
    parser.add_argument("--maximum", type=float)
    parser.add_argument("--rate", type=float, help="arrival rate in workflows per second")
    parser.add_argument("--output", type=Path)
    return parser


def main() -> int:
    args = _parser().parse_args()
    try:
        table = DurationTable.create(args.mean, args.std, args.seed, args.count, args.minimum, args.maximum)
        document = table.document(args.rate)
        rendered = json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n"
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(rendered, encoding="utf-8")
        else:
            print(rendered, end="")
        return 0
    except (HarnessError, OSError) as error:
        print(f"duration_model: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
