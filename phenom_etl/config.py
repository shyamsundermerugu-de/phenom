import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Job:
    name: str
    source: dict[str, Any]
    target: dict[str, Any]


def expand_env(value: Any) -> Any:
    if isinstance(value, str):
        for key, val in os.environ.items():
            value = value.replace("${" + key + "}", val)
        return value
    if isinstance(value, list):
        return [expand_env(item) for item in value]
    if isinstance(value, dict):
        return {key: expand_env(item) for key, item in value.items()}
    return value


def load_jobs(path: str | Path) -> list[Job]:
    with Path(path).open("r", encoding="utf-8") as handle:
        data = expand_env(json.load(handle))

    jobs = data.get("jobs") if isinstance(data, dict) else data
    if not isinstance(jobs, list) or not jobs:
        raise ValueError("Configuration must contain a non-empty 'jobs' array")

    result: list[Job] = []
    for item in jobs:
        if not isinstance(item, dict) or "name" not in item:
            raise ValueError("Each job must be an object with a 'name'")
        if "source" not in item or "target" not in item:
            raise ValueError(f"Job '{item['name']}' requires source and target")
        result.append(Job(item["name"], item["source"], item["target"]))
    return result
