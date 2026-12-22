from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from lakehouse.settings import settings


class NessieError(RuntimeError):
    pass


def _request(method: str, path: str, payload: dict | None = None) -> Any:
    url = f"{settings.nessie_uri}{path}"
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read().decode("utf-8")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise NessieError(f"{exc.code} {url}: {detail}") from exc


def list_references() -> list[dict]:
    return _request("GET", "/api/v2/trees").get("references", [])


def get_reference(name: str) -> dict:
    encoded = urllib.parse.quote(name, safe="")
    return _request("GET", f"/api/v2/trees/{encoded}")["reference"]


def create_branch(name: str, source: str = "main") -> dict:
    parent = get_reference(source)
    query = urllib.parse.urlencode({"name": name, "type": "BRANCH"})
    body = {"type": parent["type"], "name": parent["name"], "hash": parent["hash"]}
    return _request("POST", f"/api/v2/trees?{query}", body)["reference"]


def delete_branch(name: str) -> dict:
    reference = get_reference(name)
    encoded = urllib.parse.quote(name, safe="")
    return _request("DELETE", f"/api/v2/trees/{encoded}@{reference['hash']}")


def assign_branch(name: str, target_hash: str, expected_hash: str) -> dict:
    encoded = urllib.parse.quote(name, safe="")
    body = {"type": "BRANCH", "name": name, "hash": target_hash}
    return _request("PUT", f"/api/v2/trees/{encoded}@{expected_hash}", body)["reference"]


def create_tag(name: str, source: str = "main") -> dict:
    parent = get_reference(source)
    query = urllib.parse.urlencode({"name": name, "type": "TAG"})
    body = {"type": parent["type"], "name": parent["name"], "hash": parent["hash"]}
    return _request("POST", f"/api/v2/trees?{query}", body)["reference"]


def merge_branch(source: str, target: str = "main", message: str = "merge branch") -> dict:
    source_ref = get_reference(source)
    target_ref = get_reference(target)
    body = {
        "fromRefName": source,
        "fromHash": source_ref["hash"],
        "dryRun": False,
        "message": message,
    }
    encoded_target = urllib.parse.quote(f"{target}@{target_ref['hash']}", safe="")
    return _request("POST", f"/api/v2/trees/{encoded_target}/history/merge", body)


def commit_log(ref: str = "main", limit: int = 20) -> list[dict]:
    encoded = urllib.parse.quote(ref, safe="")
    result = _request("GET", f"/api/v2/trees/{encoded}/history?maxRecords={limit}")
    return result.get("logEntries", result.get("operations", []))
