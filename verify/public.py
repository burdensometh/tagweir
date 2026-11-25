
"""External client driving a live Compose network via the public HTTP API."""

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

URL = os.environ.get("TAGWEIR_URL", "http://api:8080").rstrip("/")
COLLECTION = "/v1/collections/handoff"


def request(method, path, payload=None, expected=200, token=None, raw=False):
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(URL + path, data, headers, method=method)
    try:
        response = urllib.request.urlopen(req, timeout=12)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        body = response.read()
        assert response.code == expected, (method, path, expected, response.code, body[:700])
        return body if raw else json.loads(body)


def get(path="", **query):
    return request("GET", COLLECTION + path + ("?" + urllib.parse.urlencode(query) if query else ""))


def post(path, body=None, code=200, writer=False):
    name = "TAGWEIR_WRITER_TOKEN" if writer else "TAGWEIR_CONTROL_TOKEN"
    return request("POST", COLLECTION + path, body, code, os.environ.get(name))


def observed(path, **query):
    return request("GET", COLLECTION + path + ("?" + urllib.parse.urlencode(query) if query else ""),
                   token=os.environ.get("TAGWEIR_CONTROL_TOKEN"))


def change(artifact, version, value="", **flags):
    return {"artifact": artifact, "label": "qa", "version": version, "value": value, **flags}


def write(key, *changes, code=201):
    return post("/revisions", {"key": key, "author": "operator", "changes": changes}, code, True)


def until(description, observation, predicate, seconds=75):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        last = observation()
        if predicate(last):
            return last
        time.sleep(0.1)
    raise AssertionError(f"{description} did not arrive: {last!r}")


def head(artifact, **query):
    return get("/artifacts/" + artifact + "/labels/qa", **query)


def seed():
    assert request("GET", "/healthz")["status"] == "ready"
    request("POST", "/v1/collections", {"id": "handoff", "title": "Version labels at handoff"}, 201,
            os.environ.get("TAGWEIR_CONTROL_TOKEN"))
    for name in ("lane-a", "lane-b", "reference"):
        post("/artifacts", {"id": name, "description": "Synthetic release artifact"}, 201, True)
    first = write("reference-initial", change("reference", 1, "received"), change("reference", 2, "released"))
    assert [row["seq"] for row in first["revisions"]] == [1, 2]
    for batch in range(12):
        changes = [change("reference", 1, f"historical-{batch}-{item}") for item in range(4)]
        write(f"import-{batch}", *changes)
    assert head("reference")["revision"]["value"] == "released"
    assert head("reference", version=1)["revision"]["value"] == "historical-11-3"
    early = observed("/comparison", through=50)
    assert early["projection_count"] == 0 and early["legacy_count"] == 50
    job = post("/backfill", {"page_size": 2, "paused": True}, 201)
    assert job["through"] == 50 and job["cursor"] == 0 and job["state"] == "paused"
    for name, mode in (("all-tags", "all"), ("current-tags", "current")):
        post("/subscriptions", {"id": name, "artifact_prefix": "reference", "mode": mode, "after": 0}, 201)
    post("/subscriptions/all-tags/pause")
    p = post("/routes", {"id": "to-shadow", "expected_epoch": 1, "destination": "projection",
                         "requester": "shift-lead", "reason": "Hand over tag reads"}, 201)
    assert p["requires_through"] == 50
    print(json.dumps({"phase": "seed", "frozen": job["through"], "proposal": p["id"]}), flush=True)


def lane_progress():
    result = {}
    for name in ("lane-a", "lane-b"):
        info = head(name)
        result[name] = (info["epoch"], info["source"], info["revision"]["seq"])
    return result


def lane_started():
    try:
        return lane_progress()
    except AssertionError as err:
        sample = err.args[0]
        if not isinstance(sample, tuple) or sample[3] != 404:
            raise
        return {}


def writers_advance(previous, epoch, source):
    def active(current):
        return bool(current) and all(
            current[name][0:2] == (epoch, source) and current[name][2] > previous[name][2]
            for name in previous
        )

    result = until(f"both writer heads to advance at epoch {epoch}", lane_started, active)
    print(json.dumps({"phase": "both-writers-advanced", "before": previous, "after": result}), flush=True)
    return result


def receipt_check(name, through):
    sub = until(name, lambda: get("/subscriptions/" + name), lambda row: row["through"] >= through)
    rows = []
    after = 0
    while True:
        result = get("/subscriptions/" + name + "/receipts", through=through, after=after, limit=7)
        rows.extend(result["rows"])
        if not result["more"]:
            break
        after = result["next"]
    ids = [receipt["event"]["id"] for receipt in rows]
    assert len(set(ids)) == len(ids)
    assert through <= sub["through"]
    return [receipt["event"]["revision"] for receipt in rows]


def live():
    started = until("independent writers", lane_started, bool)
    backlog = get("/backfill")
    assert backlog["cursor"] == 0 and backlog["state"] == "paused"
    first_denial = post("/proposals/to-shadow/approve", {"actor": "reviewer"}, 409)
    assert first_denial["code"] == "behind"
    assert post("/proposals/to-shadow/approve", {"actor": "shift-lead"}, 403)["code"] == "forbidden"
    early_tail = writers_advance(started, 1, "legacy")

    earlier = get("/history", artifact="reference", limit=5)
    assert earlier["source"] == "legacy" and earlier["cursor"]
    newer = write("release-v3", change("reference", 3, "shipped", expect_revision=0))["revisions"][0]
    hist = write("late-v1", change("reference", 1, "refurbished"))["revisions"][0]
    assert hist["category"] == "historical"
    assert head("reference")["revision"]["seq"] == newer["seq"]
    assert head("reference", version=1)["revision"]["seq"] == hist["seq"]

    reuse = write("late-v1", change("reference", 1, "refurbished"), code=200)
    assert reuse["reused"] and reuse["revisions"][0]["seq"] == hist["seq"]
    assert write("late-v1", change("reference", 1, "conflict"), code=409)["code"] == "conflict"
    rejected = write("atomic-check", change("reference", 8, "false head"),
                     change("reference", 1, "bad previous", expect_revision=0), code=409)
    assert rejected["code"] == "stale_revision"
    assert get("/history", artifact="reference", version=8)["rows"] == []
    assert head("reference")["revision"]["version"] == 3

    manual = post("/backfill/step")
    assert manual["witness"]["first"] == 1 and manual["witness"]["last"] == 2
    assert observed("/backfill/coverage")["witnessed_revisions"] == 2
    midway = writers_advance(early_tail, 1, "legacy")
    post("/backfill/resume")
    job = until("persistent witness covering the freeze", lambda: get("/backfill"),
                lambda v: v["state"] == "complete")
    assert job["cursor"] == job["through"] == 50 and job["seen"] == 50
    assert get("/subscriptions/all-tags")["through"] == 0
    until("publication freeze", lambda: get("/delivery"), lambda v: v["published"] >= 50)
    approval = post("/proposals/to-shadow/approve", {"actor": "reviewer"})
    assert approval["state"] == "applied" and approval["resulting_epoch"] == 2
    assert post("/proposals/to-shadow/approve", {"actor": "reviewer"}) == approval
    shadow = writers_advance(midway, 2, "projection")
    assert head("reference")["revision"]["seq"] == newer["seq"]
    assert head("reference", version=1)["revision"]["seq"] == hist["seq"]

    next_page = get("/history", cursor=earlier["cursor"])
    assert next_page["source"] == "legacy"
    assert next_page["through"] == earlier["through"] and next_page["rows"][0]["seq"] == 6
    audit = observed("/comparison", through=hist["seq"])
    assert audit["legacy_count"] == audit["projection_count"] == hist["seq"], audit
    assert audit["difference_count"] == 0, audit
    assert observed("/integrity", through=hist["seq"])["findings"] == []

    raw = request("GET", COLLECTION + "/export?limit=5&artifact=reference&through=" + str(hist["seq"]),
                  raw=True)
    records = [json.loads(line) for line in raw.splitlines()]
    assert records[0]["view"]["source"] == "projection"
    assert records[-1] == {"type": "complete", "count": 52}
    assert [l["revision"]["seq"] for l in records[1:-1]][-2:] == [newer["seq"], hist["seq"]]

    roll = post("/routes", {"id": "to-legacy", "expected_epoch": 2, "destination": "legacy",
                           "requester": "shift-lead", "reason": "Verify reversible route"}, 201)
    assert roll["state"] == "pending"
    assert post("/proposals/to-legacy/approve", {"actor": "reviewer"})["resulting_epoch"] == 3
    writers_advance(shadow, 3, "legacy")
    assert [entry["source"] for entry in get("/routes")] == ["legacy", "projection", "legacy"]
    post("/subscriptions/all-tags/resume")
    all_rows = receipt_check("all-tags", hist["seq"])
    current = receipt_check("current-tags", hist["seq"])
    assert len(all_rows) == 52 and [r["seq"] for r in all_rows[-2:]] == [newer["seq"], hist["seq"]]
    assert [r["seq"] for r in current] == [1, 2, newer["seq"]]
    print(json.dumps({"phase": "complete", "sources": ["legacy", "projection", "legacy"],
                      "frozen": job["through"], "history_and_receipts": len(all_rows),
                      "last_historical": hist["seq"], "last_current": newer["seq"]}), flush=True)


if __name__ == "__main__":
    {"seed": seed, "live": live}[sys.argv[1]]()
