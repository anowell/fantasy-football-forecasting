"""Record missing projections without erasing their historical observations."""
import json


def withdrawals(previous_path, evidence, source, season, scopes):
    previous = json.loads(previous_path.read_text())
    previous = previous.get("state", previous).get("evidence", [])
    present = {(row["player_id"], row["week"]) for row in evidence}
    result = {}
    for scope in scopes:
        latest = {}
        for row in previous:
            if (row["kind"] != "projection" or row["source"] != source
                    or row["season"] != season or row["week"] not in scope["weeks"]
                    or row["player_id"] not in scope["player_ids"]
                    or row["known_at"] > scope["known_at"]):
                continue
            key = (row["player_id"], row["week"])
            if key not in latest or (row["known_at"], row["effective_at"]) > (latest[key]["known_at"], latest[key]["effective_at"]):
                latest[key] = row
        for key, row in latest.items():
            if key in present or row.get("withdrawn", False):
                continue
            if row["known_at"] == scope["known_at"]:
                raise ValueError("Conflicting projection snapshot at the same source timestamp")
            result[key] = {"player_id": key[0], "season": season, "week": key[1],
                           "kind": "projection", "source": source,
                           "known_at": scope["known_at"], "effective_at": scope["known_at"],
                           "withdrawn": True, "points": None, "stats": None,
                           "opportunity": None}
    return sorted(result.values(), key=lambda row: (row["player_id"], row["week"] or 0))
