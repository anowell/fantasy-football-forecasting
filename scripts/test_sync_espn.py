import copy
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

from sync_espn import NoRedirect, atomic_bytes, credentials, fetch, normalize, reconciliation


def fixture():
    def entry(identity, slot):
        return {"playerId": identity, "lineupSlotId": slot,
                "playerPoolEntry": {"player": {"id": identity, "fullName": f"Player {identity}",
                                               "eligibleSlots": [0, 2, 7, 20, 21, 23]}}}
    return {"id": 42, "seasonId": 2026, "scoringPeriodId": 4,
            "status": {"currentMatchupPeriod": 3},
            "settings": {"size": 2, "name": "Example",
                         "rosterSettings": {"lineupSlotCounts": {"0": 1, "2": 2, "20": 2, "21": 1, "23": 1}},
                         "scoringSettings": {"scoringItems": [{"statId": 53, "points": 1}]}},
            "teams": [{"id": 3, "name": "Mine", "owners": ["PRIVATE"],
                       "roster": {"entries": [entry(1, 2), entry(2, 2), entry(3, 23), entry(4, 20), entry(5, 21)]}},
                      {"id": 9, "name": "Opponent", "roster": {"entries": [entry(6, 0)]}}],
            "schedule": [{"id": 1, "matchupPeriodId": 3,
                          "home": {"teamId": 3, "totalPoints": 90, "pointsByScoringPeriod": {"4": 90}},
                          "away": {"teamId": 9, "totalPoints": 80}}]}


class Snapshot(unittest.TestCase):
    def normalized(self, payload=None, **kwargs):
        return normalize(payload or fixture(), {i: f"p{i}" for i in range(1, 7)},
                         {f"p{i}": {} for i in range(1, 7)}, 42, 2026, 3, **kwargs)

    def test_preserves_submitted_lineup_reserve_and_periods(self):
        snapshot = self.normalized(team_map={"9": "opponent"})
        entries = {entry["player_id"]: entry for entry in snapshot["rosters"]}
        self.assertEqual(entries["p1"]["slot"], "espn-2-1")
        self.assertEqual(entries["p2"]["slot"], "espn-2-2")
        self.assertEqual(entries["p3"]["espn_lineup_slot_id"], 23)
        self.assertEqual(entries["p4"]["status"], "bench")
        self.assertEqual(entries["p5"]["status"], "reserve")
        self.assertIsNone(entries["p5"]["slot"])
        self.assertEqual((snapshot["scoring_period_id"], snapshot["matchup_period_id"]), (4, 3))
        self.assertEqual(snapshot["matchups"][0]["away"]["team_id"], "opponent")
        self.assertNotIn("PRIVATE", json.dumps(snapshot))

    def test_reordering_is_idempotent_and_team_rename_retains_identity(self):
        original = fixture()
        reordered = copy.deepcopy(original)
        reordered["teams"].reverse()
        reordered["teams"][1]["roster"]["entries"].reverse()
        self.assertEqual(self.normalized(original), self.normalized(reordered))
        reordered["teams"][1]["name"] = "New name"
        self.assertEqual(self.normalized(reordered)["teams"][0]["id"], "me")
        self.assertNotEqual(self.normalized(original)["semantic_sha256"], self.normalized(reordered)["semantic_sha256"])

    def test_incomplete_malformed_and_ambiguous_snapshots_fail(self):
        changes = [lambda p: p.update(id=99), lambda p: p.update(seasonId=2025),
                   lambda p: p["teams"].pop(), lambda p: p["teams"][0].pop("roster"),
                   lambda p: p.pop("schedule"), lambda p: p["settings"].pop("scoringSettings"),
                   lambda p: p["teams"][1].update(id=3),
                   lambda p: p["teams"][0]["roster"]["entries"][0].update(playerId=999),
                   lambda p: p["teams"][0]["roster"]["entries"][0].update(lineupSlotId=99),
                   lambda p: p["schedule"][0]["away"].update(teamId=999)]
        for change in changes:
            payload = fixture()
            change(payload)
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.normalized(payload)
        with self.assertRaisesRegex(ValueError, "one-to-one"):
            self.normalized(team_map={"9": "me"})

    def test_unknown_players_duplicates_and_capacity_fail(self):
        payload = fixture()
        entry = payload["teams"][0]["roster"]["entries"][0]
        entry["playerId"] = entry["playerPoolEntry"]["player"]["id"] = 999
        with self.assertRaisesRegex(ValueError, "Unmapped"):
            self.normalized(payload)
        payload = fixture()
        payload["teams"][1]["roster"]["entries"] = [payload["teams"][0]["roster"]["entries"][0]]
        with self.assertRaisesRegex(ValueError, "Duplicate player ownership"):
            self.normalized(payload)
        payload = fixture()
        payload["settings"]["rosterSettings"]["lineupSlotCounts"]["2"] = 1
        with self.assertRaisesRegex(ValueError, "capacity"):
            self.normalized(payload)

    def test_explicit_empty_roster_distinguished_from_empty_league(self):
        payload = fixture()
        payload["teams"][1]["roster"]["entries"] = []
        self.assertEqual(len(self.normalized(payload)["rosters"]), 5)
        payload["teams"][0]["roster"]["entries"] = []
        with self.assertRaisesRegex(ValueError, "empty league"):
            self.normalized(payload)


class Transport(unittest.TestCase):
    def test_credentials_only_read_named_keys_and_saved_session_wins(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("OTHER_SECRET=ignore\nESPN_SWID='{id}'\nESPN_S2=old\n")
            with patch.dict(os.environ, {"ESPN_S2": "session"}, clear=True):
                self.assertEqual(credentials(path), "SWID={id}; espn_s2=old")
            path.write_text("ESPN_SWID=id\n")
            with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, "both"):
                credentials(path)

    def test_network_is_get_only_and_manifest_never_contains_credentials(self):
        class Opener:
            def open(self, request, timeout):
                self.request = request
                response = io.BytesIO(json.dumps(fixture()).encode())
                response.headers = {"Content-Type": "application/json", "Date": "today"}
                return response
        opener = Opener()
        _, _, manifest = fetch(42, 2026, "SWID=secret; espn_s2=secret", opener)
        self.assertEqual(opener.request.method, "GET")
        self.assertNotIn("secret", json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "not forwarded"):
            NoRedirect().redirect_request(None, None, 302, "", {}, "https://other.example/")

    def test_auth_and_html_fail_safely(self):
        class Opener:
            def open(self, request, timeout):
                raise urllib.error.HTTPError(request.full_url, 401, "PRIVATE secret", {}, None)
        with self.assertRaisesRegex(ValueError, "needs authentication") as error:
            fetch(42, 2026, opener=Opener())
        self.assertNotIn("secret", str(error.exception))
        class Html:
            def open(self, request, timeout):
                response = io.BytesIO(b"<html>login</html>")
                response.headers = {"Content-Type": "text/html"}
                return response
        with self.assertRaisesRegex(ValueError, "not JSON"):
            fetch(42, 2026, opener=Html())

    def test_raw_bytes_and_restrictive_permissions_are_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "snapshot.json"
            atomic_bytes(path, b'{ "id": 42 }\n')
            self.assertEqual(path.read_bytes(), b'{ "id": 42 }\n')
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)


class Reconciliation(unittest.TestCase):
    def setup_snapshot(self):
        payload = fixture()
        payload["teams"][0]["roster"]["entries"].pop()
        snapshot = normalize(payload, {i: f"p{i}" for i in range(1, 7)},
                             {f"p{i}": {} for i in range(1, 7)}, 42, 2026, 3, {"9": "rival"})
        snapshot["observed_at"] = 1000
        config = {"season": 2026, "my_team": "me", "teams": [{"id": "me"}, {"id": "rival"}],
                  "starters": [{"id": "qb", "positions": ["QB"]}, {"id": "rb1", "positions": ["RB"]},
                               {"id": "rb2", "positions": ["RB"]}, {"id": "flex", "positions": ["RB", "WR", "TE"]}],
                  "bench_slots": 2, "reserve_slots": 1}
        return snapshot, {"revision": 7, "config": config, "rosters": []}

    def test_one_atomic_batch_drops_before_adds_and_keeps_existing_acquisition(self):
        snapshot, state = self.setup_snapshot()
        state["rosters"] = [{"player_id": "p1", "team_id": "me", "slot": None,
                             "acquired_at": 123, "source": "draft", "draft_pick": 1},
                            {"player_id": "p6", "team_id": "me", "slot": "qb"}]
        command = reconciliation(snapshot, state)
        self.assertEqual(command["expected_revision"], 7)
        actions = command["action"]["actions"]
        self.assertEqual(actions[0], {"action": "drop", "team": "me", "player": "p6"})
        self.assertEqual([action for action in actions if action["player"] == "p1"],
                         [{"action": "set_slot", "team": "me", "player": "p1", "slot": "rb1"}])
        self.assertTrue(any(action["player"] == "p3" and action["slot"] == "flex" for action in actions))
        self.assertEqual(state["rosters"][0]["acquired_at"], 123)
        self.assertEqual(reconciliation(snapshot, state), command)
        state["revision"] = 8
        self.assertNotEqual(reconciliation(snapshot, state)["id"], command["id"])

    def test_repeated_snapshot_is_noop(self):
        snapshot, state = self.setup_snapshot()
        command = reconciliation(snapshot, state)
        state["rosters"] = [{"player_id": row["player"], "team_id": row["team"], "slot": row["slot"]}
                            for row in command["action"]["actions"]]
        self.assertEqual(reconciliation(snapshot, state)["action"]["actions"], [])

    def test_rejects_unmapped_teams_mismatched_slots_and_reserve_capacity(self):
        snapshot, state = self.setup_snapshot()
        state["config"]["teams"][1]["id"] = "wrong"
        with self.assertRaisesRegex(ValueError, "team-map"):
            reconciliation(snapshot, state)
        snapshot, state = self.setup_snapshot()
        state["config"]["starters"].pop()
        with self.assertRaisesRegex(ValueError, "starting slots"):
            reconciliation(snapshot, state)
        snapshot, state = self.setup_snapshot()
        state["config"]["reserve_slots"] = 0
        with self.assertRaisesRegex(ValueError, "reserve capacity"):
            reconciliation(snapshot, state)

    def test_new_reserve_ownership_is_added_then_reserved_atomically(self):
        snapshot, state = self.setup_snapshot()
        snapshot["rosters"].append({"player_id": "p5", "team_id": "me", "status": "reserve", "slot": None})
        actions = reconciliation(snapshot, state)["action"]["actions"]
        add = {"action": "add", "team": "me", "player": "p5", "slot": None, "source": "ESPN roster observation"}
        reserve = {"action": "set_reserve", "team": "me", "player": "p5", "reserve": True}
        self.assertIn(add, actions)
        self.assertIn(reserve, actions)
        self.assertLess(actions.index(add), actions.index(reserve))

    def test_reserve_move_preserves_acquisition_and_repeat_is_noop(self):
        snapshot, state = self.setup_snapshot()
        first = reconciliation(snapshot, state)["action"]["actions"]
        state["rosters"] = [{"player_id": row["player"], "team_id": row["team"], "slot": row["slot"],
                             "reserve": False, "acquired_at": 123, "source": "draft", "draft_pick": index}
                            for index, row in enumerate(first, 1)]
        snapshot["rosters"][0].update(status="reserve", slot=None)
        original = copy.deepcopy(state["rosters"][0])
        self.assertEqual(reconciliation(snapshot, state)["action"]["actions"],
                         [{"action": "set_reserve", "team": "me", "player": "p1", "reserve": True}])
        self.assertEqual(state["rosters"][0], original)
        state["rosters"][0].update(reserve=True, slot=None)
        self.assertEqual(reconciliation(snapshot, state)["action"]["actions"], [])

    def test_return_from_reserve_restores_submitted_starting_slot_after_activation(self):
        snapshot, state = self.setup_snapshot()
        first = reconciliation(snapshot, state)["action"]["actions"]
        state["rosters"] = [{"player_id": row["player"], "team_id": row["team"], "slot": row["slot"]}
                            for row in first]
        state["rosters"][0].update(reserve=True, slot=None)
        self.assertEqual(reconciliation(snapshot, state)["action"]["actions"],
                         [{"action": "set_reserve", "team": "me", "player": "p1", "reserve": False},
                          {"action": "set_slot", "team": "me", "player": "p1", "slot": "rb1"}])

    def test_return_from_reserve_to_bench_preserves_ownership(self):
        snapshot, state = self.setup_snapshot()
        first = reconciliation(snapshot, state)["action"]["actions"]
        state["rosters"] = [{"player_id": row["player"], "team_id": row["team"], "slot": row["slot"]}
                            for row in first]
        state["rosters"][3].update(reserve=True)
        self.assertEqual(reconciliation(snapshot, state)["action"]["actions"],
                         [{"action": "set_reserve", "team": "me", "player": "p4", "reserve": False}])

    def test_rejects_batch_limit_without_partial_apply(self):
        snapshot, state = self.setup_snapshot()
        state["rosters"] = [{"player_id": f"old{i}", "team_id": "me", "slot": None} for i in range(101)]
        with self.assertRaisesRegex(ValueError, "100-operation"):
            reconciliation(snapshot, state)


if __name__ == "__main__":
    unittest.main()
