"""Translate supported ESPN scoring rules without merging differently weighted outcomes."""
import math

from import_espn import DIRECT, DEFENSE, EXACT_DEFENSE, LONG_BONUSES

LEGACY_BANDS = {"field_goals_50_plus", "points_allowed_14_20", "points_allowed_21_27", "points_allowed_35_plus"}


def scoring_translation(snapshot):
    settings = snapshot["settings"]["scoringSettings"]
    items = {}
    for item in settings["scoringItems"]:
        identity = int(item["statId"])
        if identity in items:
            raise ValueError(f"Duplicate ESPN scoring item {identity}")
        for value in [item.get("points", 0), *item.get("pointsOverrides", {}).values()]:
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"Invalid ESPN coefficient for stat {identity}")
        items[identity] = item
    used, unsupported, conflicts = set(), set(), []

    def points(identity, position):
        used.add(identity)
        item = items.get(identity, {})
        if item.get("isReverseItem"):
            unsupported.add(identity)
        return item.get("pointsOverrides", {}).get(str(position), item.get("points", 0))

    groups = {name: [[identity]] for name, identity in (DIRECT | DEFENSE | EXACT_DEFENSE).items()
              if name not in LEGACY_BANDS}
    groups.update({
        "two_point_conversions": [[62, 19], [62, 26], [62, 44]],
        "return_tds": [[101], [102]],
        "field_goals_50_59": [[74, 198]], "field_goals_60_plus": [[74, 201]],
        "defensive_tds": [[93], [94, 103], [94, 104]],
        "passing_300_bonus_count": [[17]], "passing_400_bonus_count": [[18]],
        "rushing_100_bonus_count": [[37]], "rushing_200_bonus_count": [[38]],
        "receiving_100_bonus_count": [[56]], "receiving_200_bonus_count": [[57]],
    })
    result = {name: 0.0 for name in LEGACY_BANDS | set(LONG_BONUSES)}
    for name, alternatives in groups.items():
        positions = [16] if name.startswith(("defensive_", "points_allowed_", "yards_allowed_")) else [1, 2, 3, 4, 5]
        if name == "defensive_tds":
            positions.extend([1, 2, 3, 4, 5])
        elif name in {"return_tds", "two_point_returns", "one_point_safeties"}:
            positions.append(16)
        coefficients = sorted({sum(points(identity, position) for identity in ids)
                               for ids in alternatives for position in positions})
        if len(coefficients) != 1:
            conflicts.append({"field": name, "espn": coefficients})
        else:
            result[name] = coefficients[0]
    for kind, high, low in [("passing", 400, 300), ("rushing", 200, 100), ("receiving", 200, 100)]:
        high_name, low_name = f"{kind}_{high}_bonus_count", f"{kind}_{low}_bonus_count"
        if high_name in result and low_name in result:
            result[high_name] -= result[low_name]
    unsupported.update(identity for identity, item in items.items() if identity not in used
                       and (item.get("points", 0) or any(item.get("pointsOverrides", {}).values())))
    league_bonuses = {key: settings[key] for key in ("homeTeamBonus", "playoffHomeTeamBonus") if settings.get(key, 0)}
    if league_bonuses:
        conflicts.append({"field": "league_team_bonus", "espn": league_bonuses})
    return result, conflicts, sorted(unsupported)


def translate_scoring(snapshot):
    result, conflicts, unsupported = scoring_translation(snapshot)
    if conflicts or unsupported:
        raise ValueError(f"ESPN scoring cannot be represented exactly: conflicting rules {conflicts}; unsupported stat IDs {unsupported}")
    return result


def audit_scoring(config, snapshot):
    translated, conflicts, unsupported = scoring_translation(snapshot)
    mismatches = [{"field": name, "local": config["scoring"].get(name, 0), "espn": [value]}
                  for name, value in translated.items() if abs(config["scoring"].get(name, 0) - value) > 1e-9]
    mismatches.extend({"field": row["field"], "local": config["scoring"].get(row["field"], 0), "espn": row["espn"]}
                      for row in conflicts)
    mismatches.extend({"field": name, "local": value, "espn": None} for name, value in config["scoring"].items()
                      if name not in translated and name not in {row["field"] for row in conflicts} and value)
    warnings = []
    if mismatches:
        fields = ", ".join(sorted({"defense scoring" if row["field"].startswith(("points_allowed_", "yards_allowed_"))
                                  else row["field"].replace("_", " ") for row in mismatches}))
        warnings.append(f"Scoring differs from ESPN: {fields}. Analyses use local scoring until the verified settings are imported.")
    if unsupported:
        warnings.append("ESPN scores unsupported stat IDs: " + ", ".join(map(str, unsupported)))
    return {"matches": not mismatches and not unsupported, "mismatches": mismatches,
            "unsupported_stat_ids": unsupported, "warnings": warnings}
