"""Compare local scoring with the authenticated league's ESPN scoring items."""

from import_espn import DIRECT, DEFENSE


def audit_scoring(config, snapshot):
    items = {int(item["statId"]): item for item in snapshot["settings"]["scoringSettings"]["scoringItems"]}
    used = set()

    def points(identity, position):
        used.add(identity)
        item = items.get(identity, {})
        return item.get("pointsOverrides", {}).get(str(position), item.get("points", 0))

    groups = {name: [[identity]] for name, identity in (DIRECT | DEFENSE).items()}
    groups.update({
        "two_point_conversions": [[62, 19], [62, 26], [62, 44]],
        "return_tds": [[101], [102]],
        "field_goals_50_plus": [[74, 198], [74, 201]],
        "defensive_tds": [[93], [94, 103], [94, 104]],
        "points_allowed_14_20": [[92], [121]],
        "points_allowed_21_27": [[121], [122]],
        "points_allowed_35_plus": [[124], [125]],
        "passing_300_bonus_count": [[17]],
        "passing_400_bonus_count": [[18]],
        "rushing_100_bonus_count": [[37]],
        "rushing_200_bonus_count": [[38]],
        "receiving_100_bonus_count": [[56]],
        "receiving_200_bonus_count": [[57]],
    })
    mismatches = []
    for name, alternatives in groups.items():
        positions = [16] if name.startswith(("defensive_", "points_allowed_")) else [1, 2, 3, 4, 5]
        if name == "return_tds":
            positions.append(16)
        expected = config["scoring"].get(name, 0)
        # Local threshold bonuses stack; ESPN's yardage bands are disjoint.
        for high, low in [("400", "300"), ("200", "100")]:
            if f"_{high}_bonus_count" in name:
                expected += config["scoring"].get(name.replace(high, low), 0)
        coefficients = sorted({sum(points(identity, position) for identity in ids)
                               for ids in alternatives for position in positions})
        if any(abs(value - expected) > 1e-9 for value in coefficients):
            mismatches.append({"field": name, "local": expected, "espn": coefficients})
    for name, value in config["scoring"].items():
        if name not in groups and value:
            mismatches.append({"field": name, "local": value, "espn": None})
    unsupported = sorted(identity for identity, item in items.items() if identity not in used
                         and (item.get("points", 0) or any(item.get("pointsOverrides", {}).values())))
    warnings = []
    if mismatches:
        labels = {"field_goals_50_plus": "field goals of 50+ yards"}
        fields = ", ".join(dict.fromkeys(
            "defense points allowed" if item["field"].startswith("points_allowed_")
            else labels.get(item["field"], item["field"].replace("_", " "))
            for item in mismatches))
        warnings.append(f"Scoring differs from ESPN: {fields}. Analyses still use local scoring; roster refresh does not import scoring settings.")
    if unsupported:
        warnings.append("ESPN also scores rules the local model cannot represent. "
                        "Totals and kicker/defense comparisons are not exact ESPN league values.")
    return {"matches": not mismatches and not unsupported, "mismatches": mismatches,
            "unsupported_stat_ids": unsupported, "warnings": warnings}
