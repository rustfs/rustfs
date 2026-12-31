# Compile each profile once. Split uploads, not builds, across the eight
# upload steps in fuzz.yml. Both producer and consumers use the same map.
if type != "array" or any(.[]; test("^[a-z0-9_]+$") | not) or length != (unique | length)
then error("invalid fuzz target selection")
else . end |
[
  {profile: "core", targets: map(select(. != "fuzz_s3_select_sql"))},
  {profile: "s3-select", targets: map(select(. == "fuzz_s3_select_sql"))}
] | map(select(.targets != []) | .parts = ([8, (.targets | length)] | min)) as $groups |
{include: ($groups | map({profile, parts, targets_csv: (.targets | join(","))}))} as $matrix |
[$groups[] as $group | $group.targets | to_entries[] |
  {key: .value, value: "\($group.profile)-\(.key % $group.parts)"}
] | from_entries as $artifacts |
"matrix=\($matrix | tojson)", "artifacts=\($artifacts | tojson)"
