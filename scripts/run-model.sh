#!/usr/bin/env bash
# Checks every configuration in one model directory and says whether each
# one did what it is supposed to:
#   - a config whose name ends in Bug.cfg is EXPECTED TO FAIL (a mutation,
#     a known bug, or a reachability probe), so it must report a violation
#     or a deadlock;
#   - every other config must pass.
# A config names its module on a "\* SPEC: Name.tla" line; without one, the
# module whose name is the longest prefix of the config's name is used.
# A Bug config only counts as failing if TLC reports a violated property or
# a deadlock: a parse or evaluation error is a broken model, not a finding.
# A Bug config names the property it must violate on a "\* EXPECT: Name" line
# ("Deadlock" for a deadlock). It then counts only if TLC reports exactly that
# property: a config that fails on some other invariant (for example after an
# edit that swaps the INVARIANT line) is WRONG, not "as expected". A Bug
# config without an EXPECT line is accepted on any violation and flagged
# "(no EXPECT)" so the gap is visible.
#
# Usage: scripts/run-model.sh specs/blockfetch [config-name-glob]
# Environment: WORKERS (default auto) sets the TLC worker count.
set -uo pipefail

dir="${1:?usage: scripts/run-model.sh specs/<model-directory> [glob]}"
glob="${2:-*}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root/$dir" || exit 2

ok=0
wrong=0
for cfg in $glob.cfg; do
  name="${cfg%.cfg}"
  tla="$(sed -n 's/^\\\* *SPEC: *//p' "$cfg")"
  if [[ -z "$tla" ]]; then
    best=0
    for candidate in *.tla; do
      base="${candidate%.tla}"
      if [[ "$name" == "$base"* && ${#base} -gt $best ]]; then
        tla="$candidate"
        best=${#base}
      fi
    done
    tla="${tla:-$name.tla}"
  fi
  if "$root/bin/tlc" -workers "${WORKERS:-auto}" -config "$cfg" "$tla" >"/tmp/run-model.$$.out" 2>&1; then
    passed=yes
  elif grep -qE 'is violated|properties were violated|Deadlock reached' "/tmp/run-model.$$.out"; then
    passed=no
  else
    passed=broken
  fi
  rm -rf states
  want="$(sed -n 's/^\\\* *EXPECT: *//p' "$cfg" | head -1)"
  got=""
  if [[ "$passed" == no ]]; then
    if grep -q 'Deadlock reached' "/tmp/run-model.$$.out"; then
      got=Deadlock
    else
      got="$(sed -n -E 's/^Error: (Invariant|Action property|Temporal property|Property) ([A-Za-z0-9_]+) is violated.*/\2/p; s/^Error: Invariant ([A-Za-z0-9_]+) is violated.*/\1/p' "/tmp/run-model.$$.out" | head -1)"
      # TLC does not name the property of a liveness violation; a liveness Bug
      # config lists exactly one PROPERTY, which is the one violated.
      if [[ -z "$got" ]] && grep -q 'Temporal properties were violated' "/tmp/run-model.$$.out"; then
        got="$(sed -n 's/^PROPERTY *//p' "$cfg" | head -1)"
      fi
    fi
  fi
  note=""
  if [[ "$passed" == no && "$name" == *Bug ]]; then
    if [[ -z "$want" ]]; then
      note=" (no EXPECT)"
    elif [[ "$got" != "$want" ]]; then
      passed=wrongprop
    else
      note=" [$got]"
    fi
  fi
  case "$name" in
    *Bug) expected=no ;;
    *)    expected=yes ;;
  esac
  if [[ "$passed" == "$expected" ]]; then
    ok=$((ok + 1))
    [[ "$expected" == yes ]] && echo "  pass   $cfg" || echo "  fails  $cfg (as expected)$note"
  else
    wrong=$((wrong + 1))
    if [[ "$passed" == wrongprop ]]; then
      echo "  WRONG  $cfg: violated '$got', expected '$want'"
    elif [[ "$passed" == broken ]]; then
      echo "  WRONG  $cfg: TLC could not check it (parse or evaluation error)"
    else
      echo "  WRONG  $cfg: expected $([[ $expected == yes ]] && echo pass || echo failure)"
    fi
    grep -E 'violated|Deadlock|Error' "/tmp/run-model.$$.out" | head -3 | sed 's/^/         /'
  fi
done
rm -f "/tmp/run-model.$$.out"
echo "$dir: $ok as expected, $wrong wrong"
[[ "$wrong" -eq 0 ]]
