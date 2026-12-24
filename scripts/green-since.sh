#!/usr/bin/env bash
# The last head of a pull request that every workflow passed on, and whether its newest head
# differs from it by a merge of main alone: such a head needs a check of the merge (scripts/
# train-check.sh, where the checkout has it), not the whole CI again.
#   scripts/green-since.sh <pr>         # exit 0: green, or merge-only since; 1: anything else
#   scripts/green-since.sh <pr> --diff  # and what the conflicts' resolutions wrote
#   scripts/green-since.sh test         # its own check
# It prints one `<word> <value>` a line:
#   head <sha>        the pull request's head
#   green <sha|none>  the newest head whose newest run of every workflow it started succeeded, the
#                     ones the whole change calls for (scripts/ci-paths.py needs) among them
#   main <sha>        the commit of main that the head holds
#   delta <kind>      none (the head is the green one), merge-only, or changed
#   conflict <file>   a file where git's own merge conflicts, so someone wrote the result: read it
#   changed <file>    a file that differs from git's merge and had no conflict: no merge wrote it
#
# The delta is a comparison of trees, not of commits: git merges the green head with the main that
# the new head holds, and the result is the new head's tree but for the conflicts. So a merge,
# several, a rebase and a squash are all one case, and an edit slipped into a merge commit is a
# change. It says nothing of whether the merge works: main's side is new to the green run.
set -euo pipefail
self=$(realpath "$0")
repo=${GITHUB_REPOSITORY:-aperiodic-io/leader0}

# The heads in `runs` (newest first: head, workflow, status, conclusion, name) that are green, newest
# first. A workflow's newest run decides; one that skipped every job (perf-gate.yml's, where the
# label's own workflow runs the gate) is as good as green; one of a draft (its name says so:
# `run-name` in the workflows) ran lint alone, and is not.
greens() { # <workflows that must have run>
  awk -F'\t' -v need="$1" '
    !($1 in seen) { seen[$1] = 1; order[++n] = $1 }
    !(($1, $2) in ran) { ran[$1, $2] = 1; if ($3 != "completed" || $4 !~ /^(success|skipped)$/ || $5 ~ /^draft: /) bad[$1] = 1 }
    END {
      k = split(need, w, " ")
      for (i = 1; i <= n; i++) {
        ok = !(order[i] in bad)
        for (j = 1; j <= k; j++) if (!((order[i], w[j]) in ran)) ok = 0
        if (ok) print order[i]
      }
    }'
}

delta() { # <green> <head> <main's commit in the head> [--diff]
  local out rc=0 tree files conflicts
  if [ "$1" = "$2" ]; then echo "delta none"; return; fi
  # (1: it conflicts, and the tree holds the markers)
  out=$(git -c core.quotePath=false merge-tree --write-tree --name-only --no-messages "$1" "$3") || rc=$?
  [ "$rc" -le 1 ] || { echo "green-since: git merge-tree failed ($rc)" >&2; exit 2; }
  tree=$(head -n 1 <<< "$out")
  conflicts=$(tail -n +2 <<< "$out" | sort -u)
  files=$(git -c core.quotePath=false diff --name-only --no-renames "$tree" "$2" | sort -u)
  local changed
  changed=$(comm -23 <(echo "$files") <(echo "$conflicts") | sed '/^$/d')
  if [ -z "$changed" ]; then echo "delta merge-only"; else echo "delta changed"; fi
  comm -12 <(echo "$files") <(echo "$conflicts") | sed '/^$/d; s/^/conflict /'
  sed '/^$/d; s/^/changed /' <<< "$changed"
  if [ "${4:-}" = --diff ]; then git --no-pager diff "$tree" "$2"; fi
  [ -z "$changed" ]
}

main() { # <pr> [--diff]
  local head ref from base green
  IFS=$'\t' read -r head ref from < <(gh api "repos/$repo/pulls/$1" --jq '[.head.sha, .head.ref, (.head.repo.full_name // "")] | @tsv')
  [ -n "$head" ] || { echo "green-since: no pull request $1" >&2; exit 2; }
  git fetch -q origin main "pull/$1/head"
  base=$(git merge-base "$head" origin/main)
  echo "head $head"
  # (300 runs of the branch: 60 pushes of five workflows. A branch name is reused, and by forks:
  # the head's repository is asked too, and an old change's green head differs in its tree)
  green=$(for p in 1 2 3; do
    gh api -X GET "repos/$repo/actions/runs?per_page=100&page=$p" -f branch="$ref" \
      --jq ".workflow_runs[] | select(.head_repository.full_name == \"$from\") | [.head_sha, (.path | split(\"/\")[-1] | rtrimstr(\".yml\")), .status, .conclusion // \"\", .display_title] | @tsv"
  done | greens "pr $("$(dirname "$self")/ci-paths.py" needs "$base...$head")" | sed -n 1p)
  echo "green ${green:-none}"
  [ -n "$green" ] || return 1
  # (a head that a force push replaced is on no branch: by its own name)
  git cat-file -e "$green^{commit}" 2> /dev/null || git fetch -q origin "$green"
  echo "main $base"
  delta "$green" "$head" "$base" "${2:-}"
}

test_() {
  local t r out bin
  t=$(mktemp -d)
  # shellcheck disable=SC2064 # (now: `t` is local)
  trap "rm -rf '$t'" EXIT
  bin=$t/bin
  mkdir -p "$bin" "$t/w"
  # the API's two answers: the pull request, and the runs ($t/runs: head, workflow, conclusion)
  cat > "$bin/gh" <<'STUB'
#!/usr/bin/env bash
case "$*" in
  *"/pulls/1 "*) printf '%s\tfeat\to/r\n' "$(git -C "$STUB/w" rev-parse feat)" ;;
  *"&page=1 "*) awk -F'\t' '{print $1 "\t" $2 "\tcompleted\t" $3 "\t" $4}' "$STUB/runs" ;;
esac
STUB
  chmod +x "$bin/gh"
  git init -q --bare "$t/o.git"
  g() { git -C "$t/w" -c user.name=t -c user.email=t@t "$@"; }
  edit() { printf '%s\n' "$2" > "$t/w/$1"; g add -A; g commit -qm "$1"; }
  # the scenario `$1`: the script's words since the header, on one line, are `$3`, and it exits `$2`
  expect() {
    local rc=0
    g push -qf origin main feat "feat:refs/pull/1/head"
    out=$(cd "$t/w" && STUB=$t PATH="$bin:$PATH" GITHUB_REPOSITORY=o/r "$self" 1) || rc=$?
    out=$(grep -vE '^(head|main) ' <<< "$out" | sed "s/$r/GREEN/" | tr '\n' ' ')
    if [ "$rc" != "$2" ] || [ "$out" != "$3 " ]; then echo "FAIL $1: exit $rc, $out"; exit 1; fi
  }
  green() { r=$(g rev-parse feat); for w in pr ci release; do printf '%s\t%s\tsuccess\n' "$r" "$w"; done > "$t/runs"; }
  g init -q -b main
  g remote add origin "$t/o.git"
  mkdir -p "$t/w/.github/workflows"
  cp "$(dirname "$self")"/../.github/workflows/{ci,models,perf-gate}.yml "$t/w/.github/workflows/"
  seq 20 > "$t/w/both"
  edit a.rs 1
  g switch -qc feat
  sed -i 's/^10$/feat/' "$t/w/both"; edit b.rs 1
  green
  expect "a green head" 0 "green GREEN delta none"
  # main moves in a file of its own, and is merged
  g switch -q main; edit a.rs 2; g switch -q feat; g merge -q --no-edit main
  expect "a clean merge" 0 "green GREEN delta merge-only"
  # a second one, where both changed a line
  g switch -q main; sed -i 's/^10$/main/' "$t/w/both"; edit a.rs 3; g switch -q feat
  g merge -q main > /dev/null && exit 1
  sed -i '/^[<=>]\{7\}/d' "$t/w/both"; g add -A; g commit -qm merge
  expect "a merge that conflicts" 0 "green GREEN delta merge-only conflict both"
  g tag merged
  # an edit in the merge's own commit, to a file with no conflict
  echo 3 > "$t/w/b.rs"; g commit -qa --amend --no-edit
  expect "an edit in a merge" 1 "green GREEN delta changed conflict both changed b.rs"
  g reset -q --hard merged; edit c.rs 1
  expect "a commit after the merge" 1 "green GREEN delta changed conflict both changed c.rs"
  # the green head's own commit on the newest main, rebased
  g reset -q --hard "$r"; g rebase -q main > /dev/null 2>&1 && exit 1
  sed -i '/^[<=>]\{7\}/d' "$t/w/both"; g add -A; g -c core.editor=true rebase --continue > /dev/null
  expect "a rebase" 0 "green GREEN delta merge-only conflict both"
  # a newer head whose ci was cancelled, or never ran, is not the green one
  local h; h=$(g rev-parse feat)
  { printf '%s\tpr\tsuccess\n%s\tci\tcancelled\n' "$h" "$h"; cat "$t/runs"; } > "$t/runs2"; cp "$t/runs2" "$t/runs"
  expect "a cancelled run" 0 "green GREEN delta merge-only conflict both"
  sed -i 2d "$t/runs"
  expect "a workflow that did not run" 0 "green GREEN delta merge-only conflict both"
  # a draft's run skipped all but lint: it succeeded, and says nothing of the rest. Marked ready,
  # the same head runs whole, and that run decides
  h=$(g rev-parse feat); green
  { for w in pr ci release; do printf '%s\t%s\tsuccess\tdraft: lint alone\n' "$h" "$w"; done; cat "$t/runs"; } > "$t/runs2"
  sed -i '1s/draft: lint alone$/feat: a title/' "$t/runs2"
  sed "s/^$h/$r/" "$t/runs2" | head -n 3 > "$t/runs"
  expect "a draft's run" 1 "green none"
  { for w in ci release; do printf '%s\t%s\tsuccess\tfeat: a title\n' "$r" "$w"; done; cat "$t/runs"; } > "$t/runs3"; cp "$t/runs3" "$t/runs"
  expect "a draft made ready" 0 "green GREEN delta none"
  # a workflow's newest run decides, whatever an older one of the same head said
  green; { printf '%s\tci\tfailure\n' "$r"; cat "$t/runs"; } > "$t/runs2"; cp "$t/runs2" "$t/runs"
  expect "a failed run again" 1 "green none"
  echo "green-since: ok"
}

case "${1:-}" in
  test) test_ ;;
  '' | *[!0-9]*) sed -n '2,7s/^# \{0,1\}//p' "$self" >&2; exit 2 ;;
  *) main "$@" ;;
esac
