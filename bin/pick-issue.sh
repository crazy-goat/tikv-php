#!/usr/bin/env bash
#
# Picks the most impactful GitHub issues to work on next.
#
# Lists open milestones, selects the lowest one (by version), scores its
# open issues, and prints the top N candidates so a human or an LLM can
# make the final pick. Keeps triage cheap: bodies and comment text are
# never fetched, only titles, labels, age and comment counts.
#
# Shared script: the source of truth is standard/pick-issue.sh in crazy-goat/.github;
# repositories carry an identical copy in bin/pick-issue.sh.
#
# Requires: bash 5+ (bash 4 works; the macOS system bash 3.2 is
# unsupported and only warned about — see the version guard below), the `gh`
# CLI (installed and authenticated), standard coreutils. No PHP, no Python,
# no standalone jq — all JSON projection uses gh's built-in --jq.
#
# Maintenance notes (issue #461):
#   - Never rewrite this file in place while a run is live. Write the new
#     text to a temporary file and `mv` it over this path, so a running
#     script never reads a half-written file.
#   - Launch it detached through a 60-second watchdog, so a hang is capped
#     at one minute instead of running for hours:
#     Linux/GNU:   timeout 60 bin/pick-issue.sh …
#     macOS:       perl -e 'alarm 60; exec @ARGV' bin/pick-issue.sh …
#     (macOS with `brew install coreutils`: gtimeout 60 bin/pick-issue.sh …)
#   - Do not use process substitution. bash 3.2 leaks its file descriptors
#     inside loops, and a full descriptor table wedges the next fork in the
#     macOS post-fork handler: four runs of this script burned 100 % CPU for
#     21 h (issue #461). tests/Unit/Bin/PickIssueScriptGuardTest.php fails
#     if one comes back.
#
# Usage: bin/pick-issue.sh [options]
#
# Options:
#   --repo=owner/name   GitHub repository (default: the current repository)
#   --milestone=X       score issues from this milestone instead of the lowest
#   --top=N             how many candidates to show (default: 5, 0 = all)
#   --json              machine-readable output (JSON on stdout)
#   --json=BOOL         as above with an explicit true/false
#   -h, --help          show this help
#
# Exit codes:
#   0  candidates printed
#   1  gh / API error
#   2  usage error (bad option, unknown milestone)
#   3  RELEASE NEEDED: the target milestone has no open issues left —
#      stop the workflow, cut the release, close the milestone, re-run
#   4  MILESTONE EMPTY: the target milestone has no issues at all, open or
#      closed — there is nothing to release and nothing to pick; assign
#      issues to it, or close it so the next one is picked. With an explicit
#      --milestone, closing it does not advance the selection.
#
# Release rule: the workflow works milestone-by-milestone, lowest first.
# A milestone with work finished (0 open, at least 1 closed) ends the picking
# loop — do not silently move to the next one. Cut a release for it, close it,
# then the next run will pick the next one.
#
# A milestone with NO issues at all (0 open, 0 closed) is a different case and
# gets its own exit code: nothing was ever done under it, so there is nothing
# to release. Report that and stop; the milestone needs issues assigned to it
# (see docs/workflow.md, "Pick an issue").
#
# Scoring (additive, all components shown in the breakdown). Labels follow the
# crazy-goat standard (https://github.com/crazy-goat/.github):
#   - type labels (first match wins): type:bug=50, type:security=45,
#     type:feature=20, type:performance=15, type:refactor=10, type:tests=8,
#     type:docs=8
#   - priority labels: priority:critical=60, priority:high=30,
#     priority:medium=12, priority:low=3
#   - meta labels: good first issue=+10, help wanted=+8, question=-5,
#     status:blocked=-100, status:needs-info=-100 (kept visible, ranked last)
#   - title signals: leak=25, crash/segfault/fatal/panic/corrupt=30,
#     security/auth/xss/csrf/injection=20, performance=15, dead code=5
#   - age:            +0.2 per day since creation, capped at 20
#   - comments:       +1 per comment, capped at 5 (demand signal)
#
# Internal wire format: fields are separated by \x1f (unit separator), NOT
# tabs. `read` treats non-whitespace IFS characters strictly, so empty
# fields (e.g. an issue without labels) survive parsing, while tabs would
# collapse. The jq projections gsub() the separator out of every text field.

set -euo pipefail

# --- bash version guard ---------------------------------------------------
# bash 3.2 (the macOS system bash) leaks process-substitution file
# descriptors inside loops, and a full descriptor table wedges the next
# fork inside the macOS post-fork handler: four runs of this script burned
# 100 % CPU for 21 h (issue #461). The script no longer uses process
# substitution anywhere, but bash 5 is the supported environment, so the
# guard warns loudly instead of failing — a macOS user without Homebrew's
# bash still gets candidates, on an unsupported interpreter.
BASH_MAJOR="${BASH_VERSINFO[0]:-0}"
if [ "$BASH_MAJOR" -lt 4 ]; then
    echo "pick-issue.sh: warning: bash ${BASH_VERSION} is unsupported; bash 5 is the supported environment (issue #461)." >&2
    echo "  bash 3.2 leaks process-substitution file descriptors inside loops; install bash 5 (e.g. 'brew install bash')." >&2
fi

# --- file-descriptor limit ------------------------------------------------
# Defence in depth (issue #461): a leaked descriptor must not be able to
# exhaust the limit. Only raise it — a higher limit already in place stays.
nofile_limit="$(ulimit -n 2>/dev/null || echo 0)"
case "$nofile_limit" in
    '' | *[!0-9]*) : ;;
    *)
        if [ "$nofile_limit" -lt 4096 ]; then
            ulimit -S -n 4096 2>/dev/null || true
        fi
        ;;
esac

DEFAULT_REPO=""   # empty = the repository of the current directory (gh repo view)

# NB: the script stays compatible with bash 3.2 — no mapfile, no
# associative arrays, no ${var,,} — so it still runs on the macOS system
# bash, where the version guard above only warns.
# Title-signal regexes rely on nocasematch instead of inline /i flags.

EXIT_OK=0
EXIT_GH_ERROR=1
EXIT_USAGE=2
EXIT_RELEASE_NEEDED=3
EXIT_MILESTONE_EMPTY=4

TOP=5
REPO="$DEFAULT_REPO"
MILESTONE=""
JSON_OUT=0

SEP=$'\x1f'   # field separator; safe because projections gsub it away
LSEP=$'\x1e'  # label separator inside the scored/labels display field

shopt -s nocasematch

# --- date portability (GNU date vs BSD date on macOS) ----------------------
if date -d @0 +%s >/dev/null 2>&1; then
    DATE_GNU=1
else
    DATE_GNU=0
fi

# ISO-8601 timestamp (GitHub: 2025-03-04T10:11:43Z) -> unix epoch seconds.
# `-u` on both branches: the BSD format string takes the trailing Z as a
# literal, so without -u the timestamp would be read in the LOCAL timezone
# and the epoch would shift by the UTC offset (issue #659).
iso_to_epoch() {
    if [ "$DATE_GNU" -eq 1 ]; then
        date -u -d "$1" +%s 2>/dev/null
    else
        date -u -j -f '%Y-%m-%dT%H:%M:%SZ' "$1" +%s 2>/dev/null
    fi
}

# JSON-escape a string: backslash, double quote, newline, tab and every
# remaining C0 control character (as \u00XX; codes 30/31 are already
# blanked to spaces by the tr below because they are field delimiters).
# Portable across GNU and BSD
# sed: newlines are parked on \001 first (so the control-char pass cannot
# reach them), then rewritten to the literal two-char sequence \n. A
# genuine \001 in the input is indistinguishable from a parked newline
# and also becomes \n — the gh projection strips control bytes from text
# fields upstream, so this is unreachable in practice (issue #660).
json_escape() {
    local soh tab code byte hex
    soh="$(printf '\001')"
    tab="$(printf '\t')"
    local -a ctrl=()
    for code in 2 3 4 5 6 7 8 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31; do
        byte="$(printf '%b' "\\$(printf '%03o' "$code")")"
        hex="$(printf '\\\\u%04x' "$code")"
        ctrl+=(-e "s/${byte}/${hex}/g")
    done
    printf '%s' "$1" | tr '\n' '\001' | tr "$(printf '\037\036')" '  ' | \
        sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e "s/${tab}/\\\\t/g" "${ctrl[@]}" -e "s/${soh}/\\\\n/g"
}

# Label membership test. $1 is the \x1f-joined label list of one issue,
# $2 the needle. Pure parameter expansion: no file descriptor, no fork, no
# subshell. The old read-loop over a here-string was already safe on bash
# 3.2, but the case form cannot leak a descriptor at all. The needle is
# quoted inside the pattern, so glob characters in a label name are matched
# literally.
has_label() {
    case "$SEP$1$SEP" in
        *"$SEP$2$SEP"*) return 0 ;;
    esac
    return 1
}

usage() {
    cat <<EOF
$(basename "$0") — pick top GitHub issues to work on

Usage: $(basename "$0") [options]

Options:
  --repo=owner/name   GitHub repository (default: the current repository)
  --milestone=X       score issues from this milestone (default: lowest open)
  --top=N             how many candidates to show (default: 5, 0 = all)
  --json              machine-readable output (JSON on stdout)
  --json=BOOL         as above, explicit true/false
  -h, --help          show this help

Requirements:
  bash 5+ (bash 3.2 is unsupported and warned about), the gh CLI
  (installed and authenticated), standard coreutils.

Exit codes:
  0  candidates printed
  1  gh / API error
  2  usage error
  3  RELEASE NEEDED: target milestone has no open issues left —
     cut the release, close the milestone, re-run
  4  MILESTONE EMPTY: target milestone has no issues at all —
     assign issues to it, or close it; nothing to release
EOF
}

parse_args() {
    while [ $# -gt 0 ]; do
        local arg="$1"
        local name="" value=""

        case "$arg" in
            -h | --help)
                usage
                exit "$EXIT_OK"
                ;;
            --repo=*) name="repo"; value="${arg#*=}" ;;
            --repo) name="repo" ;;
            --milestone=*) name="milestone"; value="${arg#*=}" ;;
            --milestone) name="milestone" ;;
            --top=*) name="top"; value="${arg#*=}" ;;
            --top) name="top" ;;
            --json) JSON_OUT=1 ;;
            --json=*)
                case "${arg#*=}" in
                    true | 1 | on | yes) JSON_OUT=1 ;;
                    false | 0 | off | no) JSON_OUT=0 ;;
                    *)
                        echo "Invalid value for --json: ${arg#*=} (expected true/false)" >&2
                        exit "$EXIT_USAGE"
                        ;;
                esac
                ;;
            *)
                echo "Unknown argument: $arg (see --help)" >&2
                exit "$EXIT_USAGE"
                ;;
        esac

        if [ -n "$name" ]; then
            # Valued options accept both --top=5 and --top 5 forms.
            if [ -z "$value" ]; then
                shift
                if [ $# -eq 0 ]; then
                    echo "Option --$name requires a value." >&2
                    exit "$EXIT_USAGE"
                fi
                value="$1"
            fi

            case "$name" in
                repo)
                    REPO="$value"
                    ;;
                milestone)
                    MILESTONE="$value"
                    ;;
                top)
                    case "$value" in
                        '' | *[!0-9]*)
                            echo "Invalid value for --top: $value (expected a non-negative integer)" >&2
                            exit "$EXIT_USAGE"
                            ;;
                    esac
                    TOP="$value"
                    ;;
            esac
        fi

        shift
    done
}

# Score one issue (fields from a \x1f-separated line) and print:
#   score\x1fnumber\x1ftitle\x1flabels_field\x1frationale\x1fage_days\x1fcomments
# $6 is the wall clock, read once for the whole run by the caller: a `date`
# fork per issue was one fork too many (issue #461).
score_line() {
    local number="$1" title="$2" labels_field="$3" created_at="$4" comments="$5" now_epoch="$6"
    local score=0
    local breakdown=""
    local entry tlabel tweight

    # Type labels: first (most valuable) match wins.
    for entry in "type:bug:50" "type:security:45" "type:feature:20" \
        "type:performance:15" "type:refactor:10" "type:tests:8" "type:docs:8"; do
        tlabel="${entry%:*}"
        tweight="${entry##*:}"
        if has_label "$labels_field" "$tlabel"; then
            score=$((score + tweight))
            breakdown="$breakdown $tlabel +$tweight"
            break
        fi
    done
    for entry in "priority:critical:60" "priority:high:30" \
        "priority:medium:12" "priority:low:3"; do
        tlabel="${entry%:*}"
        tweight="${entry##*:}"
        if has_label "$labels_field" "$tlabel"; then
            score=$((score + tweight))
            breakdown="$breakdown $tlabel +$tweight"
        fi
    done

    for entry in "good first issue:+10" "help wanted:+8" "question:-5" \
        "status:blocked:-100" "status:needs-info:-100"; do
        tlabel="${entry%:*}"
        tweight="${entry##*:}"
        if has_label "$labels_field" "$tlabel"; then
            score=$((score + tweight))
            breakdown="$breakdown meta:$tlabel $tweight"
        fi
    done

    # Title signals (case-insensitive). The table is an array, not a
    # here-string: iterating it opens no descriptor and forks nothing.
    local title_signals=(
        "leak:leak:25"
        "crash-risk:crash|segfault|fatal|panic|corrupt:30"
        "security:security|auth|authentication|authorization|xss|csrf|injection:20"
        "performance:performance|perf|benchmark:15"
        "dead-code:dead code|unused|never throw:5"
    )
    local line signame pat pts rest
    for line in "${title_signals[@]}"; do
        signame="${line%%:*}"
        rest="${line#*:}"
        pat="${rest%:*}"
        pts="${rest##*:}"
        if [[ "$title" =~ $pat ]]; then
            score=$((score + pts))
            breakdown="$breakdown title:$signame +$pts"
        fi
    done

    # Age: older issues deserve attention, +0.2/day capped at 20.
    local created_epoch days age_pts
    created_epoch="$(iso_to_epoch "$created_at")" || created_epoch=0
    days=0
    age_pts=0
    if [ -n "$created_at" ]; then
        if [ "$created_epoch" -gt 0 ] 2>/dev/null; then
            days=$(((now_epoch - created_epoch) / 86400))
            [ "$days" -lt 0 ] && days=0
            age_pts=$((days * 2 / 10))   # floor(0.2 * days)
            [ "$age_pts" -gt 20 ] && age_pts=20
            if [ "$age_pts" -gt 0 ]; then
                score=$((score + age_pts))
                breakdown="$breakdown age +$age_pts"
            fi
        fi
    fi

    # Comments: demand signal, +1 each capped at 5.
    local comment_pts="$comments"
    [ "$comment_pts" -gt 5 ] && comment_pts=5
    if [ "$comment_pts" -gt 0 ]; then
        score=$((score + comment_pts))
        breakdown="$breakdown comments +$comment_pts"
    fi

    # The labels field inside the scored line uses \x1e so it cannot
    # collide with the outer \x1f field separator.
    local labels_out="${labels_field//$SEP/$LSEP}"

    printf '%d%s%s%s%s%s%s%s%s%s%s%s%s\n' \
        "$score" "$SEP" "$number" "$SEP" "$title" "$SEP" "$labels_out" \
        "$SEP" "${breakdown# }" "$SEP" "$days" "$SEP" "$comments"
}

print_json() {
    # $1: total_issues, $2: shown, $3: scored file, $4: sorted milestones file
    local total_issues="$1" shown="$2" scored="$3" sorted="$4"
    local sep=""
    local t o c

    printf '{\n  "milestones": [\n'
    while IFS="$SEP" read -r t _ o c _; do
        printf '%s    {"title": "%s", "open_issues": %s, "closed_issues": %s}\n' \
            "$sep" "$(json_escape "$t")" "$o" "$c"
        sep=","
    done <"$sorted"

    printf '  ],\n  "picked_milestone": "%s",\n  "picked_reason": "%s",\n  "top": %s,\n  "issues": [\n' \
        "$(json_escape "$target_title")" "$(json_escape "$picked_reason")" "$shown"

    sep=""
    local s num title csv rationale days cmts lbs labels_json
    # The shown issues are read from a plain file, not from a process
    # substitution: bash 3.2 leaks those descriptors inside loops and the
    # leak wedged four runs of this script (issue #461).
    local shown_file="$TMP_DIR/shown.tsv"
    head -n "$shown" "$scored" >"$shown_file"
    while IFS="$SEP" read -r s num title csv rationale days cmts; do
        # Reset per issue — an unlabeled issue must not inherit the
        # previous issue's labels.
        labels_json="[]"
        if [ -n "$csv" ]; then
            lbs="$(printf '%s' "$csv" | tr "$LSEP" '\n' | \
                sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' -e 's/.*/"&"/' | \
                paste -sd ',' -)"
            labels_json="[$lbs]"
        fi
        printf '%s    {"number": %s, "title": "%s", "labels": %s, "score": %s, "rationale": "%s", "age_days": %s, "comments": %s}\n' \
            "$sep" "$num" "$(json_escape "$title")" "$labels_json" \
            "$s" "$(json_escape "$rationale")" "$days" "$cmts"
        sep=","
    done <"$shown_file"

    printf '  ]\n}\n'
}

main() {
    parse_args "$@"

    if [ -z "$REPO" ]; then
        REPO="$(gh repo view --json nameWithOwner --jq .nameWithOwner 2>/dev/null)" || {
            echo "Cannot detect the repository. Run inside a clone or pass --repo=owner/name." >&2
            exit "$EXIT_USAGE"
        }
    fi

    # tmp dir is global so the EXIT trap can clean it up after main()
    # returns and its locals are gone.
    TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pick-issue.XXXXXX")"
    trap 'rm -rf "$TMP_DIR"' EXIT

    # 1. List open milestones (paginated; gh caps lists at 30 per page).
    #    Columns: title\x1fnumber\x1fopen\x1fclosed
    local milestones_file="$TMP_DIR/milestones.tsv" sorted="$TMP_DIR/milestones.sorted.tsv"
    if ! gh api --paginate "repos/$REPO/milestones?state=open&per_page=100" \
        --jq '.[] | [(.title | gsub("[\u0000-\u001f\u007f]"; " ")), (.number|tostring), (.open_issues|tostring), (.closed_issues|tostring)] | join("\u001f")' \
        >"$milestones_file" 2>"$TMP_DIR/gh.err"; then
        echo "gh api failed: $(cat "$TMP_DIR/gh.err")" >&2
        exit "$EXIT_GH_ERROR"
    fi

    if [ ! -s "$milestones_file" ]; then
        echo "No open milestones found." >&2
        exit "$EXIT_GH_ERROR"
    fi

    # 2. Sort: version-like milestones first (semver numeric keys),
    #    everything else after (title tiebreak). Columns:
    #    title\x1fnumber\x1fopen\x1fclosed\x1fmaj\x1fmin\x1fpat
    : >"$sorted"
    local title number open closed
    while IFS="$SEP" read -r title number open closed; do
        if [[ "$title" =~ ^v?([0-9]+)\.([0-9]+)\.([0-9]+) ]]; then
            printf '%s%s%s%s%s%s%s%s%s%s%s%s%s\n' \
                "$title" "$SEP" "$number" "$SEP" "$open" "$SEP" "$closed" "$SEP" \
                "$((10#${BASH_REMATCH[1]}))" "$SEP" \
                "$((10#${BASH_REMATCH[2]}))" "$SEP" \
                "$((10#${BASH_REMATCH[3]}))" >>"$sorted"
        else
            printf '%s%s%s%s%s%s%s%s%s%s%s%s%s\n' \
                "$title" "$SEP" "$number" "$SEP" "$open" "$SEP" "$closed" "$SEP" \
                "999999" "$SEP" "999999" "$SEP" "999999" >>"$sorted"
        fi
    done <"$milestones_file"

    LC_ALL=C sort -t "$SEP" -k5,5n -k6,6n -k7,7n -k1,1 "$sorted" -o "$sorted"

    # 3. Pick the target milestone: explicit override or the lowest one.
    local target_title="" target_number="" target_open="" target_closed=""
    local picked_reason=""
    if [ -n "$MILESTONE" ]; then
        local found="" t n o c _m _x _y
        while IFS="$SEP" read -r t n o c _m _x _y; do
            if [ "$t" = "$MILESTONE" ]; then
                found=1
                target_title="$t"
                target_number="$n"
                target_open="$o"
                target_closed="$c"
                break
            fi
        done <"$sorted"
        if [ -z "$found" ]; then
            echo "Milestone \"$MILESTONE\" not found among open milestones." >&2
            exit "$EXIT_USAGE"
        fi
        picked_reason="explicit --milestone override"
    else
        IFS="$SEP" read -r target_title target_number target_open target_closed _m _x _y <"$sorted"
        picked_reason="lowest open milestone by version"
    fi

    # 4. Release rule: a milestone with all its work finished ends the
    #    workflow — stop here. A milestone with NO issues at all is a
    #    different case: nothing was ever done under it, so there is no
    #    release to cut, and saying "RELEASE NEEDED" would send a caller
    #    off to tag a version with nothing in it.
    if [ "$target_open" -eq 0 ]; then
        local message
        if [ "$target_closed" -eq 0 ]; then
            # Print the milestone number the script already has, so the
            # command can be pasted as it is. And when --milestone was
            # given explicitly, say what closing it actually does: only
            # OPEN milestones are selected, so a closed one drops out of
            # the list. The next run then exits EXIT_USAGE (2) as an
            # unknown milestone, or EXIT_GH_ERROR (1) with "No open
            # milestones found." if it was the only one open — it does not
            # move the caller on to another milestone.
            local number="$target_number"
            [ -n "$number" ] || number="<number>"
            # A milestone title is free text: it can contain ", $, a backtick
            # or an apostrophe. Paste the command below verbatim and an
            # unescaped title either breaks the shell or runs something the
            # user did not type. Wrap it in single quotes, which is the only
            # quoting that is byte-for-byte safe for a non-ASCII title: bash
            # 3.2's printf %q rewrites UTF-8 as $'\342\200\223', and in --json
            # mode that truncation also cuts the message off mid-command.
            # Single quotes suppress everything, so only the apostrophe needs
            # care: close the quote, emit an escaped one, reopen. Escape it
            # before wrapping, and do it in sed rather than in a nested
            # parameter expansion, which shellcheck cannot parse.
            local quoted_title
            # shellcheck disable=SC1003  # the '\'' below is intended
            quoted_title="'$(printf '%s' "$target_title" | sed "s/'/'\\\\''/g")'"
            local after
            if [ -n "$MILESTONE" ]; then
                after="$(printf 'You asked for --milestone=%s, so closing it does not make this script pick another one: drop the flag, or name a milestone that has issues.\n' "$MILESTONE")"
            else
                after='Closing it is safe: the next run picks the next milestone, if another one is open. With none left it stops instead, and that is a separate thing to fix.
'
            fi
            message="$(printf 'Milestone %s (#%s) has no issues at all (0 open, 0 closed) — there is nothing to release and nothing to pick. Either assign issues to it, or close it:\n\n  1. Assign issues:  gh issue edit <N> --milestone %s\n  2. Or close it:     gh api --method PATCH repos/%s/milestones/%s -f state=closed\n  3. Re-run this script afterwards.\n\n%s' \
                "$target_title" "$number" "$quoted_title" "$REPO" "$number" "$after")"
            if [ "$JSON_OUT" -eq 1 ]; then
                local escaped_message escaped_title
                escaped_message="$(json_escape "$message")"
                escaped_title="$(json_escape "$target_title")"
                printf '{\n  "milestone_empty": true,\n  "release_needed": false,\n  "message": "%s",\n  "milestone": {\n    "title": "%s",\n    "open_issues": 0,\n    "closed_issues": 0\n  }\n}\n' \
                    "$escaped_message" "$escaped_title"
            else
                echo "MILESTONE EMPTY — workflow stopped."
                echo
                echo "$message"
            fi
            exit "$EXIT_MILESTONE_EMPTY"
        fi
        local message
        message="$(printf 'Milestone %s is complete (0 open issues left). STOP the workflow — cut the release:\n  1. Follow docs/release-workflow.md (CHANGELOG PR, annotated tag %s)\n  2. Close milestone %s\n  3. Re-run this script to pick the next milestone\n' \
            "$target_title" "$target_title" "$target_title")"
        if [ "$JSON_OUT" -eq 1 ]; then
            local escaped_message escaped_title
            escaped_message="$(json_escape "$message")"
            escaped_title="$(json_escape "$target_title")"
            printf '{\n  "release_needed": true,\n  "message": "%s",\n  "milestone": {\n    "title": "%s",\n    "open_issues": 0,\n    "closed_issues": %s\n  }\n}\n' \
                "$escaped_message" "$escaped_title" "$target_closed"
        else
            echo "RELEASE NEEDED — workflow stopped."
            echo
            echo "$message"
        fi
        exit "$EXIT_RELEASE_NEEDED"
    fi

    # 5. Fetch open issues of the target milestone. /issues also returns
    #    pull requests — filtered out here. Bodies are never fetched.
    #    Columns: number\x1ftitle\x1fcreated_at\x1fcomments\x1flabels…
    #    (labels come LAST and are \x1f-joined within the remainder, so
    #    the field count stays variable-safe: an issue without labels
    #    simply has an empty final field)
    local issues_file="$TMP_DIR/issues.tsv"
    if ! gh api --paginate "repos/$REPO/issues?state=open&milestone=$target_number&per_page=100" \
        --jq '.[] | select(.pull_request == null) | [(.number|tostring), (.title | gsub("[\u0000-\u001f\u007f]"; " ")), .created_at, (.comments|tostring), ([.labels[].name | gsub("[\u0000-\u001f\u007f]"; " ")] | join("\u001f"))] | join("\u001f")' \
        >"$issues_file" 2>"$TMP_DIR/gh.err"; then
        echo "gh api failed: $(cat "$TMP_DIR/gh.err")" >&2
        exit "$EXIT_GH_ERROR"
    fi

    if [ ! -s "$issues_file" ]; then
        echo "Inconsistent API data: milestone $target_title reports $target_open open issue(s) but the issue request returned none." >&2
        exit "$EXIT_GH_ERROR"
    fi

    # 6. Score every issue. The wall clock is read once for the whole run
    #    — one fork — instead of once per issue (issue #461).
    local now_epoch
    now_epoch="$(date +%s)"
    local scored="$TMP_DIR/scored.tsv"
    : >"$scored"
    local number title created_at comments labels_field
    while IFS="$SEP" read -r number title created_at comments labels_field || [ -n "${number:-}" ]; do
        score_line "$number" "$title" "$labels_field" "$created_at" "$comments" "$now_epoch" >>"$scored"
    done <"$issues_file"

    # 7. Rank: highest score first, ties by lowest issue number.
    LC_ALL=C sort -t "$SEP" -k1,1nr -k2,2n "$scored" -o "$scored"

    local total_issues shown
    total_issues="$(wc -l <"$scored" | tr -d ' ')"
    shown="$TOP"
    if [ "$TOP" -eq 0 ] || [ "$shown" -gt "$total_issues" ]; then
        shown="$total_issues"
    fi

    # 8. Output.
    if [ "$JSON_OUT" -eq 1 ]; then
        print_json "$total_issues" "$shown" "$scored" "$sorted"
        return
    fi

    echo "Open milestones:"
    local t o c marker=""
    while IFS="$SEP" read -r t _ o c _; do
        if [ "$t" = "$target_title" ]; then
            marker="  <-- picked"
        else
            marker=""
        fi
        printf '  %s (%s open, %s closed)%s\n' "$t" "$o" "$c" "$marker"
    done <"$sorted"

    printf '\n%s — top %s of %s issue(s), ordered by score (highest first):\n\n' \
        "$target_title" "$shown" "$total_issues"

    local rank=1 s num csv rationale days cmts labels_display=""
    while IFS="$SEP" read -r s num title csv rationale days cmts; do
        [ "$rank" -gt "$shown" ] && break
        if [ -n "$csv" ]; then
            # Human-readable: \x1e-joined labels back to comma-separated.
            labels_display="$(printf '%s' "$csv" | tr "$LSEP" ',')"
        else
            labels_display="no labels"
        fi
        printf '%2d. #%s  (%3d pts)  [%s] %s\n' "$rank" "$num" "$s" "$labels_display" "$title"
        printf '     %s\n' "$rationale"
        rank=$((rank + 1))
    done <"$scored"

    local best_line best_score best_num best_t
    best_line="$(head -n 1 "$scored")"
    if [ -n "$best_line" ]; then
        IFS="$SEP" read -r best_score best_num best_t _x _y _z _w <<<"$best_line"
        printf '\nHighest-scoring candidate: #%s (%s pts) — %s\n' "$best_num" "$best_score" "$best_t"
    fi
    echo "Pick one of these, then follow docs/workflow.md."
}

main "$@"
