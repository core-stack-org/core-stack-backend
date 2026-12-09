#!/bin/bash
# Run `manage.py check` and the test suite on the target branch and on the
# pull request, and fail only if the pull request adds `check` errors or
# failing tests.
# Usage: no_new_test_failures.sh <base dir> <base env> <head dir> <head env>
# Each branch runs in the named micromamba environment.
set -u
base="$1"
base_env="$2"
head="$3"
head_env="$4"

prepare() {
    # Migrations are git-ignored and generated at install time, the same
    # way as ensure_local_migration_packages in database-init.sh.
    find . -maxdepth 2 -name apps.py -type f | while IFS= read -r f; do
        mkdir -p "$(dirname "$f")/migrations"
        touch "$(dirname "$f")/migrations/__init__.py"
    done
    mkdir -p tmp logs
}

run_branch() {
    (
        cd "$1" || exit 1
        env_name="$2"
        py() { micromamba run -n "$env_name" python "$@"; }
        echo "Environment: $env_name"
        prepare
        if py manage.py check > check.txt 2>&1; then
            echo "manage.py check: ok"
            : > check_issues.txt
        else
            echo "manage.py check: FAILED"
            tail -n 3 check.txt
            check_issues > check_issues.txt
        fi
        py manage.py makemigrations --skip-checks > /dev/null 2>&1
        py manage.py test --noinput -v 2 > suite.txt 2>&1
        # A test counts once, whether it errors or fails.
        grep -E '^(ERROR|FAIL):' suite.txt | sed -E 's/^(ERROR|FAIL): //' | sort -u > failing.txt
        grep -E '^Ran |^(OK|FAILED)' suite.txt
    )
}

# The errors in a failed check, one per line: the lines with an error ID such
# as "(app.E001)", or, if check crashed before reporting, its last line with
# this checkout's path removed so both branches compare equal.
check_issues() {
    if grep -E '\([A-Za-z0-9_.]+\.[EC][0-9]+\)' check.txt; then
        :
    else
        tail -n 1 check.txt | sed "s|$PWD|.|g"
    fi | sort -u
}

echo "Target branch:"
run_branch "$base" "$base_env"
echo "Pull request:"
run_branch "$head" "$head_env"

# Check errors are compared first: `manage.py test` runs the same checks and
# stops if they fail, so in that case neither suite runs.
status=0
new_check_issues=$(comm -13 "$base/check_issues.txt" "$head/check_issues.txt")
if [ -n "$new_check_issues" ]; then
    echo "This pull request adds manage.py check errors:"
    echo "$new_check_issues"
    echo "Full check output:"
    cat "$head/check.txt"
    status=1
elif [ -s "$head/check_issues.txt" ]; then
    echo "Warning: manage.py check fails with the same errors on the target branch, so it isn't counted against this pull request."
fi

ran() { grep -q '^Ran ' "$1/suite.txt"; }
if ! ran "$head"; then
    if ! ran "$base"; then
        echo "Warning: the test suite can't run on the target branch either, so it isn't compared:"
        tail -n 5 "$head/suite.txt"
        exit $status
    fi
    echo "The test suite does not run with this pull request:"
    tail -n 30 "$head/suite.txt"
    exit 1
fi
if ! ran "$base"; then
    echo "The test suite can't run on the target branch but runs with this pull request. Failing tests here, for information:"
    cat "$head/failing.txt"
    exit $status
fi

added=$(comm -13 "$base/failing.txt" "$head/failing.txt")
fixed=$(comm -23 "$base/failing.txt" "$head/failing.txt")
if [ -n "$fixed" ]; then
    echo "Now passing:"
    echo "$fixed"
fi
if [ -n "$added" ]; then
    echo "Failing only with this pull request:"
    echo "$added"
    echo "Full output of the pull request's run:"
    cat "$head/suite.txt"
    status=1
else
    echo "No new failing tests."
fi
echo "Already failing on the target branch ($(wc -l < "$base/failing.txt" | tr -d ' ')), not counted against this pull request:"
cat "$base/failing.txt"
exit $status
