#!/bin/bash

# Any arguments to this script are forwarded to wikidata_crawler.py inside the
# container (the Dockerfile's ENTRYPOINT is `python wikidata_crawler.py`).
#
# Examples:
#   ./wikidata-crawler.sh                       # full run, starts at step 101
#   ./wikidata-crawler.sh --start-step 110      # resume only the bulk load + final validation
#   ./wikidata-crawler.sh --start-step 108      # resume from staging load onward
#
# Two arguments are NOT forwarded, because they must not start a run:
#   ./wikidata-crawler.sh --check-dump          # is a newer dump published? reads only
#   ./wikidata-crawler.sh --check-dump --vs-local   # compare with the local file
#   ./wikidata-crawler.sh --check-dump --quiet  # nothing printed, exit code only
#   ./wikidata-crawler.sh --v1-backfill-report  # WIKIDATA-CRAWLER-023: how much of the
#                                               # French label service still hangs on V1
#
# WHY THIS FLAG EXISTS AT ALL, since the question sounds like the launcher's job.
# It is not: a plain ./wikidata-crawler.sh does NOT download when the dump is
# already on the shared volume (step 101 reuses an existing DUMP_FILE, see
# step_resolve_dump_source). What it does is spend three to four days re-ingesting
# it. So the risk this flag guards against is not bandwidth, it is a pointless run,
# and asking the question has to be possible without starting one.
#
# It is a thin wrapper over check_new_dump.py in a throwaway container: one HEAD
# request, not a byte of dump transferred, nothing written anywhere. The real
# weekly automation is run-if-new-dump.sh (cron), which asks the same question and
# acts on it; this flag is for asking by hand.

# --- Run log on the host (VPS-wide convention, first in sqlite-plex-to-tmdb/sqlite.sh) ---
# `docker run -d --rm` sent the container's output to Docker's log driver, and --rm
# destroyed it on exit: after a crash there was nothing left to read. f_runlogged runs
# the container in the FOREGROUND of a backgrounded block whose output goes to
#   /home/debian/docker/shared_data/logs/<process>/<YYYYMMDD-HHMMSS>.log   (kept 30 days)
#   /home/debian/docker/shared_data/logs/<process>/latest.log              (the last run)
# The last line is "=== <process> exited with status N at <date> ===": the ops dashboard
# of data-monitoring reads it (N > 0 = FAILED). `docker logs -f <name>` still works
# while the container runs; `tail -f .../latest.log` works during and after.
# Ctrl+C on either only closes the view: the container runs in its own session (setsid).
# Usage: f_runlogged <process> <docker run arguments, without -d>
f_runlogged() {
    local process="$1"; shift
    local dir="/home/debian/docker/shared_data/logs/$process"
    local log name="" prev="" arg
    mkdir -p "$dir"
    log="$dir/$(date '+%Y%m%d-%H%M%S').log"
    : > "$log"
    ln -sfn "$log" "$dir/latest.log"
    find "$dir" -maxdepth 1 -type f -name '*.log' -mtime +30 -delete 2>/dev/null
    for arg in "$@"; do [ "$prev" = "--name" ] && name="$arg"; prev="$arg"; done
    {
        trap '' HUP
        echo "=== $process started $(date '+%Y-%m-%d %H:%M:%S') ==="
        # setsid -w: the docker client gets its own session, away from the terminal that
        # launched it. Attached (no -d), it forwards every signal to the container, so a
        # Ctrl+C meant for `docker logs -f` reached it too: on 2026-11-28 the resume at
        # step 104 died 35 s in, status 130. -w waits and keeps the exit status.
        setsid -w docker run -e PYTHONUNBUFFERED=1 "$@"
        status=$?
        echo "=== $process exited with status $status at $(date '+%Y-%m-%d %H:%M:%S') ==="
    } >> "$log" 2>&1 < /dev/null &
    disown 2>/dev/null
    # Return once the container exists, so a `docker ps` guard or a `docker logs -f`
    # right after this call sees it (60 s at most).
    if [ -n "$name" ]; then
        for _ in $(seq 1 60); do
            [ -n "$(docker ps -a -q -f name="^${name}$")" ] && break
            sleep 1
        done
    fi
    echo "$process: container started in the background, run log $log"
}

if [ "${1:-}" = "--check-dump" ]; then
    shift
    cd /home/debian/docker/wikidata-crawler || exit 2
    # Read-only, so it is allowed during a run, but the answer is then misleading:
    # step 101 may already have downloaded the new dump without having recorded its
    # size yet, so both anchors are unstable. Warn rather than refuse.
    if [ "$(docker ps -q -f name=wikidata-crawler)" ]; then
        echo "WARNING: the crawler is running. The comparison anchor is unstable" >&2
        echo "         while step 101 downloads; read the verdict with that in mind." >&2
    fi
    docker build -q -t wikidata-crawler-python-app . >/dev/null || {
        echo "ERROR: image build failed." >&2; exit 2; }
    exec docker run --rm --network="host" --env-file .env \
        -v /home/debian/docker/shared_data/wikidata-crawler:/shared \
        --entrypoint python wikidata-crawler-python-app check_new_dump.py "$@"
fi

# WIKIDATA-CRAWLER-023. Same shape, same reason: ask the question without starting
# anything. This one reads the database instead of Wikimedia and prints the
# ventilation of the V1 remainder (already in ITEM / importable / floor), which is
# the figure the decommission plan needs. Read-only, and it writes no seed file: the
# seed is built by step 106, not here.
if [ "${1:-}" = "--v1-backfill-report" ]; then
    shift
    cd /home/debian/docker/wikidata-crawler || exit 2
    docker build -q -t wikidata-crawler-python-app . >/dev/null || {
        echo "ERROR: image build failed." >&2; exit 2; }
    exec docker run --rm --network="host" --env-file .env \
        -v /home/debian/docker/shared_data/wikidata-crawler:/shared \
        --entrypoint python wikidata-crawler-python-app build_v1_backfill_seed.py --report "$@"
fi

# Switched off by off.sh, back on with on.sh: the flag file CRON_OFF next to this script makes
# every cron tick exit here (the two read-only questions above
# still answer). The script keeps its name, so the git clone stays clean.
if [ -f "$(dirname "$(readlink -f "$0")")/CRON_OFF" ]; then
    echo "CRON_OFF present: wikidata-crawler switched off (bash on.sh to switch it back on)."
    exit 0
fi

# Check if the wikidata-crawler Docker container is running
if [ -n "$(docker ps -q -f name=^wikidata-crawler$)" ]; then
    echo "wikidata-crawler Docker container is already running."
else
    # Start the wikidata-crawler container if it is not running
    # Create the per-stack shared_data subdir if it doesn't exist.
    # The crawler reads its own staging files (pass1/pass2/item_cache) and loads
    # them via INSERT, so it never needs the shared_data root — a dedicated subdir
    # keeps its ~22 GB of staging data isolated from other stacks.
    mkdir -p /home/debian/docker/shared_data/wikidata-crawler
    cd /home/debian/docker/wikidata-crawler
    docker build -t wikidata-crawler-python-app .
    # docker run -it --rm --network="host" --name wikidata-crawler --env-file .env -v /home/debian/docker/shared_data/wikidata-crawler:/shared wikidata-crawler-python-app "$@"
    f_runlogged wikidata-crawler --rm --network="host" --name wikidata-crawler --env-file .env -v /home/debian/docker/shared_data/wikidata-crawler:/shared wikidata-crawler-python-app "$@"
    echo "wikidata-crawler Docker container started."
    # Follow the logs only when someone is watching. Under cron (or any pipe),
    # `docker logs -f` would keep the caller alive for the three to four days the
    # run lasts, writing gigabytes into the cron log. The container is detached
    # (-d), so not following changes nothing about the run itself.
    if [ -t 1 ]; then
        docker logs -f wikidata-crawler
    else
        echo "Logs not followed (non-interactive output). Follow them with:"
        echo "  docker logs -f wikidata-crawler"
    fi
fi
