#!/bin/bash
# One private fixture per test run. Never call any system scheduler command.
set -eu
cd "${SUBMITPP_FIXTURE:?}"
case "${0##*/}" in
sbatch)
    n=$(cat counter)
    n=$((n+1))
    echo "$n" >counter
    if [[ ${FAIL_AT:-} == "$n" ]]; then exit 124; fi
    count=1
    array=0
    for opt in "$@"; do
        case "$opt" in
            --cpus-per-task=*) export SLURM_CPUS_PER_TASK=${opt#*=} ;;
            --job-name=*) name=${opt#*=} ;;
            --array=*) spec=${opt#*=}; end=${spec#0-}; count=$((${end%%%*}+1)); array=1 ;;
            --chdir=*) dir=${opt#*=} ;;
            --*) ;;
            *) script=$opt ;;
        esac
    done
    export SLURM_JOB_ID=$n
    for ((i=0; i<count; ++i)); do
        id=$n
        if ((array)); then
            export SLURM_ARRAY_JOB_ID=$n SLURM_ARRAY_TASK_ID=$i
            id=${n}_$i
        fi
        if [[ ${MODE:-} == hold ]]; then
            state=PENDING
        elif /bin/sh "$script" >"$dir/logs/$i.out" 2>"$dir/logs/$i.err"; then
            state=COMPLETED
        else
            state=FAILED
        fi
        echo "$id|$state|$name" >>"$n.rows"
    done
    if [[ ${MODE:-} == registration ]]; then
        # Simulate a filesystem failure publishing the receipt after acceptance.
        mv "$dir/submission.json" "$dir/intent.json"
        mkdir "$dir/submission.json"
    fi
    echo "$n;test-cluster" ;;
sacct)
    echo history >>queries
    if [[ ${MODE:-} == no-history ]]; then exit 1; fi
    while [[ $1 != -j ]]; do shift; done
    if [[ -f $2.history ]]; then cat "$2.history"; else cat "$2.rows"; fi ;;
squeue)
    echo query >>queries
    if [[ ${MODE:-} == slow ]]; then sleep 0.05; fi
    if [[ ${MODE:-} == unavailable ]]; then exit 1; fi
    while [[ $1 != -j ]]; do shift; done
    if [[ -f $2.rows ]]; then cat "$2.rows"; fi ;;
scancel)
    echo "$1" >>canceled
    if [[ ${CANCEL_FAIL:-} == "$1" ]]; then exit 1; fi
    sed -i -E "s/^($1(_[0-9]+)?)\\|PENDING\\|/\\1|CANCELLED by 1000|/" "${1%_*}.rows" ;;
*) exit 3 ;;
esac
