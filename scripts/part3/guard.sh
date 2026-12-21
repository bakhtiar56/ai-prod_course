# Sourced by the Part 3 run scripts: refuse to overwrite a results folder that already holds results.
#   guard_target <dir>   -> returns 0 if the run may go ahead (the folder is empty, FORCE=1 cleared it,
#                           or RESUME=1 keeps it so finished cells are skipped); exits 2 otherwise.
# "Holds results" = DONE markers in <dir>/done/, or a runs.json anywhere below <dir> (safety net).
has_results() {
  [ -n "$(ls -A "$1/done" 2>/dev/null)" ] || [ -n "$(find "$1" -name runs.json -print -quit 2>/dev/null)" ]
}
guard_target() {          # guard_target <dir> [noresume]
  local dir=$1 resume_ok=${2:-resume}
  has_results "$dir" || return 0
  if [ "${FORCE:-0}" = 1 ]; then
    echo "FORCE=1: removing the existing results in $dir (they stay in git history if committed)"
    rm -rf "$dir"
    return 0
  fi
  if [ "${RESUME:-0}" = 1 ]; then
    echo "RESUME=1: keeping $dir; cells with a DONE marker are skipped"
    return 0
  fi
  echo "refusing to run: $dir already holds results (DONE markers: $(ls "$dir/done" 2>/dev/null | wc -l))."
  echo "  FORCE=1  start over (deletes $dir first)"
  [ "$resume_ok" = resume ] && echo "  RESUME=1 continue an interrupted run (skips cells marked DONE)"
  exit 2
}
