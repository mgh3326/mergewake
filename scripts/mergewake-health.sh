#!/bin/sh
# Check whether a restarted mergewake daemon is healthy enough to keep running.
# MERGEWAKE_HEALTH_EXPECTED_BINARY overrides the expected executable path
# (default: "$HOME/.local/bin/mergewake").
# MERGEWAKE_HEALTH_JOURNAL_COMMAND overrides the journal executable; it receives
# the unit/PID filters and output options (default: sudo -n journalctl).
# MERGEWAKE_HEALTH_PROC_ROOT overrides the proc filesystem root (default: /proc).

# This remote-reap failure is transient during a healthy daemon run.
TRANSIENT_ERROR_ALLOWLIST='repository reap failed'

usage() {
	printf '%s\n' 'usage: mergewake-health.sh <pid>' >&2
	exit 2
}

[ "$#" -eq 1 ] || usage
pid=$1
case $pid in
	''|*[!0-9]*) usage ;;
esac

expected_binary=${MERGEWAKE_HEALTH_EXPECTED_BINARY:-${HOME:-}/.local/bin/mergewake}
journal_command=${MERGEWAKE_HEALTH_JOURNAL_COMMAND:-}
proc_root=${MERGEWAKE_HEALTH_PROC_ROOT:-/proc}
pid_dir=$proc_root/$pid

if [ ! -d "$pid_dir" ]; then
	printf 'unhealthy: pid %s does not exist\n' "$pid"
	exit 1
fi

age=$(ps -o etimes= -p "$pid" 2>/dev/null)
case $age in
	''|*[!0-9\ ]*)
		printf '%s\n' 'unhealthy: cannot read process age'
		exit 1
		;;
esac

if [ "$age" -gt 15 ]; then
	exe=$(readlink "$pid_dir/exe" 2>/dev/null) || exe=
	case $exe in
		*' (deleted)')
			printf '%s\n' 'unhealthy: executable is deleted'
			exit 1
			;;
	esac
	if [ "$exe" != "$expected_binary" ]; then
		printf '%s\n' 'unhealthy: executable path mismatch'
		exit 1
	fi
	if ! tr '\000' '\n' <"$pid_dir/cmdline" 2>/dev/null | grep -Fxq daemon; then
		printf '%s\n' 'unhealthy: daemon argument missing'
		exit 1
	fi
fi

umask 077
journal_file=$(mktemp "${TMPDIR:-/tmp}/mergewake-health.XXXXXX") || {
	printf '%s\n' 'unhealthy: cannot create journal snapshot'
	exit 1
}
trap 'rm -f "$journal_file"' 0

if [ -n "$journal_command" ]; then
	"$journal_command" "_SYSTEMD_USER_UNIT=mergewake.service" "_PID=$pid" --no-pager -o cat >"$journal_file" 2>/dev/null || :
else
	sudo -n journalctl "_SYSTEMD_USER_UNIT=mergewake.service" "_PID=$pid" --no-pager -o cat >"$journal_file" 2>/dev/null || :
fi

if grep -Fq '"level":"ERROR"' "$journal_file"; then
	while IFS= read -r row || [ -n "$row" ]; do
		case $row in
			*'"level":"ERROR"'*)
				message=$(printf '%s\n' "$row" | sed -n 's/.*"msg":"\([^"]*\)".*/\1/p')
				[ -n "$message" ] || message=unknown
				if [ "$message" != "$TRANSIENT_ERROR_ALLOWLIST" ]; then
					printf 'unhealthy: error row "%s"\n' "$message" | cut -c 1-120
					exit 1
				fi
				;;
		esac
	done <"$journal_file"
fi

sync_ok=0
while IFS= read -r row || [ -n "$row" ]; do
	case $row in
		*'"msg":"hk change sync run"'*'"errors":0'*) sync_ok=1 ;;
	esac
done <"$journal_file"

if [ "$age" -gt 120 ] && [ "$sync_ok" -eq 0 ]; then
	printf '%s\n' 'unhealthy: no successful hk change sync run'
	exit 1
fi

exit 0
