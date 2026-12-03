#!/bin/sh
# Check whether a restarted mergewake daemon is healthy enough to keep running.
# MERGEWAKE_HEALTH_EXPECTED_BINARY overrides the expected executable path
# (default: "$HOME/.local/bin/mergewake").
# MERGEWAKE_HEALTH_JOURNAL_COMMAND overrides the journal executable; it receives
# the unit/invocation/PID filters and output options (default: sudo -n journalctl).
# MERGEWAKE_HEALTH_PROC_ROOT overrides the proc filesystem root (default: /proc).
# MERGEWAKE_HEALTH_SYSTEMCTL overrides systemctl (default: systemctl).
# MERGEWAKE_HEALTH_SLEEP overrides the one-second poll delay (default: sleep).
# MERGEWAKE_HEALTH_CLOCK overrides the seconds clock command (default: date).
# MERGEWAKE_HEALTH_SYNC_DEADLINE overrides the sync deadline (default: 170 s);
# keep it below shiftgate's health-window duration.

# repository reap failed: remote-host reap failures are transient during a healthy daemon run.
# legacy sweep: fleet-host sweep failures come from remote hosts, not from the release.
TRANSIENT_ERROR_ALLOWLIST='repository reap failed
legacy sweep'

expected_binary=${MERGEWAKE_HEALTH_EXPECTED_BINARY:-${HOME:-}/.local/bin/mergewake}
journal_command=${MERGEWAKE_HEALTH_JOURNAL_COMMAND:-}
proc_root=${MERGEWAKE_HEALTH_PROC_ROOT:-/proc}
systemctl_command=${MERGEWAKE_HEALTH_SYSTEMCTL:-systemctl}
sleep_command=${MERGEWAKE_HEALTH_SLEEP:-sleep}
clock_command=${MERGEWAKE_HEALTH_CLOCK:-}
sync_deadline=${MERGEWAKE_HEALTH_SYNC_DEADLINE:-170}

usage() {
	printf '%s\n' 'usage: mergewake-health.sh <pid> | --ready <unit>' >&2
	exit 2
}

is_daemon_process() {
	process_pid=$1
	process_dir=$proc_root/$process_pid
	[ -d "$process_dir" ] || return 1
	process_arg=$(tr '\000' '\n' <"$process_dir/cmdline" 2>/dev/null | sed -n '2p')
	[ "$process_arg" = daemon ]
}

clock_seconds() {
	if [ -n "$clock_command" ]; then
		"$clock_command"
	else
		date +%s
	fi
}

if [ "$#" -eq 2 ] && [ "$1" = --ready ]; then
	unit=$2
	[ -n "$unit" ] || usage
	started=$(clock_seconds 2>/dev/null) || started=
	case $started in ''|*[!0-9]*) printf '%s\n' 'unhealthy: clock unavailable'; exit 1 ;; esac
	active_seen=0
	while :; do
		status=$("$systemctl_command" --user show "$unit" -p ActiveState -p MainPID 2>/dev/null) || status=
		active_state=$(printf '%s\n' "$status" | sed -n 's/^ActiveState=//p')
		main_pid=$(printf '%s\n' "$status" | sed -n 's/^MainPID=//p')
		now=$(clock_seconds 2>/dev/null) || now=
		case $now in ''|*[!0-9]*) printf '%s\n' 'unhealthy: clock unavailable'; exit 1 ;; esac
		elapsed=$((now - started))
		if [ "$active_state" = active ]; then
			if [ "$elapsed" -gt 10 ] && [ "$active_seen" -eq 0 ]; then
				printf '%s\n' 'unhealthy: unit did not become active within 10 seconds'
				exit 1
			fi
			active_seen=1
			case $main_pid in ''|*[!0-9]*|0) main_pid= ;;
			esac
			if [ -n "$main_pid" ] && is_daemon_process "$main_pid"; then
				exit 0
			fi
		fi
		if [ "$active_seen" -eq 0 ] && [ "$elapsed" -ge 10 ]; then
			printf '%s\n' 'unhealthy: unit did not become active within 10 seconds'
			exit 1
		fi
		if [ "$elapsed" -ge 15 ]; then
			printf '%s\n' 'unhealthy: daemon argument missing within 15 seconds'
			exit 1
		fi
		"$sleep_command" 1 || {
			printf '%s\n' 'unhealthy: poll delay failed'
			exit 1
		}
	done
fi

[ "$#" -eq 1 ] || usage
pid=$1
case $pid in ''|*[!0-9]*) usage ;; esac
case $sync_deadline in ''|*[!0-9]*)
	printf '%s\n' 'unhealthy: invalid sync deadline'
	exit 1
	;;
esac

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
	if ! is_daemon_process "$pid"; then
		printf '%s\n' 'unhealthy: daemon argument missing'
		exit 1
	fi
fi

invocation_id=$("$systemctl_command" --user show mergewake.service --property=InvocationID --value 2>/dev/null) || invocation_id=
if [ -z "$invocation_id" ]; then
	printf '%s\n' 'unhealthy: cannot read service invocation ID'
	exit 1
fi

umask 077
journal_file=$(mktemp "${TMPDIR:-/tmp}/mergewake-health.XXXXXX") || {
	printf '%s\n' 'unhealthy: cannot create journal snapshot'
	exit 1
}
trap 'rm -f "$journal_file"' 0

if [ -n "$journal_command" ]; then
	"$journal_command" "_SYSTEMD_USER_UNIT=mergewake.service" "_SYSTEMD_INVOCATION_ID=$invocation_id" "_PID=$pid" --no-pager -o cat >"$journal_file" 2>/dev/null
	journal_status=$?
else
	sudo -n journalctl "_SYSTEMD_USER_UNIT=mergewake.service" "_SYSTEMD_INVOCATION_ID=$invocation_id" "_PID=$pid" --no-pager -o cat >"$journal_file" 2>/dev/null
	journal_status=$?
fi
if [ "$journal_status" -ne 0 ]; then
	printf '%s\n' 'unhealthy: journal query failed'
	exit 1
fi

if grep -Fq '"level":"ERROR"' "$journal_file"; then
	while IFS= read -r row || [ -n "$row" ]; do
		case $row in
			*'"level":"ERROR"'*)
				message=$(printf '%s\n' "$row" | sed -n 's/.*"msg":"\([^"]*\)".*/\1/p')
				[ -n "$message" ] || message=unknown
				allowed=0
				while IFS= read -r entry || [ -n "$entry" ]; do
					if [ -n "$entry" ] && [ "$message" = "$entry" ]; then
						allowed=1
						break
					fi
				done <<EOF
$TRANSIENT_ERROR_ALLOWLIST
EOF
				if [ "$allowed" -eq 0 ]; then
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

if [ "$age" -gt "$sync_deadline" ] && [ "$sync_ok" -eq 0 ]; then
	printf '%s\n' 'unhealthy: no successful hk change sync run'
	exit 1
fi

# The daemon is working; only its object cache store is down, and a rollback would not fix that.
if grep -Fq 'GitHub object cache unavailable' "$journal_file"; then
	printf '%s\n' 'degraded: GitHub object cache unavailable (reads go to GitHub)'
fi

exit 0
