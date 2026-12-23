package reap

import (
	"context"
	"slices"
	"testing"
)

func TestArchiveUsageSessionsLocalAndSSH(t *testing.T) {
	for _, remote := range []bool{false, true} {
		name := "local"
		if remote {
			name = "ssh"
		}
		t.Run(name, func(t *testing.T) {
			const target = "target"
			var calls []string
			outs := map[string]string{}
			reply := func(out string, argv ...string) {
				c := key(argv[0], argv[1:])
				if remote {
					c = key("ssh", []string{"-o", "BatchMode=yes", "-T", "-n", target, Join(argv)})
				}
				outs[c] = out
				calls = append(calls, c)
			}
			reply(`{"sessions":[{"name":"default","running":true},{"name":"stopped","running":false},{"name":"second","running":true}]}`, "herdr", "session", "list", "--json")
			reply(`{"result":{"type":"agent_list","agents":[{"name":"agent-job","cwd":"/agent"}]}}`, "herdr", "--session", "default", "agent", "list")
			reply(`{"result":{"type":"pane_list","panes":[]}}`, "herdr", "--session", "default", "pane", "list")
			reply(`{"result":{"type":"tab_list","tabs":[]}}`, "herdr", "--session", "default", "tab", "list")
			reply(`{"result":{"agents":[]}}`, "herdr", "--session", "second", "agent", "list")
			reply(`{"result":{"panes":[{"cwd":"/shell"}]}}`, "herdr", "--session", "second", "pane", "list")
			reply(`{"result":{"tabs":[{"label":"shell-job"}]}}`, "herdr", "--session", "second", "tab", "list")
			e, runner := testExec(outs, nil)
			if remote {
				e.Host.SSH = target
			}
			got, err := e.ArchiveUsage(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.Names, []string{"agent-job", "shell-job"}) || !slices.Equal(got.Cwds, []string{"/agent", "/shell"}) {
				t.Fatalf("archive usage = %+v", got)
			}
			if !slices.Equal(runner.calls, calls) {
				t.Fatalf("calls = %q, want %q", runner.calls, calls)
			}
		})
	}
}
