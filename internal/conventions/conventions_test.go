// Package conventions checks the coding rules of CLAUDE.md that a compiler
// cannot. It has no production code; `go test ./...` runs it in CI.
package conventions

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const root = "../.."

// maxFuncLines bounds a function. A longer one is split into named steps.
const maxFuncLines = 150

// longFuncs are the functions that were over the bound when the rule came in.
// Take an entry out when its function fits; do not add one.
var longFuncs = []string{
	"cmd/mergewake.run",
	"cmd/mergewake.runDaemonLoops",
	"internal/archive.planListed",
	"internal/pipeline.ArchiveJobs",
	"internal/pipeline.DeliverFindings",
	"internal/pipeline.NotifyPR",
	"internal/pipeline.ObservePR",
	"internal/pipeline.Reap",
	"internal/pipeline.ReapLegacy",
	"internal/pipeline.RetryReview",
	"internal/pipeline.Review",
	"internal/pipeline.baseChangesDropped",
	"internal/pipeline.buildRoundContext",
	"internal/pipeline.deliverDeferNotices",
	"internal/pipeline.escalateAuthorLadder",
	"internal/pipeline.followUpDeliveries",
	"internal/pipeline.livenessForDay",
	"internal/pipeline.mergeGateReview",
	"internal/pipeline.reapArchive",
	"internal/pipeline.reapOrphanWorktrees",
	"internal/pipeline.recovery",
	"internal/pipeline.redactRemovedDiffLinesOldSide",
	"internal/pipeline.removeRemote",
	"internal/pipeline.runPass",
	"internal/pipeline.verdictEvent",
	"internal/pipeline.visit",
	"internal/pipeline.watch",
	"internal/policy.Validate",
}

// clocked are the packages whose types carry an injected clock (Now or now).
var clocked = []string{"internal/pipeline", "internal/github", "internal/github/webhookstate", "internal/daemon", "internal/integrations", "internal/outcomes"}

type source struct {
	dir  string
	file *ast.File
}

func sources(t *testing.T) (*token.FileSet, []source) {
	t.Helper()
	fset := token.NewFileSet()
	var out []source
	for _, top := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, filepath.Dir(path))
			out = append(out, source{filepath.ToSlash(rel), f})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(out) == 0 {
		t.Fatal("no source files found")
	}
	return fset, out
}

// selector returns the "x.y" name of a call to a package function or method on
// a plain identifier, and the called name alone otherwise.
func selector(e ast.Expr) (full, name string) {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return "", ""
	}
	s, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	if x, ok := s.X.(*ast.Ident); ok {
		return x.Name + "." + s.Sel.Name, s.Sel.Name
	}
	return s.Sel.Name, s.Sel.Name
}

func isLiteral(e ast.Expr) bool {
	b, ok := e.(*ast.BasicLit)
	return ok && b.Kind == token.STRING
}

func TestStateFileErrorsAreHandled(t *testing.T) {
	fset, files := sources(t)
	for _, src := range files {
		ast.Inspect(src.file, func(n ast.Node) bool {
			a, ok := n.(*ast.AssignStmt)
			if !ok || len(a.Rhs) != 1 {
				return true
			}
			last, ok := a.Lhs[len(a.Lhs)-1].(*ast.Ident)
			if !ok || last.Name != "_" {
				return true
			}
			full, name := selector(a.Rhs[0])
			if full == "fsutil.ReadJSON" || full == "fsutil.WriteJSON" || name == "readRoundRuleState" || name == "saveRoundRuleState" {
				t.Errorf("%s: the error of %s is dropped: a state file that cannot be read is not an empty one", fset.Position(a.Pos()), full)
			}
			return true
		})
	}
}

func TestStampsUseTheInjectedClock(t *testing.T) {
	fset, files := sources(t)
	for _, src := range files {
		if !slices.Contains(clocked, src.dir) {
			continue
		}
		ast.Inspect(src.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if s, ok := call.Fun.(*ast.SelectorExpr); ok && s.Sel.Name == "UTC" {
				if full, _ := selector(s.X); full == "time.Now" {
					t.Errorf("%s: time.Now().UTC() stamps a record with the wall clock: use the type's now()", fset.Position(call.Pos()))
				}
			}
			return true
		})
	}
}

func TestAuditCommandsAreConstants(t *testing.T) {
	fset, files := sources(t)
	for _, src := range files {
		if src.dir != "internal/pipeline" {
			continue
		}
		ast.Inspect(src.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if _, name := selector(call); name == "audit" && len(call.Args) == 4 && isLiteral(call.Args[1]) {
				t.Errorf("%s: name the audit command in audit_commands.go", fset.Position(call.Pos()))
			}
			return true
		})
	}
}

func TestGateStatesAreConstants(t *testing.T) {
	fset, files := sources(t)
	verdict := func(e ast.Expr) bool {
		s, ok := e.(*ast.SelectorExpr)
		if !ok || s.Sel.Name != "State" {
			return false
		}
		x, ok := s.X.(*ast.Ident)
		return ok && x.Name == "v"
	}
	literal := func(e ast.Expr) bool {
		b, ok := e.(*ast.BasicLit)
		return ok && slices.Contains([]string{`"ready"`, `"blocked"`, `"pending"`}, b.Value)
	}
	for _, src := range files {
		if src.dir != "internal/pipeline" {
			continue
		}
		ast.Inspect(src.file, func(n ast.Node) bool {
			bad := false
			switch x := n.(type) {
			case *ast.BinaryExpr:
				bad = verdict(x.X) && literal(x.Y)
			case *ast.AssignStmt:
				bad = len(x.Lhs) == 1 && verdict(x.Lhs[0]) && literal(x.Rhs[0])
			}
			if bad {
				t.Errorf("%s: use prstatus.Ready, Blocked or Pending for a gate state", fset.Position(n.Pos()))
			}
			return true
		})
	}
}

func TestFunctionsStayShort(t *testing.T) {
	fset, files := sources(t)
	long := map[string]bool{}
	for _, src := range files {
		for _, d := range src.file.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			lines := fset.Position(fn.End()).Line - fset.Position(fn.Pos()).Line + 1
			if lines <= maxFuncLines {
				continue
			}
			name := fmt.Sprintf("%s.%s", src.dir, fn.Name.Name)
			long[name] = true
			if !slices.Contains(longFuncs, name) {
				t.Errorf("%s: %s has %d lines, over %d: split it into named steps", fset.Position(fn.Pos()), name, lines, maxFuncLines)
			}
		}
	}
	for _, name := range longFuncs {
		if !long[name] {
			t.Errorf("%s fits the bound now: take it out of longFuncs", name)
		}
	}
}
