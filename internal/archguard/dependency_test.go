// Package archguard tests the direct dependencies of production Go files.
package archguard

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	module    = "github.com/hojun-choi/crosscarry-lab-public/internal/"
	transport = "platform/exchange/binance"
	cooldown  = "platform/exchange/cooldown"
	limiter   = "platform/exchange/scopelimiter"
)

// A new internal dependency must be reviewed here. In particular, snapshot
// projection, serialization and request scheduling do not import adapters.
var internalDeps = map[string][]string{
	transport: {cooldown, "platform/ratelimit", "platform/privateerror"},
	cooldown:  {"platform/ratelimit", "platform/systemfeed"},
}

func TestProductionDependencies(t *testing.T) {
	root := ".."
	err := filepath.WalkDir(root, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == "testdata" {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			return nil
		}
		dir, err := filepath.Rel(root, filepath.Dir(file))
		if err != nil {
			return err
		}
		for _, issue := range violations(t, file, filepath.ToSlash(dir)) {
			t.Error(issue)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func violations(t *testing.T, file, dir string) []string {
	t.Helper()
	files := token.NewFileSet()
	src, err := parser.ParseFile(files, file, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var issues []string
	reject := func(pos token.Pos, reason string) {
		issues = append(issues, files.Position(pos).String()+": "+reason)
	}
	for _, spec := range src.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case strings.HasPrefix(path, module):
			if !slices.Contains(internalDeps[dir], strings.TrimPrefix(path, module)) {
				reject(spec.Pos(), dir+" cannot import "+path)
			}
		case path == "net/http" && (dir == cooldown || dir == limiter):
			// These packages only consume HTTP metadata. Reject aliases
			// that expose request methods, including dot imports.
			name := "http"
			if spec.Name != nil {
				name = spec.Name.Name
			}
			if name == "." {
				reject(spec.Pos(), "forbidden dot import of net/http")
				continue
			}
			ast.Inspect(src, func(node ast.Node) bool {
				sel, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				id, ok := sel.X.(*ast.Ident)
				if !ok || id.Name != name || id.Obj != nil {
					return true
				}
				switch sel.Sel.Name {
				case "Header", "Response", "ParseTime", "StatusForbidden", "StatusTeapot", "StatusTooManyRequests":
				default:
					reject(sel.Pos(), "forbidden HTTP selector "+sel.Sel.Name)
				}
				return true
			})
		case path == "net" || strings.HasPrefix(path, "net/"):
			if dir != transport && path != "net/url" {
				reject(spec.Pos(), dir+" cannot import "+path)
			}
		}
	}
	return issues
}

func TestDependencyExamples(t *testing.T) {
	for _, tc := range []struct{ file, dir, want string }{
		{"metadata", cooldown, ""},
		{"adapter", "hedge/openorders", "cannot import " + module + transport},
		{"alias", cooldown, "forbidden HTTP selector Get"},
		{"dot", limiter, "forbidden dot import"},
		{"socket", "platform/sharedrequest", "cannot import net"},
	} {
		t.Run(tc.file, func(t *testing.T) {
			got := violations(t, filepath.Join("testdata", tc.file+".go"), tc.dir)
			if tc.want == "" && len(got) == 0 {
				return
			}
			if tc.want != "" && len(got) == 1 && strings.Contains(got[0], tc.want) {
				return
			}
			t.Fatalf("diagnostics %q, want %q", got, tc.want)
		})
	}
}
