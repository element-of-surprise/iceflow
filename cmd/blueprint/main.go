// blueprint checks the compilable API inventory without executing service code or contract tests.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"golang.org/x/tools/go/packages"
)

type requirement struct {
	ID        string   `json:"id"`
	Design    string   `json:"design"`
	Package   string   `json:"package"`
	APIs      []string `json:"apis"`
	Consumers []string `json:"planned_consumers"`
	Tests     []string `json:"tests"`
}

type manifest struct {
	Version        int               `json:"version"`
	Module         string            `json:"module"`
	Packages       []string          `json:"packages"`
	FrameworkFiles map[string]string `json:"framework_files"`
	External       map[string]string `json:"external"`
	Requirements   []requirement     `json:"requirements"`
}

type symbol struct {
	ID           string   `json:"id"`
	Kind         string   `json:"kind"`
	File         string   `json:"file"`
	Line         int      `json:"line"`
	Production   []string `json:"production_references,omitempty"`
	Tests        []string `json:"test_references,omitempty"`
	Dispatch     []string `json:"possible_interface_dispatch,omitempty"`
	External     string   `json:"external_role,omitempty"`
	Requirements []string `json:"requirements,omitempty"`
	generated    bool
	pkg          string
	object       types.Object
}

type report struct {
	Packages         []string          `json:"packages"`
	Requirements     int               `json:"mapped_requirements"`
	ContractTests    int               `json:"declared_contract_tests"`
	StubBodies       int               `json:"panic_stub_bodies"`
	Exports          []*symbol         `json:"exports"`
	Unused           []string          `json:"without_production_consumer"`
	Unmapped         []string          `json:"without_explicit_requirement"`
	Unspecified      []string          `json:"requirements_without_contract_tests"`
	Compiled         []string          `json:"compiled_test_packages,omitempty"`
	GeneratedExports int               `json:"generated_exports_excluded"`
	FrameworkFiles   map[string]string `json:"framework_files_excluded"`
	types            map[string]*symbol
	tests            map[string]bool
	testDirs         map[string]bool
}

type inventory struct {
	report    *report
	positions map[string]string
	generated map[string]bool
	fset      *token.FileSet
	root      string
	manifest  manifest
}

func main() {
	root := flag.String("root", ".", "service module root")
	file := flag.String("manifest", "blueprint.json", "API-to-design inventory")
	asJSON := flag.Bool("json", false, "emit the full machine-readable inventory")
	compile := flag.Bool("compile-tests", false, "compile each test package; never execute it")
	strict := flag.Bool("strict-use", false, "require every non-external handwritten export to have a production consumer")
	flag.Parse()
	ctx := context.Background()
	if err := run(ctx, *root, *file, *asJSON, *compile, *strict); err != nil {
		err = errors.E(ctx, errors.CatInternal, errors.TypePreconditionFailed, err)
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, root, file string, asJSON, compile, strict bool) error {
	root, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	m, err := readManifest(filepath.Join(root, file))
	if err != nil {
		return err
	}
	r, err := analyze(ctx, root, m)
	if err != nil {
		return err
	}
	if err := reconcile(root, m, r); err != nil {
		return err
	}
	if compile {
		if err := compileTests(ctx, root, r); err != nil {
			return err
		}
	}
	if asJSON {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(r); err != nil {
			return err
		}
	} else {
		fmt.Printf("Packages: %d; mapped requirements: %d; declared contract tests: %d; panic stubs: %d\n",
			len(r.Packages), r.Requirements, r.ContractTests, r.StubBodies)
		fmt.Printf("Handwritten exports: %d; without production consumer: %d; without explicit API mapping: %d\n",
			len(r.Exports), len(r.Unused), len(r.Unmapped))
		var eligible, consumed, external int
		for _, item := range r.Exports {
			if item.External != "" {
				external++
				continue
			}
			eligible++
			if len(item.Production) != 0 || len(item.Dispatch) != 0 {
				consumed++
			}
		}
		fmt.Printf("Internal consumption: %d/%d; explicit client/framework roles: %d\n", consumed, eligible, external)
		fmt.Printf("Requirements without linked behavioral contract tests: %d\n", len(r.Unspecified))
		if compile {
			fmt.Printf("Compiled %d test packages without executing them.\n", len(r.Compiled))
		}
		fmt.Println("This is static API accounting, not behavioral coverage or release evidence.")
	}
	if len(r.Unmapped) != 0 {
		return fmt.Errorf("%d handwritten exports lack requirement mappings; inspect -json", len(r.Unmapped))
	}
	if strict && len(r.Unused) != 0 {
		return fmt.Errorf("%d non-external exports lack production consumers; inspect -json", len(r.Unused))
	}
	return nil
}

func readManifest(path string) (manifest, error) {
	f, err := os.Open(path)
	if err != nil {
		return manifest{}, err
	}
	defer f.Close()
	decoder := json.NewDecoder(f)
	decoder.DisallowUnknownFields()
	var m manifest
	if err := decoder.Decode(&m); err != nil {
		return m, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return m, fmt.Errorf("manifest must contain exactly one document")
	}
	if m.Version != 1 || m.Module == "" {
		return m, fmt.Errorf("unsupported manifest version or missing module")
	}
	return m, nil
}

func analyze(ctx context.Context, root string, m manifest) (*report, error) {
	fset := token.NewFileSet()
	loaded, err := packages.Load(&packages.Config{
		Context: ctx, Dir: root, Fset: fset, Tests: true,
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles | packages.NeedImports |
			packages.NeedTypes | packages.NeedSyntax | packages.NeedTypesInfo | packages.NeedModule,
	}, "./...")
	if err != nil {
		return nil, err
	}
	var loadErrors []error
	packages.Visit(loaded, nil, func(p *packages.Package) {
		for _, err := range p.Errors {
			loadErrors = append(loadErrors, fmt.Errorf("%s: %s", p.ID, err))
		}
	})
	if len(loadErrors) != 0 {
		return nil, errors.Join(loadErrors...)
	}
	r := &report{
		types: map[string]*symbol{}, tests: map[string]bool{}, testDirs: map[string]bool{},
		Unused: []string{}, Unmapped: []string{}, Unspecified: []string{}, FrameworkFiles: m.FrameworkFiles,
	}
	positions := map[string]string{}
	generated := map[string]bool{}
	inventory := inventory{r, positions, generated, fset, root, m}
	seen := map[string]bool{}
	for _, p := range loaded {
		if !withinModule(p.PkgPath, m.Module) || strings.HasSuffix(p.PkgPath, ".test") {
			continue
		}
		for _, file := range p.Syntax {
			path := relative(root, fset.Position(file.Pos()).Filename)
			generated[path] = ast.IsGenerated(file) || m.FrameworkFiles[path] != ""
			if strings.HasSuffix(path, "_test.go") {
				r.testDirs[filepath.Dir(path)] = true
				for _, decl := range file.Decls {
					if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && isTest(fn.Name.Name) {
						r.tests[filepath.ToSlash(filepath.Dir(path))+"."+fn.Name.Name] = true
					}
				}
			} else if !seen[path] {
				seen[path] = true
				if !generated[path] {
					r.StubBodies += countStubs(file)
				}
			}
		}
		if p.ID == p.PkgPath && !strings.HasSuffix(p.PkgPath, "_test") {
			r.Packages = append(r.Packages, strings.TrimPrefix(p.PkgPath, m.Module+"/"))
		}
		for _, name := range p.Types.Scope().Names() {
			object := p.Types.Scope().Lookup(name)
			if !object.Exported() {
				continue
			}
			inventory.add(object, "", objectKind(object))
			tn, ok := object.(*types.TypeName)
			if !ok {
				continue
			}
			named, ok := tn.Type().(*types.Named)
			if !ok {
				continue
			}
			for i := 0; i < named.NumMethods(); i++ {
				method := named.Method(i)
				if method.Exported() {
					inventory.add(method, name, "method")
				}
			}
			switch value := named.Underlying().(type) {
			case *types.Interface:
				for i := 0; i < value.NumExplicitMethods(); i++ {
					method := value.ExplicitMethod(i)
					if method.Exported() {
						inventory.add(method, name, "interface-method")
					}
				}
			case *types.Struct:
				for i := 0; i < value.NumFields(); i++ {
					field := value.Field(i)
					if field.Exported() {
						inventory.add(field, name, "field")
					}
				}
			}
		}
	}
	var boundaryErrors []error
	for _, p := range loaded {
		if !withinModule(p.PkgPath, m.Module) || strings.HasSuffix(p.PkgPath, ".test") {
			continue
		}
		for _, file := range p.Syntax {
			path := relative(root, fset.Position(file.Pos()).Filename)
			if generated[path] || strings.HasPrefix(path, "cmd/blueprint/") {
				continue
			}
			test := strings.HasSuffix(path, "_test.go")
			ast.Inspect(file, func(node ast.Node) bool {
				if imported, ok := node.(*ast.ImportSpec); ok && !test {
					pkg, _ := p.TypesInfo.Implicits[imported].(*types.PkgName)
					if imported.Name != nil {
						pkg, _ = p.TypesInfo.Defs[imported.Name].(*types.PkgName)
					}
					if pkg != nil && forbiddenImport(pkg.Imported().Path()) {
						boundaryErrors = append(boundaryErrors, fmt.Errorf("%s: prohibited direct import %s", path, pkg.Imported().Path()))
					}
				}
				if blankReference(node) {
					return false
				}
				id, ok := node.(*ast.Ident)
				if !ok {
					return true
				}
				object := p.TypesInfo.Uses[id]
				if object == nil {
					return true
				}
				if !test && object.Pkg() != nil && object.Pkg().Path() == "github.com/gostdlib/db/safe" && object.Name() == "NewUnsafe" {
					boundaryErrors = append(boundaryErrors, fmt.Errorf("%s: unsafe SQL escape hatch", path))
				}
				target := r.types[positions[positionKey(fset, object.Pos())]]
				if target == nil {
					return true
				}
				location := fmt.Sprintf("%s:%d", path, fset.Position(id.Pos()).Line)
				if test {
					target.Tests = appendUnique(target.Tests, location)
				} else if p.PkgPath != target.pkg || target.Kind == "interface-method" {
					target.Production = appendUnique(target.Production, location)
				}
				return true
			})
		}
	}
	if len(boundaryErrors) != 0 {
		return nil, errors.Join(boundaryErrors...)
	}
	interfaceDispatch(r)
	for _, item := range r.types {
		if item.generated || strings.HasPrefix(item.File, "cmd/blueprint/") {
			if item.generated {
				r.GeneratedExports++
			}
			continue
		}
		item.External = m.External[item.ID]
		slices.Sort(item.Production)
		slices.Sort(item.Tests)
		slices.Sort(item.Dispatch)
		r.Exports = append(r.Exports, item)
		if len(item.Production) == 0 && len(item.Dispatch) == 0 && item.External == "" {
			r.Unused = append(r.Unused, item.ID)
		}
	}
	slices.Sort(r.Packages)
	slices.Sort(r.Unused)
	slices.SortFunc(r.Exports, func(a, b *symbol) int { return strings.Compare(a.ID, b.ID) })
	for test := range r.tests {
		if !strings.HasPrefix(test, "cmd/blueprint.") {
			r.ContractTests++
		}
	}
	return r, nil
}

func (i inventory) add(o types.Object, owner, kind string) {
	pos := i.fset.Position(o.Pos())
	path := relative(i.root, pos.Filename)
	if strings.HasSuffix(path, "_test.go") || !withinModule(o.Pkg().Path(), i.manifest.Module) {
		return
	}
	pkg := strings.TrimPrefix(o.Pkg().Path(), i.manifest.Module+"/")
	id := pkg + "."
	if owner != "" {
		id += owner + "."
	}
	id += o.Name()
	i.positions[positionKey(i.fset, o.Pos())] = id
	i.report.types[id] = &symbol{
		ID: id, Kind: kind, File: path, Line: pos.Line, generated: i.generated[path],
		pkg: o.Pkg().Path(), object: o,
	}
}

func interfaceDispatch(r *report) {
	for _, contract := range r.types {
		if contract.Kind != "type" {
			continue
		}
		iface, ok := contract.object.Type().Underlying().(*types.Interface)
		if !ok {
			continue
		}
		for _, implementation := range r.types {
			named, ok := implementation.object.Type().(*types.Named)
			if implementation.Kind != "type" || !ok {
				continue
			}
			if _, isInterface := named.Underlying().(*types.Interface); isInterface {
				continue
			}
			if !types.Implements(types.NewPointer(named), iface) {
				continue
			}
			for i := 0; i < iface.NumMethods(); i++ {
				method := iface.Method(i)
				source := r.types[contract.ID+"."+method.Name()]
				target := r.types[implementation.ID+"."+method.Name()]
				if source != nil && target != nil && len(source.Production) != 0 {
					target.Dispatch = appendUnique(target.Dispatch, source.ID)
				}
			}
		}
	}
}

func reconcile(root string, m manifest, r *report) error {
	design, err := os.ReadFile(filepath.Join(root, "DESIGN.md"))
	if err != nil {
		return err
	}
	for _, expected := range m.Packages {
		if !slices.Contains(r.Packages, expected) {
			return fmt.Errorf("planned package %q is missing", expected)
		}
	}
	for file, reason := range m.FrameworkFiles {
		if !filepath.IsLocal(file) || reason == "" {
			return fmt.Errorf("invalid framework exclusion %q", file)
		}
		if _, err := os.Stat(filepath.Join(root, file)); err != nil {
			return err
		}
	}
	for id, reason := range m.External {
		if r.types[id] == nil || reason == "" {
			return fmt.Errorf("unknown or unexplained external API %q", id)
		}
	}
	ids, mapped := map[string]bool{}, map[string]bool{}
	for _, req := range m.Requirements {
		if req.ID == "" || ids[req.ID] || len(req.APIs) == 0 {
			return fmt.Errorf("incomplete or duplicate requirement %q", req.ID)
		}
		ids[req.ID] = true
		if !hasHeading(string(design), req.Design) {
			return fmt.Errorf("%s: design heading %q is missing", req.ID, req.Design)
		}
		if !slices.Contains(r.Packages, req.Package) {
			return fmt.Errorf("%s: package %q is missing", req.ID, req.Package)
		}
		surface, visited := map[string]bool{}, map[types.Type]bool{}
		for _, name := range req.APIs {
			id := req.Package + "." + name
			if r.types[id] == nil {
				return fmt.Errorf("%s: API %q is missing", req.ID, id)
			}
			if len(req.Consumers) == 0 && m.External[id] == "" {
				return fmt.Errorf("%s: API %q needs a planned consumer or explicit external role", req.ID, id)
			}
			surface[id] = true
			mapDataSurface(r.types[id].object.Type(), m.Module, surface, visited)
		}
		for id := range surface {
			mapped[id] = true
			if item := r.types[id]; item != nil {
				item.Requirements = appendUnique(item.Requirements, req.ID)
			}
		}
		for _, consumer := range req.Consumers {
			if !slices.Contains(r.Packages, consumer) {
				return fmt.Errorf("%s: planned consumer %q is missing", req.ID, consumer)
			}
		}
		for _, test := range req.Tests {
			if !r.tests[test] {
				return fmt.Errorf("%s: contract test %q is missing", req.ID, test)
			}
		}
		if len(req.Tests) == 0 {
			r.Unspecified = append(r.Unspecified, req.ID)
		}
	}
	for _, item := range r.Exports {
		if !mapped[item.ID] && item.External == "" {
			r.Unmapped = append(r.Unmapped, item.ID)
		}
	}
	r.Requirements = len(ids)
	return nil
}

// Function signatures account for their data shapes, not for unrelated methods on those types.
func mapDataSurface(t types.Type, module string, mapped map[string]bool, visited map[types.Type]bool) {
	if visited[t] {
		return
	}
	visited[t] = true
	switch t := t.(type) {
	case *types.Alias:
		mapDataSurface(types.Unalias(t), module, mapped, visited)
	case *types.Pointer:
		mapDataSurface(t.Elem(), module, mapped, visited)
	case *types.Slice:
		mapDataSurface(t.Elem(), module, mapped, visited)
	case *types.Array:
		mapDataSurface(t.Elem(), module, mapped, visited)
	case *types.Map:
		mapDataSurface(t.Key(), module, mapped, visited)
		mapDataSurface(t.Elem(), module, mapped, visited)
	case *types.Signature:
		if t.Recv() != nil {
			mapDataSurface(t.Recv().Type(), module, mapped, visited)
		}
		for _, tuple := range []*types.Tuple{t.Params(), t.Results()} {
			for i := 0; i < tuple.Len(); i++ {
				mapDataSurface(tuple.At(i).Type(), module, mapped, visited)
			}
		}
	case *types.Named:
		for i := 0; i < t.TypeArgs().Len(); i++ {
			mapDataSurface(t.TypeArgs().At(i), module, mapped, visited)
		}
		object := t.Obj()
		if object.Pkg() == nil || !withinModule(object.Pkg().Path(), module) {
			return
		}
		id := strings.TrimPrefix(object.Pkg().Path(), module+"/") + "." + object.Name()
		mapped[id] = true
		if data, ok := t.Underlying().(*types.Struct); ok {
			for i := 0; i < data.NumFields(); i++ {
				field := data.Field(i)
				if field.Exported() {
					mapped[id+"."+field.Name()] = true
					mapDataSurface(field.Type(), module, mapped, visited)
				}
			}
		}
	}
}

func isTest(name string) bool { return strings.HasPrefix(name, "Test") && name != "TestMain" }

func forbiddenImport(path string) bool {
	return path == "context" || path == "sync" || path == "github.com/gostdlib/base/init" ||
		strings.HasPrefix(path, "golang.org/x/sync")
}

// compileTests links each test package without executing it and removes its binary before linking the next.
// The temporary directory also owns any incomplete output left by a failed command.
func compileTests(ctx context.Context, root string, r *report) (err error) {
	output, err := os.MkdirTemp("", "iceflow-contracts-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(output)) }()
	var targets []string
	for dir := range r.testDirs {
		targets = append(targets, "./"+filepath.ToSlash(dir))
	}
	slices.Sort(targets)
	for _, target := range targets {
		key := sha256.Sum256([]byte(target))
		binary := filepath.Join(output, fmt.Sprintf("%x.test", key))
		command := exec.CommandContext(ctx, "go", "test", "-c", "-o", binary, target)
		command.Dir = root
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("compile %s: %w\n%s", target, err, output)
		}
		if err := os.Remove(binary); err != nil {
			return fmt.Errorf("remove compiled test for %s: %w", target, err)
		}
		r.Compiled = append(r.Compiled, target)
	}
	return nil
}

func blankReference(node ast.Node) bool {
	switch node := node.(type) {
	case *ast.ValueSpec:
		for _, name := range node.Names {
			if name.Name != "_" {
				return false
			}
		}
		return len(node.Names) != 0
	case *ast.AssignStmt:
		for _, expression := range node.Lhs {
			id, ok := expression.(*ast.Ident)
			if !ok || id.Name != "_" {
				return false
			}
		}
		return len(node.Lhs) != 0
	}
	return false
}

func countStubs(file *ast.File) int {
	count := 0
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			return true
		}
		name, ok := call.Fun.(*ast.Ident)
		if !ok || name.Name != "panic" {
			return true
		}
		value, ok := call.Args[0].(*ast.BasicLit)
		if ok && value.Value == `"not implemented"` {
			count++
		}
		return true
	})
	return count
}

func hasHeading(document, heading string) bool {
	for line := range strings.SplitSeq(document, "\n") {
		if strings.HasPrefix(line, "#") && strings.TrimSpace(strings.TrimLeft(line, "#")) == heading {
			return true
		}
	}
	return false
}
func relative(root, path string) string {
	value, err := filepath.Rel(root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(value)
}
func withinModule(path, module string) bool {
	return path == module || strings.HasPrefix(path, module+"/")
}
func positionKey(fset *token.FileSet, pos token.Pos) string {
	value := fset.Position(pos)
	return fmt.Sprintf("%s:%d", value.Filename, value.Offset)
}
func appendUnique(values []string, value string) []string {
	if !slices.Contains(values, value) {
		return append(values, value)
	}
	return values
}
func objectKind(object types.Object) string {
	switch object.(type) {
	case *types.Func:
		return "function"
	case *types.TypeName:
		return "type"
	case *types.Const:
		return "constant"
	default:
		return "variable"
	}
}
