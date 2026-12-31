// Print the checked function and type identities in client.go in source order.
package main

import (
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
)

func main() {
	files := token.NewFileSet()
	source, err := os.ReadFile("client.go")
	if err != nil {
		panic(err)
	}
	file, err := parser.ParseFile(files, "client.go", source, 0)
	if err != nil {
		panic(err)
	}
	info := &types.Info{
		Defs:       make(map[*ast.Ident]types.Object),
		Uses:       make(map[*ast.Ident]types.Object),
		Selections: make(map[*ast.SelectorExpr]*types.Selection),
	}
	pkg, err := new(types.Config).Check(os.Args[1], files, []*ast.File{file}, info)
	if err != nil {
		panic(err)
	}
	calls := make(map[ast.Expr]string)
	for node := range ast.Preorder(file) {
		switch n := node.(type) {
		case *ast.CallExpr:
			callee, role := n.Fun, "call"
			if sel, ok := callee.(*ast.SelectorExpr); ok {
				callee = sel.Sel
				selection := info.Selections[sel]
				if selection != nil && selection.Kind() == types.MethodVal && len(selection.Index()) > 1 {
					// A promoted method can itself belong to an embedded interface.
					receiver := selection.Obj().(*types.Func).Signature().Recv().Type()
					if !types.IsInterface(receiver) {
						role = "promoted"
					}
				}
			}
			calls[callee] = role
		case *ast.Ident:
			offset := files.PositionFor(n.Pos(), false).Offset
			// An embedded field both declares a field and uses a type.
			if t, ok := info.Uses[n].(*types.TypeName); ok && t.Pkg() != nil {
				fmt.Println(offset, n.Name, t.Pkg().Path()+"."+t.Name(), "ref")
			}
			if t, ok := info.Defs[n].(*types.TypeName); ok {
				fmt.Println(offset, n.Name, t.Pkg().Path()+"."+t.Name(), "type")
			}
			fn, ok := info.ObjectOf(n).(*types.Func)
			if !ok {
				continue
			}
			role := "value"
			if n.Pos() == fn.Pos() {
				role = "def"
			} else if calls[n] != "" {
				role = calls[n]
			}
			fmt.Println(offset, n.Name, fn.FullName(), role)
		}
	}

	// Compare just these two value method sets. Neither decides a dynamic call.
	fmt.Printf("source %x\n", sha256.Sum256(source))
	offset := func(obj types.Object) int { return files.PositionFor(obj.Pos(), false).Offset }
	runner := pkg.Scope().Lookup("Runner").Type().(*types.Named)
	iface := runner.Underlying().(*types.Interface)
	for _, name := range []string{"Client", "Decoy"} {
		value := pkg.Scope().Lookup(name).Type().(*types.Named)
		method := types.NewMethodSet(value).Lookup(pkg, "Retry").Obj().(*types.Func)
		fmt.Println("implements", offset(value.Obj()), value, offset(runner.Obj()), runner,
			offset(method), method.FullName(), types.Implements(value, iface))
	}
}
