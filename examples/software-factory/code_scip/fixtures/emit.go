// Print the checked function and type identities in client.go in source order.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
)

func main() {
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, "client.go", nil, 0)
	if err != nil {
		panic(err)
	}
	info := &types.Info{
		Defs:       make(map[*ast.Ident]types.Object),
		Uses:       make(map[*ast.Ident]types.Object),
		Selections: make(map[*ast.SelectorExpr]*types.Selection),
	}
	if _, err := new(types.Config).Check(os.Args[1], files, []*ast.File{file}, info); err != nil {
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
}
