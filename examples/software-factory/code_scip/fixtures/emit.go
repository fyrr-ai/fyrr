// Print the checked function identities in client.go in source order.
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
	info := &types.Info{Defs: make(map[*ast.Ident]types.Object), Uses: make(map[*ast.Ident]types.Object)}
	if _, err := new(types.Config).Check(os.Args[1], files, []*ast.File{file}, info); err != nil {
		panic(err)
	}
	calls := make(map[ast.Expr]bool)
	for node := range ast.Preorder(file) {
		switch n := node.(type) {
		case *ast.CallExpr:
			callee := n.Fun
			if sel, ok := callee.(*ast.SelectorExpr); ok {
				callee = sel.Sel
			}
			calls[callee] = true
		case *ast.Ident:
			fn, ok := info.ObjectOf(n).(*types.Func)
			if !ok {
				continue
			}
			role := "value"
			if n.Pos() == fn.Pos() {
				role = "def"
			} else if calls[n] {
				role = "call"
			}
			fmt.Println(files.PositionFor(n.Pos(), false).Offset, n.Name, fn.FullName(), role)
		}
	}
}
