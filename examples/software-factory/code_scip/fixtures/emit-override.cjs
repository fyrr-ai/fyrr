// Approved build only. Emit one direct instance override from the two-file project.
const assert = require("node:assert/strict");
const { createRequire } = require("node:module");
const { relative } = require("node:path");

const indexer = require.resolve("@sourcegraph/scip-typescript/package.json");
assert.equal(require(indexer).version, "0.6.2");
const ts = createRequire(indexer)("typescript");
assert.equal(ts.version, "6.0.3");
const rev = process.argv[2];
assert.ok(rev === "a" || rev === "b");
const config = ts.getParsedCommandLineOfConfigFile("tsconfig.json", {}, {
  ...ts.sys,
  onUnRecoverableConfigFileDiagnostic(d) { throw Error(`TS${d.code}`); },
});
assert.deepEqual(config.errors.map(d => d.code), []);
assert.ok(!config.options.noCheck, "unchecked project");
const program = ts.createProgram(config.fileNames, config.options);
const files = program.getSourceFiles().filter(f => !program.isSourceFileDefaultLibrary(f));
const path = f => relative(process.cwd(), f.fileName);
assert.deepEqual(files.map(path).sort(), ["base.ts", "caller.ts"]);
const diagnostics = ts.getPreEmitDiagnostics(program);
assert.deepEqual(diagnostics.map(d => d.code), [], "TypeScript diagnostics");
const checker = program.getTypeChecker();

function span(node) {
  const file = node.getSourceFile();
  const bytes = pos => Buffer.byteLength(file.text.slice(0, pos));
  return [path(file), bytes(node.getStart()), bytes(node.end)];
}

const only = items => items?.length === 1 ? items[0] : undefined;
const symbol = node => checker.getSymbolAtLocation(node.name);

function instance(type, key, owner) {
  const property = checker.getPropertyOfType(type, key);
  // Instantiated properties can wrap the declaration symbol.
  const root = property && only(checker.getRootSymbols(property));
  const member = only(root?.getDeclarations());
  if (!member || member.parent !== owner || !ts.isMethodDeclaration(member)) return;
  if (!ts.isIdentifier(member.name) || !member.body || symbol(member) !== root) return;
  if (ts.getCombinedModifierFlags(member) & ts.ModifierFlags.Static) return;
  return member;
}

const pairs = [];
for (const child of program.getSourceFile("caller.ts").statements) {
  if (!ts.isClassDeclaration(child) || !child.name || child.typeParameters) continue;
  const clause = child.heritageClauses?.find(c => c.token === ts.SyntaxKind.ExtendsKeyword);
  const heritage = only(clause?.types);
  if (!heritage || !ts.isIdentifier(heritage.expression)) continue;
  if (only(symbol(child)?.getDeclarations()) !== child) continue;
  const type = checker.getDeclaredTypeOfSymbol(symbol(child));
  const parent = only(checker.getBaseTypes(type));
  if (!parent || parent.symbol !== checker.getTypeAtLocation(heritage).symbol) continue;
  const base = only(parent.symbol?.getDeclarations());
  if (!base || !ts.isClassDeclaration(base) || !base.name || base.typeParameters) continue;
  if (base.getSourceFile() !== program.getSourceFile("base.ts")) continue;

  for (const member of child.members) {
    if (!ts.isMethodDeclaration(member) || !ts.isIdentifier(member.name)) continue;
    if (!(ts.getCombinedModifierFlags(member) & ts.ModifierFlags.Override)) continue;
    if (instance(type, member.name.text, child) !== member) continue;
    const target = instance(parent, member.name.text, base);
    if (!target || symbol(member) === symbol(target)) continue;
    const names = { label: child.name.text, target: base.name.text };
    const method = [span(target.name)];
    pairs.push([
      { ...names, site: span(heritage.expression), from: span(child.name), to: [span(base.name)], method },
      { ...names, from: [span(member.name)], to: method },
    ]);
  }
}

assert.equal(pairs.length, 1, `expected one direct override, got ${pairs.length}`);
const rows = [{ rev, compiler: ts.version, diagnostics: diagnostics.length }, ...pairs[0]];
for (const row of rows) console.log(JSON.stringify(row));
