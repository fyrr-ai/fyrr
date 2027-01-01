import { Contract, Selected as Parent, Many } from "./base"
export class Derived extends Parent {
  /* ž🐈 */ override run(x: number) { return x + 4 }
}
export class Inherited extends Parent {}
export class StaticOnly extends Parent {
  static run(x: number) { return x + 5 }
}
export class Multi extends Many {
  override run(x: number): number
  override run(x: string): string
  override run(x: number | string) { return x }
}
export function probe(d: Derived, i: Inherited, s: StaticOnly, b: Parent, c: Contract, m: Multi, u: any) {
  const values = [d.run, i.run, s.run, StaticOnly.run]
  /* ž🐈 */ b.run(0)
  c.run(1)
  m.run(2)
  m.run("3")
  u.run(4)
  return values
}
