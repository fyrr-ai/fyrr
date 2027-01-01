export interface Contract { run(x: number): number }
export class Alpha implements Contract { run(x: number) { return x + 1 } }
export class Bravo implements Contract { run(x: number) { return x + 2 } }
export class Decoy { run(x: number) { return x + 3 } }
export { Alpha as Selected }
export class Many {
  run(x: number): number
  run(x: string): string
  run(x: number | string) { return x }
}
