import { retry as again } from "./rebound";
export function use() { return again(1); }
