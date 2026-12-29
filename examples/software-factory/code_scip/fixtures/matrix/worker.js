import { send } from "./public";
export function work(f) { send(1); f(); }
