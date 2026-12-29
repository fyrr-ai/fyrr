import { send } from "./public";
export function Panel({ f }) { send(2); f(); return <button/>; }
