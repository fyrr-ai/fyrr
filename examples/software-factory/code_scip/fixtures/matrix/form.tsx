import { send } from "./public";
export function Form(f: () => void) { send(3); f(); return <form/>; }
