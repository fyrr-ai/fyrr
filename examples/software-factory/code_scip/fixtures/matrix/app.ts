import { send as rerun } from "./public";
interface Service {
  retry(order: number): void;
  retry(order: string): void;
}
class Base implements Service {
  retry(order: number): void;
  retry(order: string): void;
  retry(order: number | string) { rerun(order); }
}
class Child extends Base {}
export function start(svc: Service, child: Child) {
  rerun<number>(1);
  svc.retry(2);
  child.retry("3");
  const f = rerun;
  f(4);
}
