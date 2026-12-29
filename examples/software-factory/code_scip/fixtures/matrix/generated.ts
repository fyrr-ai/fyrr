// Generated client binding
export function retry<T>(order: T) {
  return fetch("/orders/retry", { method: "POST", body: JSON.stringify(order) });
}
