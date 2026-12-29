export function retry(order) { return order; }
function other(order) { return -order; }
retry = other;
export function use() { return retry(1); }
