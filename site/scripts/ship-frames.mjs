// Counts the pending animation frames of ship loops in `window.__shipFrames`. Runs in
// the page (Playwright `addInitScript`), so it is self-contained. A frame belongs to a
// ship loop when its callback draws sprites or slips, or when a ship frame scheduled
// it: a loop that hands its frames to another callback, such as an idle one, stays
// counted (#399, N68).
export function trackShipFrames() {
  const pending = window.__shipFrames = new Set();
  const request = window.requestAnimationFrame.bind(window), cancel = window.cancelAnimationFrame.bind(window);
  let inShipFrame = false;
  window.requestAnimationFrame = callback => {
    const ship = inShipFrame || /drawSprite|slips\.forEach/.test(String(callback));
    const id = request(now => {
      pending.delete(id);
      const outer = inShipFrame;
      inShipFrame = ship;
      try { callback(now); } finally { inShipFrame = outer; }
    });
    if (ship) pending.add(id);
    return id;
  };
  window.cancelAnimationFrame = id => { pending.delete(id); cancel(id); };
}
