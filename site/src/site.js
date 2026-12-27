/* site.js — what every page shares below the header: reveal on scroll, and the footer's sea and lighthouse.
   Ambient art (charts, coasts, fog, the lighthouse) always moves while on screen: it is the design.
   Only entrance effects such as the reveal respect a reduced-motion setting. */
(function () {
  'use strict';
  document.documentElement.classList.add('js');

  /* whileVisible(el, start) keeps start(el)'s loop going only while el is on screen and the tab is
     visible: start returns stop, and runs again when el comes back */
  function whileVisible(el, start) {
    var stop = null, visible = false;
    function update() {
      var on = visible && !document.hidden;
      if (on && !stop) stop = start(el);
      if (!on && stop) { stop(); stop = null; }
    }
    new IntersectionObserver(function (entries) { visible = entries[0].isIntersecting; update(); }, { rootMargin: '100px 0px' }).observe(el);
    document.addEventListener('visibilitychange', update);
  }

  /* .rv elements fade in as they scroll into view */
  var io = !matchMedia('(prefers-reduced-motion: reduce)').matches && 'IntersectionObserver' in window && new IntersectionObserver(function (entries) {
    entries.forEach(function (e) { if (e.isIntersecting) { e.target.classList.add('is-in'); io.unobserve(e.target); } });
  }, { threshold: 0.12 });
  document.querySelectorAll('.rv').forEach(function (el) { if (io) io.observe(el); else el.classList.add('is-in'); });

  var sea = document.querySelector('.end > .sea'), lighthouse = document.getElementById('lighthouse');
  if (sea) whileVisible(sea, function (el) { return startSea(el); });
  if (lighthouse) whileVisible(lighthouse, function (el) { return startLighthouse(el); });
})();
