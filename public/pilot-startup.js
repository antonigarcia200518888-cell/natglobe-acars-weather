/* A short trip to another tab must not restart the login animation. */
(() => {
  const key = 'nga-pilot-login-seen';
  const grace = 3600000;
  let away = null, timer;
  function remember(at) {
    try { sessionStorage.setItem(key, String(at)); } catch {}
  }
  function show() {
    clearTimeout(timer);
    remember(Date.now());
    document.documentElement.classList.add('nga-startup');
    timer = setTimeout(() => {
      document.documentElement.classList.remove('nga-startup');
      if (!document.hidden) document.querySelector('#passkeyLogin')?.focus({ preventScroll: true });
    }, 5000);
  }
  function leave() {
    if (away !== null || window.NGAPilotAuthInProgress) return;
    away = Date.now();
    remember(away);
  }
  function resume() {
    if (document.hidden || away === null) return;
    const elapsed = Date.now() - away;
    away = null;
    if (elapsed >= grace) show();
  }
  let last;
  try { last = Number(sessionStorage.getItem(key)); } catch {}
  if (!last || Date.now() - last >= grace) show();
  document.addEventListener('visibilitychange', () => document.hidden ? leave() : resume());
  window.addEventListener('pagehide', leave);
  window.addEventListener('pageshow', resume);
})();
