/* Hide the workspace immediately; require a fresh login after one hour away.
   The editor is kept in memory; no flight record is changed by locking.
   Offline unlock is deliberately not simulated. WebAuthn needs a server challenge. */
(() => {
  if (window.top !== window) return; // Embedded planners inherit their EFB host's lock.
  const root = document.documentElement;
  const grace = 60 * 60 * 1000;
  const resumeKey = 'nga-pilot-resume-v1';
  let away = null, expires = 0, checking = false, splashDue = false;
  function remember(at) {
    try {
      if (at && expires > at) localStorage.setItem(resumeKey, JSON.stringify({ at, expires }));
      else localStorage.removeItem(resumeKey);
    } catch { /* Storage restrictions: only the live document can resume. */ }
  }
  function recent(at) { return at > 0 && Date.now() >= at && Date.now() - at < grace; }
  root.classList.add('nga-session-pending');
  let resolveReady, dialog, status, unlock, form, previousFocus, previousProfile;
  let locked = true, authenticating = false, generation = 0, timer, cleared = false, clearing;
  let ready = new Promise(resolve => { resolveReady = resolve; });
  window.NGAPilotLock = {
    get locked() { return locked || away !== null; }, get ready() { return ready; },
    lock: () => lock(), forget() { expires = 0; remember(null); }
  };
  const json = async (url, options = {}) => {
    const response = await fetch(url, { cache: 'no-store', ...options, signal: AbortSignal.timeout(15000) });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw Error(data.error || 'Unable to reach Pilot Ops. Reconnect and try again.');
    return data;
  };
  function protect() {
    root.classList.add('nga-session-pending');
    if (dialog && !dialog.open && !document.hidden) dialog.showModal();
    if (dialog) dialog.dataset.phase = splashDue ? 'splash' : 'unlock';
  }
  function lock(withSplash = false) {
    if (authenticating) return; // The OS authentication sheet is not an app departure.
    checking = false;
    splashDue = withSplash;
    away = null; expires = 0; remember(null);
    if (!locked) {
      previousFocus = document.activeElement;
      ready = new Promise(resolve => { resolveReady = resolve; });
      cleared = false; clearing = null;
    }
    locked = true; generation++;
    clearTimeout(timer); protect();
    if (!document.hidden && dialog) present();
  }
  async function present() {
    const current = ++generation;
    protect();
    unlock.disabled = true;
    dialog.querySelector('[data-retry]').hidden = true;
    form.querySelector('button').disabled = true;
    status.textContent = 'Secure unlock required. Your open flight remains in place.';
    clearTimeout(timer);
    if (splashDue) timer = setTimeout(() => {
      if (current !== generation) return;
      dialog.dataset.phase = 'unlock';
      if (!document.hidden) unlock.focus({ preventScroll: true });
    }, 5000);
    splashDue = false;
    try {
      // Rapid visibility changes must not send a late logout after a new login.
      if (!clearing) clearing = (async () => {
        if (!previousProfile) {
          const session = await json('/api/pilot-session').catch(() => null);
          previousProfile = session?.session || null;
        }
        await json('/api/pilot-logout', { method: 'POST' });
      })().catch(error => { clearing = null; throw error; });
      await clearing;
      if (current !== generation) return;
      cleared = true;
      unlock.disabled = !window.PublicKeyCredential;
      form.querySelector('button').disabled = false;
    } catch {
      if (current !== generation) return;
      status.textContent = 'Connection required to verify your identity. Reconnect, then tap Retry connection.';
      dialog.querySelector('[data-retry]').hidden = false;
    }
  }
  async function authenticate(action) {
    if (authenticating || !cleared || document.hidden) return;
    authenticating = true; unlock.disabled = true; form.querySelector('button').disabled = true;
    const current = generation;
    status.textContent = 'Confirm with Face ID, Touch ID, device PIN, or your pilot access code.';
    try {
      const result = await action();
      const { session } = await json('/api/pilot-session');
      if (current !== generation || document.hidden) {
        status.textContent = 'Return to Pilot Ops and unlock again.'; return;
      }
      if (previousProfile && (result.role !== previousProfile.role || result.name !== previousProfile.name)) {
        status.textContent = 'Use the same pilot profile to resume this workspace.';
        await json('/api/pilot-logout', { method: 'POST' }); return;
      }
      if (!session || session.role !== result.role || session.name !== result.name) throw Error('Pilot session changed. Sign in again.');
      previousProfile = session;
      expires = session.exp * 1000;
      remember(Date.now());
      locked = false;
      root.classList.remove('nga-session-pending'); dialog.close();
      form.reset(); resolveReady();
      previousFocus?.focus({ preventScroll: true });
      window.dispatchEvent(new CustomEvent('nga-pilot-unlocked'));
    } catch (error) {
      status.textContent = error.name === 'NotAllowedError' || error.name === 'AbortError'
        ? 'Unlock cancelled. Tap Face ID / Touch ID to try again, or use your pilot code.'
        : error.message || 'Unlock failed. Your workspace remains locked.';
      dialog.querySelector('[data-retry]').hidden = false;
    } finally {
      authenticating = false; unlock.disabled = !window.PublicKeyCredential;
      form.querySelector('button').disabled = false;
      if (document.hidden) lock();
    }
  }
  function mount() {
    dialog = document.createElement('dialog'); dialog.className = 'pilot-session-lock';
    dialog.setAttribute('aria-labelledby', 'pilotUnlockTitle');
    dialog.innerHTML = `<div class="pilot-lock-splash"><img src="/pilot-natglobe-logo.png" width="1414" height="517" alt="NatGlobe Aviation"></div>
      <section class="pilot-lock-panel"><img src="/pilot-natglobe-logo.png" width="1414" height="517" alt="NatGlobe Aviation">
      <h1 id="pilotUnlockTitle">Unlock Pilot Ops</h1><p>Your flight and unsaved work are kept in place.</p>
      <button type="button" data-unlock>Use Face ID / Touch ID</button>
      <p class="pilot-lock-note">Your device may offer its PIN. Set up a passkey in Profile after signing in with your pilot code.</p>
      <details><summary>Use pilot access code</summary><form><label>Pilot access code<input type="password" autocomplete="current-password" required></label><button type="submit">Unlock with code</button></form></details>
      <p role="status" aria-live="polite" data-status></p><button type="button" data-retry>Retry connection</button>
      <a style="color:#b4d9ff" href="/pilot-fieldbook.html">Open encrypted offline logbook</a>
      </section>`;
    document.body.append(dialog);
    status = dialog.querySelector('[data-status]'); unlock = dialog.querySelector('[data-unlock]'); form = dialog.querySelector('form');
    dialog.addEventListener('cancel', event => event.preventDefault());
    dialog.querySelector('[data-retry]').onclick = () => { if (!authenticating) present(); };
    form.onsubmit = event => {
      event.preventDefault();
      authenticate(() => json('/api/pilot-login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ code: form.querySelector('input').value }) }));
    };
    unlock.onclick = () => authenticate(async () => {
      if (!window.SimpleWebAuthnBrowser?.startAuthentication) throw Error('Passkeys unavailable. Use your pilot access code.');
      const options = await json('/api/pilot-passkeys/authentication/options', { method: 'POST' });
      const credential = await window.SimpleWebAuthnBrowser.startAuthentication({ optionsJSON: options.options });
      return json('/api/pilot-passkeys/authentication/verify', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ transactionId: options.transactionId, credential }) });
    });
    let handoff = 0;
    try { handoff = Number(sessionStorage.getItem('nga-pilot-login-handoff')); sessionStorage.removeItem('nga-pilot-login-handoff'); } catch {}
    // One-use UI handoff avoids asking twice immediately after the login page.
    // Both this page and the check still require the server-signed HttpOnly cookie.
    let saved;
    try { saved = JSON.parse(localStorage.getItem(resumeKey)); } catch {}
    const fresh = recent(handoff);
    if (fresh || (recent(saved?.at) && saved.expires > Date.now())) {
      checking = true;
      const current = generation;
      json('/api/pilot-session').then(data => {
        if (current !== generation) return;
        checking = false;
        if (!data.session || !(data.session.exp * 1000 > Date.now()) ||
          (!fresh && (data.session.exp * 1000 !== saved.expires || !recent(saved.at)))) return lock();
        expires = data.session.exp * 1000;
        if (document.hidden) away ??= Date.now();
        remember(away ?? Date.now());
        previousProfile = data.session; locked = false;
        if (away === null) root.classList.remove('nga-session-pending');
        resolveReady();
      }).catch(() => { if (current === generation) lock(); });
    } else lock(true);
  }
  function leave() {
    if (authenticating || away !== null) return;
    away = Date.now();
    if (locked) return;
    remember(away);
    root.classList.add('nga-session-pending');
  }
  function resume() {
    if (authenticating || document.hidden) return;
    if (locked) {
      const elapsed = away !== null && !recent(away);
      away = null;
      if (elapsed) return lock(true);
      if (!checking && dialog && (splashDue || !dialog.open)) present();
      return;
    }
    if (away === null) return;
    // iOS freezes timers. Measure elapsed wall time, including BFCache sleeps.
    if (!recent(away)) return lock(true);
    if (!(expires > Date.now())) return lock();
    away = null;
    root.classList.remove('nga-session-pending');
  }
  document.addEventListener('visibilitychange', () => document.hidden ? leave() : resume());
  window.addEventListener('pagehide', leave);
  window.addEventListener('pageshow', event => { if (event.persisted) resume(); });
  window.addEventListener('storage', event => {
    if (event.key !== resumeKey || locked) return;
    let active;
    try { active = JSON.parse(event.newValue); } catch {}
    if (active?.expires !== expires) lock();
  });
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', mount, { once: true }); else mount();
})();
