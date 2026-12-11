(() => {
  const controls = document.getElementById('controls');
  const message = document.getElementById('message');
  const messageText = document.getElementById('messageText');
  const accessDenied = document.getElementById('accessDenied');
  const devicePending = document.getElementById('devicePending');
  const pageTitle = document.getElementById('guestPageTitle');
  const greeting = document.getElementById('guestGreeting');
  const accessWindowStatus = document.getElementById('accessWindowStatus');
  const gateSafetyWarning = document.getElementById('gateSafetyWarning');
  const sessionUrl = '/api/akuvox_ac/guest/session';
  const actionUrl = '/api/akuvox_ac/guest/action';
  const actionButtonLabels = {
    gate_open: ['Open gate', 'Unlock the main gate', '↗'],
    gate_hold_open: ['Hold gate open', 'Keep the gate open', 'Ⅱ'],
    pedestrian_open: ['Pedestrian gate', 'Open the pedestrian entrance', '↗'],
    gate_close: ['Close gate', 'Close the main gate', '⌑'],
    external_lights_on: ['Outside lights', 'Turn the lights on', '☼'],
    external_lights_off: ['Outside lights', 'Turn the lights off', '☼'],
  };
  let gateState = null;
  let gateHoldOpenActive = false;
  let lightsState = null;
  let customToggleStates = {};
  let gateButton = null;
  let lightsButton = null;
  let busy = false;
  let messageTimer = null;
  let accessWindowTimer = null;
  let nextAccessAt = '';
  let renderedActionIds = '';
  const deviceStorageKey = 'akuvox_guest_device_key_v1';

  function browserDeviceProfile() {
    let id = '';
    try {
      id = localStorage.getItem(deviceStorageKey) || '';
      if (!/^[A-Za-z0-9_-]{32,128}$/.test(id)) {
        const bytes = new Uint8Array(32);
        crypto.getRandomValues(bytes);
        id = Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
        localStorage.setItem(deviceStorageKey, id);
      }
    } catch (_) {
      throw new Error('Browser storage is required for device approval. Please enable site storage and reload.');
    }
    return {
      device_id: id,
      device_metadata: {
        user_agent: navigator.userAgent || '',
        platform: navigator.userAgentData?.platform || navigator.platform || '',
        language: navigator.language || '',
      },
    };
  }

  function requestedLocation() {
    if (!navigator.geolocation) return Promise.resolve(null);
    return new Promise(resolve => navigator.geolocation.getCurrentPosition(
      position => resolve({
        latitude: position.coords.latitude,
        longitude: position.coords.longitude,
        accuracy: position.coords.accuracy,
      }),
      () => resolve(null),
      {enableHighAccuracy:false, timeout:5000, maximumAge:30000},
    ));
  }

  function setMessage(text, error = false) {
    window.clearTimeout(messageTimer);
    messageText.textContent = text;
    message.classList.toggle('error', error);
    message.hidden = false;
    messageTimer = window.setTimeout(() => { message.hidden = true; }, 5000);
  }

  function showAccessDenied(text = 'Access denied') {
    window.clearTimeout(messageTimer);
    if (accessWindowTimer) window.clearInterval(accessWindowTimer);
    accessWindowTimer = null;
    message.hidden = true;
    accessWindowStatus.hidden = true;
    if (devicePending) devicePending.hidden = true;
    applyGateSafetyWarning(false);
    controls.replaceChildren();
    controls.hidden = true;
    accessDenied.hidden = false;
    accessDenied.textContent = text;
  }

  function showDevicePending(text) {
    window.clearTimeout(messageTimer);
    message.hidden = true;
    accessDenied.hidden = true;
    accessWindowStatus.hidden = true;
    applyGateSafetyWarning(false);
    controls.replaceChildren();
    controls.hidden = true;
    if (devicePending) {
      devicePending.textContent = text;
      devicePending.hidden = false;
    } else showAccessDenied(text);
  }

  function updateAccessCountdown() {
    const next = Date.parse(nextAccessAt);
    if (!Number.isFinite(next)) {
      accessWindowStatus.textContent = 'Access is not currently available.';
      return;
    }
    const remaining = next - Date.now();
    if (remaining <= 0) {
      accessWindowStatus.textContent = 'Access should be available now. Checking permissions…';
      return;
    }
    const totalMinutes = Math.ceil(remaining / 60000);
    const hours = Math.floor(totalMinutes / 60);
    const minutes = totalMinutes % 60;
    const countdown = hours ? `${hours}h ${String(minutes).padStart(2, '0')}m` : `${minutes} minute${minutes === 1 ? '' : 's'}`;
    const localTime = new Date(next).toLocaleTimeString([], {hour: 'numeric', minute: '2-digit'});
    accessWindowStatus.textContent = `Access is not active yet. Access starts in ${countdown} (${localTime}).`;
  }

  function applySessionResult(result) {
    const accessWindow = result?.access_window;
    if (accessWindow?.active === false) {
      accessDenied.hidden = true;
      controls.replaceChildren();
      controls.hidden = true;
      gateButton = null;
      lightsButton = null;
      renderedActionIds = '';
      nextAccessAt = String(accessWindow.next_access_at || '');
      accessWindowStatus.hidden = false;
      applyGateSafetyWarning(false);
      updateAccessCountdown();
      if (!accessWindowTimer) accessWindowTimer = window.setInterval(updateAccessCountdown, 1000);
      return;
    }
    if (accessWindowTimer) window.clearInterval(accessWindowTimer);
    accessWindowTimer = null;
    accessWindowStatus.hidden = true;
    if (devicePending) devicePending.hidden = true;
    controls.hidden = false;
    accessDenied.hidden = true;
    applyStates(result);
    const actions = Array.isArray(result?.actions) ? result.actions : [];
    const actionIds = JSON.stringify({
      ids: actions.map(item => item?.id || '').sort(),
      holdOpen: result.gate_hold_open_active === true,
    });
    if (actionIds !== renderedActionIds) {
      renderedActionIds = actionIds;
      render(actions, result.external_lights_state, result.gate_state, result.custom_toggle_states, result.gate_hold_open_active === true);
    }
  }

  function actionConfirmation(actionId, customLabel = '') {
    const customMatch = /^custom_[a-z0-9_]+_(on|off)$/.exec(actionId);
    if (customMatch && customLabel) return `${customLabel} turned ${customMatch[1]}`;
    return ({
      gate_open: 'Gate opened',
      gate_close: 'Gate closed',
      gate_hold_open: 'Gate held open',
      pedestrian_open: 'Pedestrian gate opened',
      external_lights_on: 'Outside lights turned on',
      external_lights_off: 'Outside lights turned off',
    })[actionId] || 'Action completed';
  }

  function updateGreeting(userName) {
    const hour = new Date().getHours();
    const timeOfDay = hour >= 5 && hour < 12 ? 'morning' : hour >= 12 && hour < 17 ? 'afternoon' : 'evening';
    greeting.textContent = `Good ${timeOfDay}, ${userName || 'Guest'}`;
  }

  function updateGateButton() {
    if (!gateButton) return;
    const icon = gateButton.querySelector('.icon');
    const title = gateButton.querySelector('.title');
    const detail = gateButton.querySelector('small');
    gateButton.dataset.gateState = gateState || 'unknown';
    gateButton.disabled = busy || !['open', 'closed'].includes(gateState);
    gateButton.setAttribute('aria-live', 'polite');
    gateButton.setAttribute('aria-pressed', gateState === 'open' ? 'true' : 'false');
    icon.textContent = gateState === 'open' ? '⌑' : '↗';
    title.textContent = gateState === 'open' ? 'Close gate' : 'Open gate';
    detail.textContent = gateState === 'open'
      ? 'Gate is open · Tap to close'
      : gateState === 'closed'
        ? 'Gate is closed · Tap to open'
        : 'Gate state unavailable · Check settings';
    gateButton.setAttribute('aria-label', gateState === 'open'
      ? 'Gate is open. Tap to close the gate.'
      : gateState === 'closed'
        ? 'Gate is closed. Tap to open the gate.'
        : 'Gate state unavailable. Check the configured sensor.');
  }

  function updateLightsButton() {
    if (!lightsButton) return;
    const icon = lightsButton.querySelector('.icon');
    const title = lightsButton.querySelector('.title');
    const detail = lightsButton.querySelector('small');
    lightsButton.dataset.lightsState = lightsState || 'unknown';
    lightsButton.disabled = busy;
    lightsButton.setAttribute('aria-live', 'polite');
    lightsButton.setAttribute('aria-pressed', lightsState === 'on' ? 'true' : 'false');
    icon.textContent = '☼';
    title.textContent = `Outside lights · ${lightsState === 'on' ? 'ON' : lightsState === 'off' ? 'OFF' : 'UNKNOWN'}`;
    detail.textContent = lightsState === 'on' ? 'Tap to turn off' : 'Tap to turn on';
    lightsButton.setAttribute('aria-label', lightsState === 'on'
      ? 'Outside lights are on. Tap to turn them off.'
      : lightsState === 'off'
        ? 'Outside lights are off. Tap to turn them on.'
        : 'Outside lights state unavailable. Tap to turn them on.');
  }

  function updateCustomToggleButton(button, toggleId, label) {
    if (!button) return;
    const state = customToggleStates[toggleId];
    button.dataset.lightsState = ['on', 'off'].includes(state) ? state : 'unknown';
    button.disabled = busy;
    button.setAttribute('aria-pressed', state === 'on' ? 'true' : 'false');
    button.querySelector('.icon').textContent = '☼';
    button.querySelector('.title').textContent = `${label} · ${state === 'on' ? 'ON' : state === 'off' ? 'OFF' : 'UNKNOWN'}`;
    button.querySelector('small').textContent = state === 'on' ? 'Tap to turn off' : 'Tap to turn on';
    button.setAttribute('aria-label', state === 'on'
      ? `${label} are on. Tap to turn them off.`
      : state === 'off' ? `${label} are off. Tap to turn them on.` : `${label} state unavailable. Tap to turn it on.`);
  }

  function applyStates(result) {
    if (result && Object.prototype.hasOwnProperty.call(result, 'gate_hold_open_active')) {
      gateHoldOpenActive = result.gate_hold_open_active === true;
    }
    if (result && Object.prototype.hasOwnProperty.call(result, 'gate_state')) {
      gateState = ['open', 'closed'].includes(result.gate_state) ? result.gate_state : null;
    }
    if (['on', 'off'].includes(result?.external_lights_state)) lightsState = result.external_lights_state;
    if (result?.custom_toggle_states && typeof result.custom_toggle_states === 'object') {
      customToggleStates = {...customToggleStates, ...result.custom_toggle_states};
    }
    applyGateSafetyWarning(result?.gate_safety_blocked === true);
    updateGateButton();
    updateLightsButton();
    controls.querySelectorAll('[data-custom-toggle]').forEach(button => updateCustomToggleButton(button, button.dataset.customToggle, button.dataset.customLabel));
  }

  function applyGateSafetyWarning(blocked) {
    if (gateSafetyWarning) gateSafetyWarning.hidden = !blocked;
  }

  async function refreshStates() {
    try {
      const response = await fetch(sessionUrl, {credentials:'same-origin', cache:'no-store'});
      const result = await response.json();
      if (response.status === 401 || response.status === 403) { showAccessDenied(); return; }
      if (response.ok && result.ok) applySessionResult(result);
    } catch (_) {}
  }

  function addActionButton(item, {isLights = false, isGate = false, isHoldClose = false, customToggleId = '', customToggleLabel = ''} = {}) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = isLights || customToggleId ? 'lights-toggle' : isGate || isHoldClose ? 'gate-toggle' : '';
    if (customToggleId) {
      button.dataset.customToggle = customToggleId;
      button.dataset.customLabel = customToggleLabel;
    }
    const icon = document.createElement('span');
    icon.className = 'icon';
    icon.setAttribute('aria-hidden', 'true');
    const title = document.createElement('span');
    title.className = 'title';
    const detail = document.createElement('small');
    button.append(icon, title, detail);
    if (isLights) {
      lightsButton = button;
      updateLightsButton();
    } else if (customToggleId) {
      updateCustomToggleButton(button, customToggleId, customToggleLabel);
    } else if (isGate) {
      gateButton = button;
      updateGateButton();
    } else if (isHoldClose) {
      icon.textContent = '⌑';
      title.textContent = 'Close gate';
      detail.textContent = 'Gate is held open · Tap to close';
    } else {
      const [label, description, glyph] = actionButtonLabels[item.id] || [item.label, 'Send this request', '›'];
      icon.textContent = glyph;
      title.textContent = label;
      detail.textContent = description;
    }

    button.addEventListener('click', async () => {
      if (busy || (isGate && !['open', 'closed'].includes(gateState))) return;
      busy = true;
      updateGateButton();
      updateLightsButton();
      controls.querySelectorAll('[data-custom-toggle]').forEach(toggleButton => updateCustomToggleButton(toggleButton, toggleButton.dataset.customToggle, toggleButton.dataset.customLabel));
      const actionId = isLights
        ? (lightsState === 'on' ? 'external_lights_off' : 'external_lights_on')
        : customToggleId
          ? (customToggleStates[customToggleId] === 'on' ? `custom_${customToggleId}_off` : `custom_${customToggleId}_on`)
        : isHoldClose
          ? 'gate_close'
        : isGate
          ? (gateState === 'open' ? 'gate_close' : 'gate_open')
          : item.id;
      try {
        const location = await requestedLocation();
        const response = await fetch(actionUrl, {
          method:'POST', credentials:'same-origin', cache:'no-store',
          headers:{'Content-Type':'application/json'},
          body:JSON.stringify({action:actionId, location})
        });
        const result = await response.json();
        if (response.status === 401 || response.status === 403) { showAccessDenied(); return; }
        if (!response.ok || !result.ok) throw new Error(result.error || 'Action failed');
        applyStates(result);
        setMessage(actionConfirmation(actionId, customToggleLabel));
        if (!isLights) window.setTimeout(refreshStates, 700);
      } catch (error) {
        setMessage(error.message === 'guest session expired' ? 'Access denied' : error.message || 'Action failed.', true);
      } finally {
        busy = false;
        updateGateButton();
        updateLightsButton();
        controls.querySelectorAll('[data-custom-toggle]').forEach(toggleButton => updateCustomToggleButton(toggleButton, toggleButton.dataset.customToggle, toggleButton.dataset.customLabel));
      }
    });
    controls.append(button);
  }

  function render(actions, initialLightsState = null, initialGateState = null, initialCustomToggleStates = {}, initialGateHoldOpenActive = false) {
    controls.replaceChildren();
    controls.hidden = false;
    gateState = ['open', 'closed'].includes(initialGateState) ? initialGateState : null;
    gateHoldOpenActive = initialGateHoldOpenActive === true;
    lightsState = ['on', 'off'].includes(initialLightsState) ? initialLightsState : null;
    gateButton = null;
    lightsButton = null;
    const available = Array.isArray(actions) ? actions : [];
    const actionIds = new Set(available.map(item => item?.id));
    customToggleStates = initialCustomToggleStates && typeof initialCustomToggleStates === 'object' ? initialCustomToggleStates : {};
    const hasLightsToggle = actionIds.has('external_lights_on') && actionIds.has('external_lights_off');
    const hasGateToggle = actionIds.has('gate_open') && actionIds.has('gate_close') && !gateHoldOpenActive;
    const hasHoldClose = gateHoldOpenActive && actionIds.has('gate_hold_open') && actionIds.has('gate_close');
    if (hasLightsToggle) addActionButton({id:'external_lights_on'}, {isLights:true});
    if (hasGateToggle) addActionButton({id:'gate_toggle'}, {isGate:true});
    if (hasHoldClose) addActionButton({id:'gate_close'}, {isHoldClose:true});
    const customIds = new Set(available.map(item => item?.toggle_id).filter(Boolean));
    for (const toggleId of customIds) {
      const onItem = available.find(item => item?.id === `custom_${toggleId}_on`);
      const offItem = available.find(item => item?.id === `custom_${toggleId}_off`);
      if (onItem && offItem) addActionButton(onItem, {customToggleId:toggleId, customToggleLabel:onItem.toggle_label || onItem.label});
    }
    for (const item of available) {
      if (hasLightsToggle && ['external_lights_on', 'external_lights_off'].includes(item?.id)) continue;
      if (hasHoldClose && ['gate_open', 'gate_close', 'gate_hold_open'].includes(item?.id)) continue;
      if (hasGateToggle && ['gate_open', 'gate_close'].includes(item?.id)) continue;
      if (item?.toggle_id) continue;
      if (item?.id === 'gate_close' && (hasGateToggle || hasHoldClose)) continue;
      addActionButton(item);
    }
    updateGateButton();
    updateLightsButton();
    if (!available.length) showAccessDenied();
  }

  async function start() {
    try {
      let response;
      const fragment = location.hash.slice(1);
      let rememberedFragment = '';
      try { rememberedFragment = sessionStorage.getItem('akuvox_guest_link_secret') || ''; } catch (_) {}
      const credential = fragment || rememberedFragment;
      const separator = credential.indexOf('.');
      const userHash = separator > 0 ? credential.slice(0, separator) : '';
      const secret = separator > 0 ? credential.slice(separator + 1) : credential;
      if (fragment) {
        try { sessionStorage.setItem('akuvox_guest_link_secret', fragment); } catch (_) {}
      }
      if (credential) {
        const deviceProfile = browserDeviceProfile();
        response = await fetch(sessionUrl, {
          method:'POST', credentials:'same-origin', cache:'no-store',
          headers:{'Content-Type':'application/json'},
          body:JSON.stringify(userHash
            ? {user_hash:userHash, secret, ...deviceProfile}
            : {secret, ...deviceProfile})
        });
      } else {
        response = await fetch(`${sessionUrl}?page_view=1`, {credentials:'same-origin', cache:'no-store'});
      }
      const result = await response.json();
      if (response.status === 202 && result.device_status === 'pending') {
        showDevicePending(result.error || 'This browser is waiting for an administrator to approve it.');
        return;
      }
      if (!response.ok || !result.ok) {
        if (response.status === 401 || response.status === 403) {
          if (response.status === 401 && result.error !== 'guest session expired') {
            try { sessionStorage.removeItem('akuvox_guest_link_secret'); } catch (_) {}
          }
          showAccessDenied(result.error === 'guest link is at its three-device limit'
            ? 'This guest link has reached its three-device limit. Ask an administrator to remove an old device.'
            : 'Access denied');
          return;
        }
        throw new Error(result.error || 'Access denied');
      }
      if (credential) {
        try { sessionStorage.setItem('akuvox_guest_link_secret', credential); } catch (_) {}
      }
      const heading = String(result.page_title || 'Guest access');
      pageTitle.textContent = heading;
      document.title = heading;
      updateGreeting(result.user_name);
      window.setInterval(() => updateGreeting(result.user_name), 60000);
      applySessionResult(result);
      window.setInterval(refreshStates, 3000);
    } catch (error) {
      if (error.message === 'guest session expired' || error.message === 'invalid guest link' || error.message === 'guest link revoked') {
        showAccessDenied();
      } else {
        setMessage(error.message || 'Access denied', true);
      }
    }
  }
  document.getElementById('messageClose')?.addEventListener('click', () => {
    window.clearTimeout(messageTimer);
    message.hidden = true;
  });
  start();
})();
