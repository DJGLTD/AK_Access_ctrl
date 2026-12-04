(() => {
  const controls = document.getElementById('controls');
  const message = document.getElementById('message');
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

  function setMessage(text, error = false) {
    message.textContent = text;
    message.classList.toggle('error', error);
  }

  function render(actions, initialLightsState = null) {
    controls.replaceChildren();
    let lightsState = ['on', 'off'].includes(initialLightsState) ? initialLightsState : null;

    function addActionButton(item, {isLights = false} = {}) {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = isLights ? 'lights-toggle' : '';
      button.setAttribute('aria-live', isLights ? 'polite' : 'off');
      const icon = document.createElement('span');
      icon.className = 'icon';
      icon.setAttribute('aria-hidden', 'true');
      const title = document.createElement('span');
      title.className = 'title';
      const detail = document.createElement('small');
      button.append(icon, title, detail);
      const updateLightsButton = () => {
        button.dataset.lightsState = lightsState || 'unknown';
        button.setAttribute('aria-pressed', lightsState === 'on' ? 'true' : 'false');
        icon.textContent = '☼';
        title.textContent = `Outside lights · ${lightsState === 'on' ? 'ON' : lightsState === 'off' ? 'OFF' : 'UNKNOWN'}`;
        detail.textContent = lightsState === 'on' ? 'Tap to turn off' : 'Tap to turn on';
        button.setAttribute('aria-label', lightsState === 'on'
          ? 'Outside lights are on. Tap to turn them off.'
          : lightsState === 'off'
            ? 'Outside lights are off. Tap to turn them on.'
            : 'Outside lights state unavailable. Tap to turn them on.');
      };
      if (isLights) updateLightsButton();
      else {
        const [label, description, glyph] = actionButtonLabels[item.id] || [item.label, 'Send this request', '›'];
        icon.textContent = glyph;
        title.textContent = label;
        detail.textContent = description;
      }
      button.addEventListener('click', async () => {
        button.disabled = true;
        const actionId = isLights
          ? (lightsState === 'on' ? 'external_lights_off' : 'external_lights_on')
          : item.id;
        setMessage(isLights
          ? `Turning outside lights ${actionId === 'external_lights_on' ? 'on' : 'off'}…`
          : 'Sending request…');
        try {
          const response = await fetch(actionUrl, {
            method: 'POST', credentials: 'same-origin',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({action: actionId})
          });
          const result = await response.json();
          if (!response.ok || !result.ok) throw new Error(result.error || 'Action failed');
          if (isLights && ['on', 'off'].includes(result.external_lights_state)) {
            lightsState = result.external_lights_state;
            updateLightsButton();
            setMessage(`Outside lights are now ${lightsState}.`);
          } else if (isLights) {
            setMessage('Light request completed, but Home Assistant did not report the new state.');
          } else {
            setMessage('Request completed.');
          }
        } catch (error) {
          setMessage(error.message || 'Action failed.', true);
        } finally {
          button.disabled = false;
        }
      });
      controls.append(button);
    }

    const available = Array.isArray(actions) ? actions : [];
    const hasLightsOn = available.some(item => item?.id === 'external_lights_on');
    const hasLightsOff = available.some(item => item?.id === 'external_lights_off');
    const hasLightsToggle = hasLightsOn && hasLightsOff;
    if (hasLightsToggle) addActionButton({id:'external_lights_on'}, {isLights:true});
    for (const item of available) {
      if (hasLightsToggle && ['external_lights_on', 'external_lights_off'].includes(item?.id)) continue;
      addActionButton(item);
    }
    setMessage(available.length ? 'Choose an action.' : 'No controls are enabled for this link.', !available.length);
  }

  async function start() {
    try {
      let response;
      const fragmentSecret = decodeURIComponent(location.hash.slice(1));
      let rememberedSecret = '';
      try { rememberedSecret = sessionStorage.getItem('akuvox_guest_link_secret') || ''; } catch (_) {}
      const secret = fragmentSecret || rememberedSecret;
      if (fragmentSecret) {
        try { sessionStorage.setItem('akuvox_guest_link_secret', fragmentSecret); } catch (_) {}
        history.replaceState(null, '', location.pathname + location.search);
      }
      if (secret) {
        response = await fetch(sessionUrl, {
          method: 'POST', credentials: 'same-origin',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({secret})
        });
      } else {
        response = await fetch(sessionUrl, {credentials: 'same-origin'});
      }
      const result = await response.json();
      if (!response.ok || !result.ok) {
        if (response.status === 401) {
          try { sessionStorage.removeItem('akuvox_guest_link_secret'); } catch (_) {}
        }
        throw new Error(result.error || 'This guest link is invalid or expired.');
      }
      if (secret) {
        try { sessionStorage.setItem('akuvox_guest_link_secret', secret); } catch (_) {}
      }
      render(result.actions, result.external_lights_state);
    } catch (error) {
      setMessage(error.message || 'Unable to load guest access.', true);
    }
  }
  start();
})();
