(() => {
  const controls = document.getElementById('controls');
  const message = document.getElementById('message');
  const sessionUrl = '/api/akuvox_ac/guest/session';
  const actionUrl = '/api/akuvox_ac/guest/action';

  function setMessage(text, error = false) {
    message.textContent = text;
    message.classList.toggle('error', error);
  }

  function render(actions) {
    controls.replaceChildren();
    for (const item of actions || []) {
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = item.label;
      button.addEventListener('click', async () => {
        button.disabled = true;
        setMessage('Sending request…');
        try {
          const response = await fetch(actionUrl, {
            method: 'POST', credentials: 'same-origin',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({action: item.id})
          });
          const result = await response.json();
          if (!response.ok || !result.ok) throw new Error(result.error || 'Action failed');
          setMessage('Request completed.');
        } catch (error) {
          setMessage(error.message || 'Action failed.', true);
        } finally {
          button.disabled = false;
        }
      });
      controls.append(button);
    }
    setMessage(actions?.length ? 'Choose an action.' : 'No controls are enabled for this link.', !actions?.length);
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
      render(result.actions);
    } catch (error) {
      setMessage(error.message || 'Unable to load guest access.', true);
    }
  }
  start();
})();
