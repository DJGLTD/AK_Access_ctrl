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
      const secret = decodeURIComponent(location.hash.slice(1));
      if (secret) {
        history.replaceState(null, '', location.pathname + location.search);
        response = await fetch(sessionUrl, {
          method: 'POST', credentials: 'same-origin',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({secret})
        });
      } else {
        response = await fetch(sessionUrl, {credentials: 'same-origin'});
      }
      const result = await response.json();
      if (!response.ok || !result.ok) throw new Error(result.error || 'This guest link is invalid or expired.');
      render(result.actions);
    } catch (error) {
      setMessage(error.message || 'Unable to load guest access.', true);
    }
  }
  start();
})();
