# Guest controls and Hikvision ANPR

## Third-party controls

Administrators configure each action in **Global Settings → Third-party Guest Controls**. A control is available only after its target and Akuvox device are configured. Home Assistant targets are limited to a fixed service allowlist and a single selected entity; Akuvox relay controls are limited to relay 1 or 2.

Select a user, grant the actions they need, then create a link. The link secret is shown once in the URL fragment. Copy it to the intended recipient; do not put it in a ticket or shared log. The recipient page exchanges it for a 30-minute, HTTP-only, secure, same-site cookie. Links can be rotated or revoked, and permission changes immediately invalidate active sessions. Guest pages and actions require HTTPS.

Successful controls are added to access history with the user’s name and passed through the same coordinator event/alert path as dashboard gate actions. Dashboard controls are shown only to administrators and linked users with an active profile and an explicit grant.

## Hikvision ANPR cameras

The integration receives Hikvision ISAPI HTTP-host notifications at the per-camera endpoint generated in Global Settings. The receiver accepts XML and JSON `EventNotificationAlert` payloads, including `ANPR` events and multipart requests that include image data. It reads the plate value, normalizes spaces and punctuation, matches it to an active Akuvox user, checks the user’s active dates, and triggers the selected Akuvox device’s configured door relay. Repeated identical notifications are suppressed briefly.

For each camera:

1. Add the user’s plate to their Akuvox profile and ensure the profile is active for the intended dates.
2. Create a camera endpoint in Global Settings, select the target Akuvox device, and enter the camera’s source IP when using HTTP.
3. Copy the generated endpoint, username, and password. They are displayed once; rotate the camera endpoint if the password is lost.
4. In the camera/NVR HTTP-host notification settings, set the generated endpoint, choose XML or JSON, subscribe to the `ANPR` event, and choose **MD5 digest** authentication with the generated credentials.
5. If HTTP is used, configure the camera IP allowlist in the integration. HTTPS may be used instead when the camera can validate the Home Assistant certificate.

The endpoint rejects oversized bodies, non-ANPR events, inactive event states, invalid credentials, and requests from a different configured camera IP. Camera support depends on the specific model and firmware exposing ANPR and HTTP-host notifications; the integration does not configure the camera itself. Hikvision’s ISAPI documentation describes HTTP-host notifications, XML/JSON payload formats, optional ANPR fields, and `MD5digest` authentication. See the [Hikvision ISAPI HTTP-host notification guide](https://enpinfo.hikvision.com/unzip/20210507165058_24612_doc/pdf.pdf#page=64) and [EventNotificationAlert schema](https://open.hikvision.com/hardware/v2/XML%E6%96%87%E4%BB%B6/XML_EventNotificationAlert.html).
