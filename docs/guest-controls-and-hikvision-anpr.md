# Guest controls and Hikvision ANPR

## Third-party controls

Administrators configure each action in **Global Settings → Third-party Guest Controls**. A control is available only after its target and Akuvox device are configured. Home Assistant targets are limited to a fixed service allowlist and a single selected entity; Akuvox relay controls are limited to relay 1 or 2.

Select a user, grant the actions they need, then create a link. The link secret is shown once in the URL fragment. Copy it to the intended recipient; do not put it in a ticket or shared log. The recipient page exchanges it for a 30-minute, HTTP-only, secure, same-site cookie. Links can be rotated or revoked, and permission changes immediately invalidate active sessions. Guest pages and actions require HTTPS.

Successful controls are added to access history with the user’s name and passed through the same coordinator event/alert path as dashboard gate actions. Dashboard controls are shown only to administrators and linked users with an active profile and an explicit grant.

## Hikvision ANPR cameras

In Global Settings, choose **ANPR** in the device type selector. Hikvision is currently the supported manufacturer. Add the camera/NVR name, source IP, target Akuvox device, and select whether a front plate or rear plate indicates arrival. Intercoms and keypads continue to use Home Assistant's integration setup.

The integration receives Hikvision ISAPI HTTP-host notifications at the per-camera endpoint generated in Global Settings. The receiver accepts XML and JSON `EventNotificationAlert` payloads, including `ANPR` events and multipart requests that include image data. It reads the plate and Hikvision direction metadata (`vehicleHead`, `picRecogMode`, and entrance direction), normalizes spaces and punctuation, and matches it to an Akuvox user. Arrival events check the user's active dates, schedule, pause state, credential setting, and device group before triggering the target Akuvox relay. Departure events are added to access history as “<user> left” and do not activate the entrance relay. Repeated identical notifications are suppressed briefly.

Configured ANPR cameras appear in Device Overview with a Hikvision camera illustration and their latest event time. A camera shows **Online** for 15 minutes after a valid notification, then returns to **Awaiting Event** because HTTP-host cameras do not provide a heartbeat to verify connectivity. The plate-side mapping can be changed from the camera list.

For each camera:

1. Add the user’s plate to their Akuvox profile and ensure the profile is active for the intended dates.
2. Choose **ANPR** in the device type selector, set the Hikvision manufacturer, select the target Akuvox device, enter the camera/NVR source IP when using HTTP, and choose the front/rear arrival mapping.
3. Copy the generated endpoint, username, and password. They are displayed once; rotate the camera endpoint if the password is lost.
4. In the camera/NVR HTTP-host notification settings, set the generated endpoint, choose XML or JSON, subscribe to the `ANPR` event, and choose **MD5 digest** authentication with the generated credentials.
5. If HTTP is used, configure the camera IP allowlist in the integration. HTTPS may be used instead when the camera can validate the Home Assistant certificate.

The endpoint rejects oversized bodies, non-ANPR events, inactive event states, invalid credentials, and requests from a different configured camera IP. Camera support depends on the specific model and firmware exposing ANPR and HTTP-host notifications; the integration does not configure the camera itself. Hikvision’s ISAPI documentation describes HTTP-host notifications, XML/JSON payload formats, optional ANPR fields, and `MD5digest` authentication. See the [Hikvision ISAPI HTTP-host notification guide](https://enpinfo.hikvision.com/unzip/20210507165058_24612_doc/pdf.pdf#page=64) and [EventNotificationAlert schema](https://open.hikvision.com/hardware/v2/XML%E6%96%87%E4%BB%B6/XML_EventNotificationAlert.html).
