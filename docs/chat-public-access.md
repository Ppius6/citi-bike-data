# Public access to the chat UI

The chat UI runs in Docker on the host machine and is published at
`https://chat.piusmutuma.com` through a Cloudflare named tunnel. It is currently
public, with no login: anyone with the link can ask questions. Rate limits and the
DeepSeek balance cap the cost (see Cost protection). To restrict it later, add the
Cloudflare Access policy in step 4.

```
Browser ──HTTPS──> Cloudflare ──tunnel──> cloudflared ──> web:80 ──/api──> agent-api:8000
```

No router ports are opened. On the host, `web` (3000) and `agent-api` (8000) listen
on `127.0.0.1` only, so the tunnel is the only route from outside.

## One-time setup in Cloudflare

1. **Create the tunnel.** In the Cloudflare dashboard, open Zero Trust, then
   Networks, then Tunnels. Choose Create a tunnel, pick Cloudflared, and name it
   `citibike-chat`. On the install step, copy the token (the long string after
   `--token`). Don't run the install command; Docker runs cloudflared.
2. **Store the token.** Add it to `.env` (never commit it):
   ```
   CLOUDFLARE_TUNNEL_TOKEN=<token>
   ```
3. **Route the hostname.** In the tunnel's Public Hostname tab, add:
   subdomain `chat`, domain `piusmutuma.com`, service type `HTTP`, URL `web:80`.
   Cloudflare creates the DNS record.
4. **Optional: require a login with Access.** Skip this while the chat is public.
   To restrict it later, open Zero Trust,
   then Access, then Applications. Add a Self-hosted application for
   `chat.piusmutuma.com`, with a policy whose action is Allow and whose Include
   rule lists the people who may use the chat (Emails, or Emails ending in
   `@yourcompany.com`). One-time PIN login works with no extra setup; add Microsoft
   Entra ID as a login method if report viewers use work accounts. A 24-hour
   session duration is a reasonable default.

## Running it

```
docker compose --profile tunnel up -d --build
```

`clickhouse`, `agent-api`, `web` and `cloudflared` restart on their own after a
reboot once Docker Desktop starts. The chat is only reachable while the host is
awake and online; in macOS settings, prevent automatic sleep when the display is
off if the link must stay up.

Check the tunnel with `docker logs citibike-cloudflared`; a healthy tunnel logs
"Registered tunnel connection" four times.

## Cost protection

The chat is public, so anyone can spend model credit. Three limits apply:

- nginx limits `/api/chat` to 6 requests a minute per visitor, with a burst of 4,
  keyed on Cloudflare's `CF-Connecting-IP`. Visitors over the limit see a
  "please wait a minute" message.
- nginx also caps the whole site at 30 chat requests a minute, with a burst of 10,
  because visitors can rotate addresses.
- DeepSeek is prepaid: the account balance is the hard ceiling on spend. Keep it
  small while the chat is public.

Public visitors can also confirm answers with "Was this right?", which saves them
as examples for later questions. The agent treats examples as untrusted data, but
to stop public input reaching saved examples, set `AI_MEMORY_PASSWORD=` empty in
`.env` for `agent-api`, which turns memory off.

## Linking from Power BI

A link with `?q=` opens the chat with that question filled in. It is never sent
automatically: the viewer reviews it and presses Send.

For a fixed link, add a button with Action type Web URL and the address
`https://chat.piusmutuma.com`.

For a link that follows the report's filters, create a measure and use it as the
button's Web URL (select the fx button next to the URL field). Replace the table and
column names with the model's own:

```dax
Chat link =
VAR Station = SELECTEDVALUE ( 'Station'[Station Name] )
VAR MonthLabel = SELECTEDVALUE ( 'Date'[Month Year] )
VAR Question =
    IF (
        ISBLANK ( Station ),
        "How did ridership look in " & COALESCE ( MonthLabel, "the latest month" ) & "?",
        "How busy was " & Station & " in " & COALESCE ( MonthLabel, "the latest month" ) & "?"
    )
VAR Encoded =
    SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE ( SUBSTITUTE (
        Question, "%", "%25" ), " ", "%20" ), "&", "%26" ), "#", "%23" ), "?", "%3F" ), "+", "%2B" )
RETURN
    "https://chat.piusmutuma.com/?q=" & Encoded
```

`%` must be replaced first, so that the later replacements are not encoded twice.

## Limits of this setup

- The link works only while the host machine runs Docker. For a report people
  depend on, move the same containers to a small cloud VM and point the tunnel
  there; the address does not change.
- If Access is added later: when a session expires, chat requests fail until the
  page is reloaded and the viewer signs in again.
- The pipeline services (Prefect, MinIO, Postgres, ClickHouse) still publish
  their ports on all network interfaces of the host. The tunnel does not expose
  them, but anyone on the same local network can reach them.
