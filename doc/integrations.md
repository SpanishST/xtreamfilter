# Notifications and Integrations

Everything here is set in **Settings → Integrations**. The endpoints are listed in the [API reference](api-reference.md#integration-apis).

![The Integrations page](images/integrations.webp)

## Telegram

Telegram can announce new titles in your automatic categories, what monitoring finds, and finished downloads.

### Alerts

1. Create a bot with [@BotFather](https://t.me/BotFather), and enter its token.
2. Enter the chat ID to write to. [@userinfobot](https://t.me/userinfobot) tells you yours; a group or channel works too.
3. Turn on **Send alerts**, send a test, and save.
4. Choose what to be told about: **Tell me on Telegram** in an automatic category, the action of each monitored series or movie, and **Telegram messages** in **Download settings**.

When Telegram cannot be reached or asks to slow down, alerts wait and are sent again, for up to a day. An alert that Telegram refuses, or that is still waiting when XtreamFilter stops, is noted in the **Logs** page.

### Interactive Telegram Bot

Beyond one-way notifications, XtreamFilter can run an interactive bot that answers commands and inline buttons directly in Telegram. It uses long polling, so no public URL or webhook is required.

Turn on **Answer commands** (`interactive_enabled`). It uses the same bot as the alerts. Only the chats you list can use it:

- **Who can use it** (`allowed_chat_ids`): the chats that get answers.
- **Who can also refresh the catalogue** (`admin_chat_ids`): the administrators. The chat that receives the alerts always is one.
- Anyone else is shown their own chat ID, which you can then add to the list.

Commands:

| Command | Description |
| --- | --- |
| `/start`, `/help` | Welcome message and command overview |
| `/search <query> [all\|vod\|series\|live] [--filtered]` | Search the catalogue (default: all types). `--filtered` (or `--sf`) applies the configured source filter rules, like **Apply source filters** in Browse. The flag accepts any dash style (e.g. an autocorrected em dash "—filtered"). A plain text message also searches |
| `/categories [live\|vod\|series\|custom]` (alias `/cat`) | Browse the catalogue: provider groups per content type, or custom categories (which follow their own **Apply source filters** setting). Groups and categories are browsable with paginated inline buttons, and every item gets ➕/📡 buttons |
| `/downloads` (alias `/dl`) | Download queue status with start/pause/resume/cancel, per-item retry/remove buttons, pagination for large carts, and "Clear finished"/"Clear all" actions (with confirmation, same semantics as the web cart) |
| `/monitors` | List series/movie monitors with remove buttons |
| `/status` | Cache, download, and monitor overview |
| `/refresh` | Trigger a catalogue cache refresh (administrators only) |

Search results show inline buttons: ➕ adds a title to the download cart (series adds all episodes), 📡 creates a series monitor (new episodes only). Buttons expire after about one hour; run the command again to refresh them.

Notes:

- Only one bot instance may poll a given token. If another process (or another XtreamFilter instance) uses the same bot, Telegram reports a `getUpdates` conflict and it is logged.
- If you want free-text search (instead of only `/search`), disable BotFather's privacy mode via `/setprivacy`. Commands work either way.
- Configuration changes (allowlist, enable/disable) are applied without restarting the app; the bot is reloaded automatically.
- The bot status is visible in the settings page and via `GET /api/config/telegram/bot/status`.

## Jellyfin

Jellyfin can scan its whole library after each file, or once when the queue is finished, so that new files show up without waiting for its own scan. Enter the address of the server, such as `http://jellyfin:8096`, and an API key created in the Jellyfin dashboard.

## TMDB

[TMDB](https://www.themoviedb.org) can describe your movies and series in the language of the page, with the photos and parts of the cast. This is optional: without it, Browse shows [the details your sources send](catalog.md#details-of-a-title).

1. Create a free account on themoviedb.org, then an API key in its [settings](https://www.themoviedb.org/settings/api).
2. Paste the key, or the read access token, in the **TMDB** tab. **Test connection** tells whether it works.

The server then sends TMDB the TMDB ID of each title you open, and your browser loads the photos from its site. A title without a TMDB ID keeps the details of its source, and so does every title while TMDB does not answer. Answers are kept in memory for a day.

This application uses TMDB and the TMDB APIs but is not endorsed, certified, or otherwise approved by TMDB.

## Webhooks

Add one or more addresses that receive events over HTTP in the **Webhooks** tab. Each endpoint has an independent URL, enabled flag, optional signing secret, and event subscriptions. Requests are queued in SQLite and delivered in the background, so a slow receiver does not block cache refresh or downloads.

Failed requests retry with exponential backoff (up to 8 attempts). Terminal delivery records are retained for 30 days, and the last deliveries are listed in the same tab.

Available events:

- `cache.refresh.started`, `cache.refresh.completed`, `cache.refresh.failed`, `cache.refresh.cancelled`
- `cart.item.added`
- `download.queue.started`, `download.queue.completed`
- `download.item.started`, `download.item.completed`, `download.item.failed`, `download.item.cancelled`

Every request contains a versioned JSON event with an `id`, `event`, `occurred_at`, and `data`. The `Idempotency-Key` header contains the event ID; receivers should use it to recognize retries. When an endpoint has a signing secret, requests include `X-Webhook-Timestamp` and `X-Webhook-Signature`. The signature is `sha256=` followed by the HMAC-SHA256 hex digest of `<timestamp>.<raw request body>`. Other headers include `X-Webhook-Event` and `X-Webhook-Delivery`.

The Test button sends a `webhook.test` event directly to that endpoint. Webhook management endpoints are listed in the [API reference](api-reference.md#webhook-api).
