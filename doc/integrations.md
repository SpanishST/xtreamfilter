# Notifications and Integrations

## Telegram and Jellyfin

Telegram can send automatic category notifications, monitoring notifications, and optional download notifications. Jellyfin can trigger a full library scan after successful downloads.

### Telegram Setup

1. Create a bot with [@BotFather](https://t.me/BotFather).
2. Get your chat ID.
3. Configure the token and chat ID in the UI or API.
4. Send a test notification.

Telegram and Jellyfin configuration endpoints are listed in the [API reference](api-reference.md#integration-apis).

When Telegram cannot be reached or asks to slow down, alerts wait and are sent again, for up to a day. An alert that Telegram refuses, or that is still waiting when XtreamFilter stops, is noted in the **Logs** page.

### Interactive Telegram Bot

Beyond one-way notifications, XtreamFilter can run an interactive bot that answers commands and inline buttons directly in Telegram. It uses long polling, so no public URL or webhook is required.

Enable it from **Settings → Telegram** (`interactive_enabled`), reusing the same bot token as notifications. Access is controlled by an allowlist:

- `allowed_chat_ids`: chats permitted to use the bot. Only these chats get responses.
- `admin_chat_ids`: additional administrators. The notification `chat_id` is always treated as an admin implicitly.
- Unauthorized users receive a reply containing their own chat ID, which an administrator can then add to the allowlist.

Commands:

| Command | Description |
| --- | --- |
| `/start`, `/help` | Welcome message and command overview |
| `/search <query> [all\|vod\|series\|live] [--filtered]` | Search the catalogue (default: all types). `--filtered` (or `--sf`) applies the configured source filter rules, like the "Apply source filter rules" checkbox in the web browse view. The flag accepts any dash style (e.g. an autocorrected em dash "—filtered"). A plain text message also searches |
| `/categories` (alias `/cat`) | Browse the catalogue: provider groups per content type, or custom categories (which honor their own "Use source filters" setting). Groups and categories are browsable with paginated inline buttons, and every item gets ➕/📡 buttons |
| `/downloads` (alias `/dl`) | Download queue status with start/pause/resume/cancel, per-item retry/remove buttons, pagination for large carts, and "Clear finished"/"Clear all" actions (with confirmation, same semantics as the web cart) |
| `/monitors` | List series/movie monitors with remove buttons |
| `/status` | Cache, download, and monitor overview |
| `/refresh` | Trigger a catalogue cache refresh (administrators only) |

Search results show inline buttons: ➕ adds a title to the download cart (series adds all episodes), 📡 creates a series monitor (new episodes only). Buttons expire after about one hour; run the command again to refresh them.

Notes:

- Only one bot instance may poll a given token. If another process (or another XtreamFilter instance) uses the same bot, Telegram reports a `getUpdates` conflict and it is logged.
- If you want free-text search (instead of only `/search`), disable BotFather's privacy mode via `/setprivacy`. Commands work either way.
- Configuration changes (allowlist, enable/disable) are applied without restarting the app; the bot is reloaded automatically.
- The bot status is visible in the settings dialog and via `GET /api/config/telegram/bot/status`.

## Webhooks

Configure one or more HTTP webhook receivers from **Settings → Webhooks**. Each endpoint has an independent URL, enabled flag, optional signing secret, and event subscriptions. Requests are queued in SQLite and delivered in the background, so a slow receiver does not block cache refresh or downloads.

Failed requests retry with exponential backoff (up to 8 attempts). Terminal delivery records are retained for 30 days, and delivery history is visible in Webhooks settings.

Available events:

- `cache.refresh.started`, `cache.refresh.completed`, `cache.refresh.failed`, `cache.refresh.cancelled`
- `cart.item.added`
- `download.queue.started`, `download.queue.completed`
- `download.item.started`, `download.item.completed`, `download.item.failed`, `download.item.cancelled`

Every request contains a versioned JSON event with an `id`, `event`, `occurred_at`, and `data`. The `Idempotency-Key` header contains the event ID; receivers should use it to recognize retries. When an endpoint has a signing secret, requests include `X-Webhook-Timestamp` and `X-Webhook-Signature`. The signature is `sha256=` followed by the HMAC-SHA256 hex digest of `<timestamp>.<raw request body>`. Other headers include `X-Webhook-Event` and `X-Webhook-Delivery`.

The Test button sends a `webhook.test` event directly to that endpoint. Webhook management endpoints are listed in the [API reference](api-reference.md#webhook-api).
