import { currentLanguage, t, type Text } from "./index";

/**
 * What the server and the browser say in English and a page shows. A message missing here is shown in English.
 * The log and the Telegram messages are written once by the server, and stay in English.
 */
const MESSAGES = [
  // Account
  "Sign in first",
  "The account no longer exists",
  "Enter a valid email address",
  "The password needs at least {n} characters",
  "The account already exists: sign in instead",
  "Too many wrong passwords. Try again in {n} seconds",
  "Wrong email or password",
  // Sources
  "Source not found",
  "Host, username and password are required",
  "Host must start with http:// or https://",
  "Connection failed: {reason}",
  "the source did not answer in time",
  "the source closed the connection without answering",
  "Server returned HTTP {code}",
  "Invalid JSON response from provider",
  "Provider returned no user_info",
  "Authentication failed (status: {status})",
  "Active",
  "Expired",
  "Banned",
  "Disabled",
  // Refresh
  "A refresh is already in progress",
  "Refresh failed for every source",
  "No valid sources configured",
  "Request timed out",
  "The provider sent an empty list",
  "Cache refresh is currently running; try again when it completes",
  "Database maintenance is currently running",
  "Database maintenance is already running",
  "No database maintenance is running",
  "{source}: {list} failed with HTTP {code}",
  "{source}: {list} failed - {reason}",
  "Live categories",
  "VOD categories",
  "Series categories",
  "Live streams",
  "VOD streams",
  // Cart and downloads
  "Item not found",
  "Item already in cart",
  "Some selected episodes are no longer available",
  "Could not fetch series episodes",
  "Could not fetch episodes",
  "Could not fetch episodes from source",
  "Series info not found",
  "Queued item order is out of date; reload the cart",
  "Queued item order contains duplicates",
  "Cannot change the destination of an active download",
  "Downloads already in progress",
  "Download queue is paused; resume it first",
  "No queued items to download",
  "No queued or active downloads",
  "No active download",
  "Item is not in a retryable state",
  "Item is not in move_failed state",
  "Cancelled by user",
  "Could not build upstream URL (source not found)",
  "The connection to the provider was lost {n} times ({reason})",
  "Incomplete: {done}/{total} bytes ({percent}%)",
  "Temp file disappeared: {path}",
  "Temp file is empty (0 bytes): {path}",
  "Temp file not found: {path}",
  "Cannot create destination directory: {reason}",
  "Download OK but failed to move file to destination. Temp file preserved. ({reason})",
  "Destination file missing after move operation",
  "Download OK but the file could not be named: {reason}. The file is kept.",
  // Folders
  "Path cannot be empty",
  "Folder does not exist",
  "Cannot read folder: {reason}",
  "Cannot create folder: {reason}",
  "Cannot create directory: {reason}",
  "Path is not a directory: {path}",
  "Permission denied: {reason}",
  "Write test failed: {reason}",
  "Write verification failed",
  "Writable, {space} GB free",
  "Writable",
  "New folder, it can be created, {space} GB free",
  "New folder, it can be created",
  "Destination cannot contain parent-directory segments",
  "Destination must be relative to the download root",
  "Destination resolves outside the download root",
  // Categories and monitoring
  "Category not found",
  "Category name is required",
  "Category does not accept {type} content",
  "Monitored entry not found",
  "Movie monitor entry not found",
  "Series name is required",
  "This series is already being monitored from this source",
  "This series is already being monitored (any source)",
  "One or more selected sources are already monitored for this series",
  "A movie with this title is already being monitored",
  "A movie with this TMDB ID is already being monitored",
  "Monitoring check already in progress",
  // Integrations
  "Bot token and chat ID are required",
  "Telegram API error: {reason}",
  "Failed to send test: {reason}",
  "Bot service unavailable",
  "Base URL must start with http:// or https://",
  "Base URL and API key are required",
  "Connected to {server}",
  "Jellyfin rejected the API key",
  "Failed to reach Jellyfin: {reason}",
  "TMDB needs an API key",
  "TMDB rejected the API key",
  "Failed to reach TMDB: {reason}",
  "TMDB returned HTTP {code}",
  "Webhook endpoint not found",
  "Webhook name is required",
  "Webhook URL is invalid",
  "Webhook URL must be an absolute http:// or https:// URL",
  "Webhook URL contains invalid characters",
  "Webhook URLs cannot contain embedded credentials",
  "Receiver returned HTTP {code}",
  "Webhook request failed ({reason})",
  "Endpoint was removed",
  // The browser, when nothing answers: Chrome, Firefox, Safari
  "Failed to fetch",
  "Request failed ({code})",
  "NetworkError when attempting to fetch resource.",
  "Load failed",
] as const satisfies readonly Text[];

type Message = (typeof MESSAGES)[number];

const plain = new Set<string>(MESSAGES.filter((message) => !message.includes("{")));

/** The messages with something to fill in, as patterns that find it again. */
const patterns = MESSAGES.filter((message) => message.includes("{")).map((message) => {
  const source = message.replace(/[.*+?^$()|[\]\\/]/g, "\\$&").replace(/\{(\w+)\}/g, "(?<$1>.+?)");
  return { message, pattern: new RegExp(`^${source}$`, "s") };
});

const write = t as (message: Message, values?: Record<string, string>) => string;

/** A message of the server in the language of the page. */
export function serverText(message: string): string {
  if (currentLanguage() === "en") return message;
  if (plain.has(message)) return write(message as Message);
  for (const { message: known, pattern } of patterns) {
    const found = pattern.exec(message)?.groups;
    if (found) {
      // What fills it may be a message too: "Connection failed: the source did not answer in time".
      return write(known, Object.fromEntries(Object.entries(found).map(([name, value]) => [name, serverText(value)])));
    }
  }
  return message;
}
