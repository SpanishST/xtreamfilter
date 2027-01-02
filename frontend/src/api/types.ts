/**
 * Domain types for the data shapes the UI consumes.
 *
 * The FastAPI backend returns plain dicts (no response models), so these
 * interfaces mirror the actual JSON produced by the route modules in
 * `app/routes/`. Keep them in sync when backend shapes change.
 */

// ---- System ----------------------------------------------------------------

/** `email` is the one of whoever is signed in. */
export interface AuthState {
  account: boolean;
  email: string | null;
}

export interface Credentials {
  email: string;
  password: string;
}

export interface AppVersion {
  current: string;
  latest: string | null;
  update_available: boolean;
  release_url: string;
}

// ---- Logs ------------------------------------------------------------------

export type LogCategory = "cache" | "cart" | "monitor" | "settings" | "integrations" | "players" | "system";
export type LogLevel = "info" | "warning" | "error";

export interface LogEntry {
  id: number;
  timestamp: string;
  category: LogCategory | string;
  level: LogLevel | string;
  message: string;
  /** Parsed JSON object (route decodes it) or the raw string if decoding failed. */
  details?: unknown;
}

export type LogCounts = Record<LogCategory, number>;

// ---- Sources & filters -----------------------------------------------------

export type ContentType = "live" | "vod" | "series";

export interface SourceFilterCategory {
  groups: GroupFilterRule[];
  channels: GroupFilterRule[];
}

export interface SourceFilters {
  live: SourceFilterCategory;
  vod: SourceFilterCategory;
  series: SourceFilterCategory;
}

export interface Source {
  id: string;
  /** Permanent, whatever the position of the source. Part of the player addresses. */
  number: number;
  name: string;
  host: string;
  username: string;
  /** The password itself never comes back from the server. */
  has_password: boolean;
  enabled: boolean;
  prefix?: string;
  route?: string;
  max_connections?: number;
  filters?: SourceFilters;
}

export interface SourcesResponse {
  sources: Source[];
}

// ---- Cart ------------------------------------------------------------------

export interface CartStatusCurrent {
  id: string;
  name: string;
  series_name?: string | null;
  season?: number | null;
  episode_num?: number | null;
  progress: number;
  bytes_downloaded: number;
  total_bytes: number;
  speed: number;
  eta_speed: number;
  paused: boolean;
  pause_remaining: number;
}

/** A downloaded file on its way from the temporary folder to its own, on another disk. */
export interface CartMove {
  /** That of the cart item. */
  id: string;
  bytes_done: number;
  total_bytes: number;
  speed: number;
}

export interface CartStatus {
  is_running: boolean;
  queued: number;
  downloading: number;
  completed: number;
  failed: number;
  total: number;
  current: CartStatusCurrent | null;
  moves: CartMove[];
  queue_paused: boolean;
  schedule_enabled: boolean;
  in_download_window: boolean;
  /** When downloads can start on their own again, on the server's clock. Null if they can now, or never. */
  next_opening: { in_days: number; day: string; time: string } | null;
  /** Minutes between UTC and the server's clock. */
  utc_offset: number;
  /** Files downloaded since the server started, and the last ones. */
  downloads: {
    count: number;
    last: { content_type: string; source_id: string; stream_id: string; series_id?: string | null }[];
  };
}

export type CartItemStatus =
  | "queued"
  | "downloading"
  | "completed"
  | "failed"
  | "cancelled"
  | "move_failed"
  | (string & {});

export interface CartItem {
  id: string;
  stream_id: string;
  source_id: string;
  content_type: "vod" | "series" | (string & {});
  name: string;
  series_name?: string | null;
  series_id?: string | null;
  season?: number | null;
  episode_num?: number | null;
  episode_title?: string | null;
  episode_info?: unknown;
  icon?: string;
  group?: string;
  container_extension?: string;
  added_at?: string;
  status: CartItemStatus;
  progress: number;
  error?: string | null;
  file_path?: string | null;
  file_size?: number | null;
  temp_path?: string | null;
  monitor_canonical?: string | null;
  expected_size?: number | null;
  retried_once?: boolean;
  destination?: string | null;
}

export interface CartResponse {
  items: CartItem[];
}

// ---- Download options (cart settings) ---------------------------------------

export interface DownloadPathResponse {
  download_path: string;
}

export interface DownloadDestinations {
  download_path?: string;
  movie: string;
  series: string;
}

export interface ThrottleSettings {
  bandwidth_limit: number;
  pause_interval: number;
  pause_duration: number;
  player_profile: string;
  burst_reconnect: number;
}

export interface PlayerProfileInfo {
  name: string;
  user_agent: string;
}

export type PlayerProfiles = Record<string, PlayerProfileInfo>;

export interface NotificationSettings {
  telegram_configured: boolean;
  notify_file: boolean;
  notify_queue: boolean;
  clear_on_queue_complete: boolean;
}

export interface DaySchedule {
  enabled: boolean;
  start: string;
  end: string;
}

/** Payload accepted by POST /api/options/download_schedule: what is left out keeps its value. */
export type SchedulePatch = {
  [Key in keyof DownloadSchedule]?: DownloadSchedule[Key] extends boolean | undefined ? boolean : Partial<DaySchedule>;
};

export interface DownloadSchedule {
  enabled?: boolean;
  monday?: DaySchedule;
  tuesday?: DaySchedule;
  wednesday?: DaySchedule;
  thursday?: DaySchedule;
  friday?: DaySchedule;
  saturday?: DaySchedule;
  sunday?: DaySchedule;
}

export interface DownloadFolder {
  name: string;
  path: string;
  writable: boolean;
}

export interface FolderListing {
  path: string;
  folders: DownloadFolder[];
  writable: boolean;
}

export interface PathTestResult {
  writable: boolean;
  message?: string;
  error?: string;
}

// ---- Download history ------------------------------------------------------

export interface HistoryItem {
  id: number;
  stream_id: string;
  cart_item_id?: number | null;
  content_type: "vod" | "series" | string;
  name?: string;
  series_name?: string;
  series_id?: string;
  season?: number;
  episode_num?: number;
  episode_title?: string;
  icon?: string;
  grp?: string;
  container_extension?: string;
  source_id: string;
  source_name?: string;
  file_size?: number;
  file_path?: string;
  completed_at?: string;
}

export interface DownloadHistoryResponse {
  items: HistoryItem[];
  total: number;
  offset: number;
  limit: number;
  has_more: boolean;
}

// ---- Options ---------------------------------------------------------------

/** `/api/options` returns the whole options dict (webhook secrets stripped). */
export type AppOptions = Record<string, unknown>;

// ---- Monitor: series --------------------------------------------------------

export type MonitorScope = "new_only" | "all" | "season";
export type MonitorAction = "notify" | "download" | "both";

/** One entry of a monitor's `monitor_sources` list. */
export interface MonitorSourceRef {
  source_id: string;
  /** Upstream series id on that source. */
  series_ref?: string | null;
  source_name?: string | null;
  /** Source category label (series monitors). */
  category?: string | null;
  /** Upstream series title on that source. */
  series_name?: string | null;
}

export interface EpisodeKey {
  season?: string | number | null;
  episode_num?: string | number | null;
}

export interface MonitoredSeries {
  id: string;
  series_name: string;
  canonical_name?: string | null;
  scope?: MonitorScope | string;
  season_filter?: string | number | null;
  action?: MonitorAction | string;
  enabled: boolean;
  cover?: string;
  tmdb_id?: string | null;
  imdb_id?: string | null;
  /** Legacy single-source fields, kept for entries created before multi-source support. */
  source_id?: string | null;
  source_name?: string | null;
  source_category?: string | null;
  series_id?: string;
  monitor_sources?: MonitorSourceRef[];
  custom_category_ids?: string[];
  /** Whether existing episodes get queued on creation ("none" | "all" | "season"). */
  backfill?: "none" | "all" | "season" | string;
  known_episodes?: EpisodeKey[];
  downloaded_episodes?: EpisodeKey[];
  last_checked?: string | null;
  last_new_count?: number;
  /** Episodes seen so far, and how many of them were downloaded. */
  episode_total?: number;
  downloaded_total?: number;
}

export interface SeriesMonitorResponse {
  series: MonitoredSeries[];
}

/** Payload accepted by PUT /api/monitor/{id}. */
export interface UpdateSeriesPayload {
  enabled?: boolean;
  scope?: MonitorScope;
  season_filter?: string | null;
  action?: MonitorAction;
  monitor_sources?: MonitorSourceRef[];
  canonical_name?: string | null;
  custom_category_ids?: string[];
  /** Clears the legacy single source when null. */
  source_id?: string | null;
  /** Queue what is already out: every episode, or `season_filter` only. */
  backfill?: "none" | "all" | "season";
  backfill_season?: string | number | null;
}

// ---- Monitor: series lookup ---------------------------------

export interface SeriesLookupResult {
  source_id: string;
  series_ref: string;
  source_name: string;
  name: string;
  cover: string;
  tmdb_id?: string | null;
  imdb_id?: string | null;
  score: number;
  matched_by: string;
}

// ---- Monitor: movies ---------------------------------------------------------

/** One entry of a movie monitor's `monitor_sources` list. */
export interface MonitoredMovieSource {
  source_id: string;
  source_name?: string | null;
  /** VOD category ids restricting the watch scope on that source. */
  category_filter: string[];
}

export interface MonitoredMovie {
  id: string;
  movie_name: string;
  canonical_name?: string | null;
  tmdb_id?: string | null;
  cover?: string;
  action: MonitorAction | string;
  enabled: boolean;
  /** "downloaded" as soon as the movie is in the cart; see `download_status`. */
  status: "watching" | "found" | "downloaded" | string;
  /** What became of it in the cart: a cart status, "removed", or null when it was never queued. */
  download_status?: string | null;
  monitor_sources?: MonitoredMovieSource[];
  /** Leave out what the rules of each source hide, as they are at each check. */
  use_source_filters?: boolean;
  custom_category_ids?: string[];
  created_at?: string;
  last_checked?: string | null;
}

export interface MovieMonitorResponse {
  movies: MonitoredMovie[];
}

/** Payload accepted by POST/PUT /api/monitor/movies[/{id}]. */
export interface MovieMonitorPayload {
  movie_name?: string;
  tmdb_id?: string | null;
  cover?: string;
  canonical_name?: string | null;
  action?: MonitorAction;
  enabled?: boolean;
  status?: "watching" | "found" | "downloaded";
  monitor_sources?: MonitoredMovieSource[];
  use_source_filters?: boolean;
  custom_category_ids?: string[];
}

export interface MovieLookupResult {
  name: string;
  tmdb_id?: string | null;
  cover?: string;
  source_id: string;
  stream_id?: string;
  container_extension?: string;
  matched_by?: string | null;
}

// ---- Monitor: category helpers -------------------------------------------------

export interface CustomCategory {
  id: string;
  name: string;
  icon: string;
  content_types: string[];
}

export interface CustomCategoriesResponse {
  categories: CustomCategory[];
}

export interface VodCategory {
  category_id: string;
  category_name: string;
}

/** Filter rule as stored on a source's `filters.<type>.groups`. */
export interface GroupFilterRule {
  type?: "include" | "exclude" | string;
  match?: string;
  value?: string;
  case_sensitive?: boolean;
}

export interface VodSourceInfo {
  id: string;
  name: string;
  vod_group_filters?: GroupFilterRule[];
}

export interface VodCategoriesResponse {
  by_source: Record<string, VodCategory[]>;
  sources: VodSourceInfo[];
}

// ---- Browse ------------------------------------------------------------------

export interface BrowseItem {
  id: string;
  source_id: string;
  source_name?: string;
  content_type?: ContentType;
  name: string;
  icon?: string;
  cover?: string;
  group?: string;
  rating?: number | null;
  /** Unix seconds. */
  added?: number | null;
  container_extension?: string;
  tmdb_id?: string | number | null;
  /** Present on grouped results. */
  count?: number;
  items?: BrowseItem[];
  /** VOD: already downloaded. */
  downloaded?: boolean;
  /** Series: number of downloaded episodes. */
  downloaded_episode_count?: number;
  /** Series: number of episodes, once somebody opened it. */
  episode_total?: number | null;
}

export interface BrowseGroupFacet {
  name: string;
  count: number;
}

export interface BrowseResponse {
  items: BrowseItem[];
  grouped: boolean;
  groups: BrowseGroupFacet[];
  sources?: { id: string; name: string }[];
  total: number;
  page: number;
  per_page: number;
  total_pages: number;
  content_type?: string;
}

export type CategoryPatternMatch =
  | "contains"
  | "not_contains"
  | "starts_with"
  | "ends_with"
  | "exact"
  | "regex";

export interface CategoryPattern {
  match: CategoryPatternMatch | string;
  value: string;
  case_sensitive?: boolean;
}

/** Manual-category membership entry (from the categories summary endpoint). */
export interface CategoryItemRef {
  id: string;
  source_id: string;
  content_type: ContentType;
  added_at?: string;
}

/** Category as returned by GET /api/categories/summary. */
export interface BrowseCategory {
  id: string;
  name: string;
  icon: string;
  mode: "manual" | "automatic";
  content_types: ContentType[];
  pattern_logic?: "and" | "or" | string;
  use_source_filters?: boolean;
  notify_telegram?: boolean;
  recently_added_days?: number;
  patterns?: CategoryPattern[];
  /** Manual categories only. */
  items?: CategoryItemRef[];
  /** Every version on every source. */
  item_count?: number;
  /** Titles as Browse shows them. */
  title_count?: number;
}

export interface CategoriesSummaryResponse {
  categories: BrowseCategory[];
}

/** Payload accepted by POST/PUT /api/categories. */
export interface CategoryPayload {
  name: string;
  icon: string;
  mode: "manual" | "automatic";
  content_types: ContentType[];
  patterns: { match: string; value: string; case_sensitive: boolean }[];
  pattern_logic: "and" | "or";
  use_source_filters: boolean;
  notify_telegram: boolean;
  recently_added_days: number;
}

export interface CategoryResponse {
  status: string;
  category?: BrowseCategory;
}

/** Episode row from GET /api/cart/series-episodes/{source_id}/{series_id}. */
export interface SeriesEpisode {
  stream_id: string;
  episode_num: number;
  season?: number | string;
  title?: string;
  container_extension?: string;
  series_name?: string;
  downloaded?: boolean;
  /** What the source says of it. */
  about?: EpisodeDetails;
}

export interface CastMember {
  name: string;
  role: string;
  /** Address of a picture, empty without one. */
  photo: string;
}

/** GET /api/title-details: every field is empty when nobody knows. */
export interface TitleDetails {
  plot: string;
  tagline: string;
  genres: string[];
  /** The creators, for a series of TMDB. */
  directors: string[];
  cast: CastMember[];
  minutes: number | null;
  /** "2025-03-14" */
  released: string;
  /** Id of a YouTube video. */
  trailer: string;
  backdrop: string;
  from_tmdb: boolean;
  tmdb_id: string | null;
}

export interface EpisodeDetails {
  plot: string;
  released: string;
  minutes: number | null;
}

/** GET /api/title-details/season: by episode number. Empty without TMDB. */
export interface SeasonDetails {
  episodes: Record<string, EpisodeDetails>;
}

export interface SeriesEpisodesResponse {
  series_name: string;
  seasons: Record<string, SeriesEpisode[]>;
  total_episodes: number;
}

/** One entry of a POST /api/cart/batch selections array. */
export interface BatchSelection {
  content_type: "vod" | "series";
  source_id: string;
  stream_id: string;
  series_id?: string;
  name: string;
  series_name?: string;
  icon?: string;
  group?: string;
  container_extension?: string;
  /** Title of the monitor this series belongs to; it names the folder. */
  monitor_canonical?: string | null;
  scope?:
    | { mode: "all" }
    | { mode: "seasons"; seasons: string[] }
    | { mode: "episodes"; episode_ids: string[] };
}

export interface BatchCartResponse {
  status: string;
  added: number;
  skipped?: { reason?: string; count?: number }[];
  errors?: unknown[];
  item_ids?: string[];
}

/** Active downloads per source id, from GET /api/cart/active-source-downloads. */
export type ActiveSourceDownloads = Record<string, number>;

/** Single POST /api/cart response (vod / series add modes). */
export interface CartAddResponse {
  status: string;
  added?: number;
  item_id?: string;
  error?: string;
}

/** Event row from GET /api/download-history/item. */
export interface DownloadHistoryEvent {
  source_id: string;
  source_name?: string;
  content_type: ContentType;
  name?: string;
  series_name?: string;
  season?: number | null;
  episode_num?: number | null;
  episode_title?: string;
  completed_at?: string;
  file_size?: number;
}

export interface ItemDownloadHistoryResponse {
  items: DownloadHistoryEvent[];
}

export interface AudioTrackInfo {
  index: number;
  language?: string;
  title?: string;
  channels?: number;
  codec?: string;
}

/** Response of GET /api/player/info/{type}/{sourceIndex}/{itemId}. */
export interface PlayerInfo {
  stream_url: string;
  format: string;
  content_type: ContentType;
  epg_channel_id?: string | null;
  duration?: number | null;
  video_codec?: string | null;
  audio_tracks?: AudioTrackInfo[];
}

/** Response of GET /api/monitor/series-meta/{sourceId}/{seriesId}. */
export interface SeriesMeta {
  name: string;
  tmdb_id?: string | null;
  imdb_id?: string | null;
  plot?: string;
}

/** Payload accepted by POST /api/monitor (series monitoring from Browse). */
export interface CreateSeriesMonitorPayload {
  series_name: string;
  canonical_name?: string | null;
  series_id?: string | null;
  source_id?: string | null;
  source_name?: string | null;
  source_category?: string | null;
  monitor_sources: MonitorSourceRef[];
  custom_category_ids?: string[];
  cover?: string;
  tmdb_id?: string | null;
  imdb_id?: string | null;
  scope: MonitorScope | string;
  season_filter?: string | number | null;
  action: MonitorAction | string;
  backfill?: "none" | "all" | "season";
  backfill_season?: string | number | null;
}

export interface CreateSeriesMonitorResponse {
  status: string;
  backfill_queued?: number;
  error?: string;
}
// ---- Settings page ---------------------------------------------------------

/** One refresh step inside a per-source refresh result. */
export interface RefreshStepResult {
  key?: string;
  label?: string;
  status?: string;
  count?: number;
  /** Bytes received so far, and in the last refresh. 0 when unknown. */
  received?: number;
  expected?: number;
  duration_ms?: number | null;
  preserved_existing?: boolean;
  error?: { status_code?: number; message?: string; type?: string } | null;
}

/** One error entry on a per-source refresh result. */
export interface RefreshErrorEntry {
  key?: string;
  label?: string;
  status_code?: number;
  message?: string;
  type?: string;
  preserved_existing?: boolean;
}

/** Per-source outcome of the last cache refresh. */
export interface RefreshSourceResult {
  source_id?: string;
  source_name?: string;
  status?: string;
  last_refresh?: string | null;
  counts?: Record<string, number>;
  errors?: RefreshErrorEntry[];
  steps?: RefreshStepResult[];
  /** Its TV guide, fetched after the catalogue when it is due. */
  guide?: { status?: string; received?: number; expected?: number };
}

export interface RefreshSummary {
  total_sources?: number;
  total_steps?: number;
  processed_steps?: number;
  successful_sources?: number;
  partial_sources?: number;
  failed_sources?: number;
  preserved_steps?: number;
  live_streams?: number;
  vod_streams?: number;
  series?: number;
}

/** Payload of ``refresh_progress`` inside GET /api/cache/status. */
export interface RefreshProgress {
  in_progress?: boolean;
  status?: string;
  phase?: string;
  percent?: number;
  current_step?: string;
  current_source_name?: string;
  current_source?: number;
  total_sources?: number;
  started_at?: string | null;
  finished_at?: string | null;
  last_error?: string;
  summary?: RefreshSummary;
  source_results?: RefreshSourceResult[];
}

export interface CacheStatusCounts {
  live_categories?: number;
  vod_categories?: number;
  series_categories?: number;
  live_streams?: number;
  vod_streams?: number;
  series?: number;
}

export interface TitleCounts {
  live_streams: number;
  vod_streams: number;
  series: number;
}

export interface CacheStatusResponse {
  last_refresh?: string | null;
  next_refresh?: string | null;
  cache_valid: boolean;
  last_refresh_outcome?: string;
  last_refresh_summary?: RefreshSummary;
  refresh_in_progress: boolean;
  refresh_progress?: RefreshProgress;
  ttl_seconds: number;
  sources_count: number;
  /** Every version of every title. */
  counts: CacheStatusCounts;
  /** Titles as Browse shows them, whatever their number of versions. */
  titles: TitleCounts;
  sources: Record<
    string,
    { live_streams: number; vod_streams: number; series: number; titles: TitleCounts; last_refresh?: string | null }
  >;
}

/** Payload of GET /api/categories/progress: whether the categories follow the source filters. */
export interface CategoryProgress {
  in_progress: boolean;
  done: number;
  total: number;
  /** The last update left some behind. */
  failed: boolean;
  /** How many wait for an update, since the filters changed. */
  outdated: number;
}

/** Payload of GET /api/database/cleanup/status. */
export interface MaintenanceStatus {
  status: string;
  phase: string;
  percent: number;
  indeterminate: boolean;
  started_at?: string | null;
  finished_at?: string | null;
  database_size_current: number;
  database_size_before: number;
  database_size_after: number;
  rows_removed: number;
  categories_removed: number;
  fts_documents_before: number;
  fts_orphans_after: number;
  last_error?: string;
  details?: Record<string, unknown>;
}

/** Payload of GET /api/setup. */
export interface SetupState {
  host: string;
  username: string;
  has_password: boolean;
  content_types: { live: boolean; vod: boolean; series: boolean };
}

/** Payload accepted by PUT /api/setup. */
export interface SetupPayload {
  host?: string;
  username?: string;
  password?: string;
  content_types?: Partial<SetupState["content_types"]>;
}

/** GET /api/config/telegram (token never returned in the clear). */
export interface TelegramConfig {
  enabled?: boolean;
  bot_token_masked?: string;
  chat_id?: string;
  interactive_enabled?: boolean;
  allowed_chat_ids?: string[];
  admin_chat_ids?: string[];
}

/** GET /api/config/telegram/bot/status. */
export interface TelegramBotStatus {
  interactive_enabled: boolean;
  configured?: boolean;
  running: boolean;
  bot_username?: string | null;
  allowed_chat_count: number;
  admin_chat_count: number;
  error?: string | null;
  /** The bot could not start and tries again on its own. */
  retrying?: boolean;
}

/** GET /api/config/jellyfin (API key never returned in the clear). */
export interface JellyfinConfig {
  enabled?: boolean;
  base_url?: string;
  api_key_masked?: string;
  trigger_file?: boolean;
  trigger_queue?: boolean;
}

/** GET /api/config/tmdb (API key never returned in the clear). */
export interface TmdbConfig {
  enabled: boolean;
  api_key_masked: string;
}

/** One webhook endpoint as returned by GET /api/config/webhooks. */
export interface WebhookEndpoint {
  id: string;
  name: string;
  url: string;
  enabled: boolean;
  events: string[];
  secret_configured: boolean;
}

export interface WebhookDelivery {
  id?: number | string;
  event_name?: string;
  status?: string;
  attempts?: number;
  created_at?: string;
  delivered_at?: string | null;
  last_status_code?: number | null;
  last_error?: string | null;
}

export interface SourceUserInfo {
  username?: string;
  status?: string;
  exp_date?: string | number | null;
  created_at?: string | number | null;
  is_trial?: boolean | string | number;
  active_cons?: number | string | null;
  max_connections?: number | string | null;
  allowed_output_formats?: string[];
  message?: string;
}

export interface SourceServerInfo {
  url?: string;
  port?: string | number;
  https_port?: string | number;
  server_protocol?: string;
  timezone?: string;
  time_now?: string;
  timestamp_now?: string | number;
}

/** GET /api/sources/{id}/info. */
export interface SourceInfoResponse {
  status?: string;
  source_name?: string;
  message?: string;
  user_info?: SourceUserInfo;
  server_info?: SourceServerInfo;
}

/** POST /api/sources/test response (200). */
export interface SourceTestResponse {
  status?: string;
  message?: string;
  user_info?: SourceUserInfo;
}
