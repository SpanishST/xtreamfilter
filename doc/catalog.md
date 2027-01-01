# Catalogue, Categories, and Filtering

## Browse

![The Browse page](images/browse-dark.webp)

The **Browse** page (`/browse`) shows the movies, series and channels of every source. You can:

- Search by title, or by TMDB ID with `tmdb:12345`
- Filter by source, group, rating, date added and download status
- Sort by date added, name or rating
- Show one of your categories only
- Turn on **Apply source filters** to see only what your sources send to your players
- Choose **Select several** to add many movies and series to the cart at once

Opening a title shows what can be done with it: play it, add it to the cart, put it in a category, or monitor a series.

![A series, with its seasons and episodes](images/series.webp)

### Details of a Title

The panel of a movie or series tells what it is about: plot, genre, length, cast, director and trailer. In a series, the arrow next to an episode shows its story.

These details come from your sources, so they are more or less complete, in the language the source chose. When the first version of a title has no plot, up to two others are asked. With your own API key, [TMDB](integrations.md#tmdb) completes them in your language. Nothing is shown when nobody describes the title.

### Versions of the Same Title

A movie or series shows up once in Browse, with all its versions, whatever the number of sources. Page sizes, totals, and group and category counts are in titles, not in versions.

Two versions belong together when they have the same TMDB ID. A version without a TMDB ID joins the only title with the same name and year, once language prefixes and quality tags are left out. If several TMDB IDs share that name and year, it stays on its own.

A movie counts as downloaded as soon as one of its versions is. A series shows how many of its episodes are.

### Built-In Player

**Play here** plays movies, episodes and channels in the page. What the browser cannot read by itself, such as live channels and MKV or AVI files, is converted on the fly by `ffmpeg`. The Docker image includes it; outside Docker, install it yourself.

You can change the audio track when there are several. Shortcuts:

| Key | Action |
| --- | --- |
| Space | Play or pause |
| Left, Right | Back or forward 15 seconds |
| Up, Down | Volume |
| `M` | Mute |
| `F` | Full screen |

The player uses one of the connections of the source. It warns you when downloads already use them all.

## Categories

Categories are your own collections, across all sources. Create and change them with **Edit categories** in Browse.

- **By hand:** you add titles, from the panel of a movie or series, or from the list of channels.
- **Automatically:** rules pick titles at every refresh. Choose the kind of content, the texts that names must or must not contain, whether any rule or every rule has to match, and how recently a title was added. **Apply source filters** leaves out groups you have hidden, and **Tell me on Telegram** sends a message when a new title matches.

Examples are the new movies of the last 7 days, 4K titles, or a selection of favourites. A category can also limit where [monitoring](downloads-and-monitoring.md#monitoring) looks for new titles.

## Filters

Filters choose what each source sends to your players. See [Filters](configuration.md#filters) for the rules.

See the [API reference](api-reference.md#categories-api) for category endpoints.
