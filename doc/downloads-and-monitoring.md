# Downloads and Monitoring

## Downloads

Add movies, episodes, seasons or whole series to the cart from **Browse**. They start at once, or wait for the [set hours](#download-hours), and download one after the other.

![The cart, with a download in progress](images/cart.webp)

The **Cart** page (`/cart`) shows the queue. There you can:

- Pause and resume the queue, or cancel the current file
- Change the order, or the folder of one file
- Try again what failed. If the file was downloaded but could not be moved to its folder, only the move is done again

Good to know:

- Pausing keeps the part already downloaded, and the queue stays paused after a restart.
- A download cut by the provider or the network is tried again a few times, after a growing delay, and goes on from where it stopped when the provider allows it.
- If XtreamFilter stops during a download, that file goes back to the queue and starts over.
- What is already in the queue is not added twice.

The **Downloads** page (`/downloads`) lists every file saved, with its source, size and folder.

![The Downloads page](images/downloads.webp)

### Download Hours

Turn on **Download at set times** in **Settings → Download settings**, and choose the hours of each day. Outside these hours, files wait in the cart. **Start downloads** in the cart starts them at any time.

![The download hours of each day](images/download-settings.webp)

- Hours that end before they start run into the next morning, and belong to the day they start on: Saturday from 23:00 to 09:00 ends on Sunday morning.
- Hours that start and end at the same time never open.
- The hours follow the clock of the server. In Docker, set it with the `TZ` variable.
- The file being downloaded when the hours close is finished first.

### Speed and Discretion

| Setting | Default | Description |
| --- | --- | --- |
| Present yourself as | TiviMate | The player that the provider sees |
| Speed limit | None | In KB/s |
| Pause every, Pause for | 10 seconds, 1 second | Short pauses, like a player filling its buffer; 0 turns them off |
| Reconnect every | 20 seconds | Opens a new connection, for providers that slow down long transfers; 0 turns it off |

### When a Download Ends

Under **Settings → Download settings**, choose whether to send a Telegram message after each file, or when the queue is finished, and whether finished files then leave the cart. Jellyfin scans are set in [Integrations](integrations.md#jellyfin).

### Output Layout

Files download to the temporary folder first, then move below the download folder. Choose the folders of movies and series in **Download settings**; the cart can change the folder of a single file. When the two folders are on different disks, the file is copied: the cart shows how far it is, and **Cancel** still works.

```text
<download folder>/
├── Films/
│   └── Movie Name (2024)/
│       ├── Movie Name (2024).mkv
│       ├── Movie Name (2024).nfo
│       └── poster.jpg
└── Series/
    └── Show Name/
        ├── tvshow.nfo
        ├── poster.jpg
        ├── S01/
        │   ├── Show Name S01E01 - Episode Title.mkv
        │   └── Show Name S01E01 - Episode Title.nfo
        └── S02/
            └── Show Name S02E01 - Episode Title.mp4
```

- Downloading the same version again replaces its file. Another version with the same name is kept next to it, as `Movie Name (2024) - Version 2.mkv`.
- A series keeps the folder it already has, whichever source its next episodes come from.

Download queue and option endpoints are listed in the [API reference](api-reference.md#download-apis).

## Monitoring

The **Monitor** page (`/monitor`) lists the series and movies being watched for. Checks run after every catalogue refresh, and with **Check now**.

![The Monitor page](images/monitor.webp)

Whatever is found can be downloaded, announced on [Telegram](integrations.md#telegram), or both. Downloads follow the download hours. Each entry can be turned off without losing its settings.

### Series

Open a series in **Browse** and choose **Monitor series**.

![Monitoring a series](images/monitor-series.webp)

| Which episodes | Description |
| --- | --- |
| New episodes only | Ignores everything that is already out |
| Every episode | Existing and future episodes |
| One season | New episodes of the season you pick. **Also download what is already out** adds its existing episodes to the cart |

Choose which sources to search, and limit them to some of your categories if you like. The name you give is also the name of the folder.

### Movies

For a film that none of your sources has yet, choose **Wait for a movie** in the **Movies** tab:

1. Enter a title, or `tmdb:12345`.
2. Choose the sources to search, and their groups if you like. **Apply source filters** skips what your rules hide.
3. Choose what to do when the movie appears.
4. Give the file another name if you want one.

Once found, the movie is no longer searched for. You can ask to watch for it again.

Monitoring endpoints are listed in the [API reference](api-reference.md#monitoring-apis).
