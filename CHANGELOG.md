# Changelog

## 2026-12-19 — Tater Tube Core 1.8.2

- Retro’s **Startup greeting** can recommend one movie or show and one game.
  A games-only library can get a play suggestion, including a replay when
  every game has already been played. Use Server 2.8.3 and Retro 2.0.2 for
  games-only greetings.
- **Pixel art for Tater’s Picks** uses the configured Generate model to
  illustrate recommendations. The library cover generation job has been
  retired.

## 2026-12-18 — Daily activity on the Tater Dashboard

- **AI Task Scheduler Core 1.2.8** counts completed and failed runs for
  the day without storing task descriptions in the dashboard totals.
- **Memory Core 1.1.8** reports how many facts were added, revised, or
  retired today.
- **RSS Core 1.0.15** keeps today's headlines from enabled feeds for the
  daily roundup, even when delivery is off.

## 2026-12-18 — Environment Core 1.6.11

- Weather and sensor requests now work when the model leaves out unused
  details. If the model returns an invalid tool call, Core tries once more
  without repeating earlier actions in a scheduled task.
- Forecasts for today, tonight and tomorrow now use the requested day
  even when the model leaves out the calendar date. Hourly results follow
  the same date filter.
- For a single future day in a named place, Core now requests enough
  WeatherAPI.com forecast days to reach that date.

## 2026-12-18 — Tater Tube Core 1.8.1

- Retro library covers now take less work to draw. Core generates new movie
  and TV posters at 256 × 384 and game covers at 320 × 320. It also scales
  down large posters and box art before sending them to Edit.
- After a successful cover, Core checks for the next one immediately. It
  still draws one at a time, gives Tater’s Picks priority and respects
  the server’s playback pause.
- Your existing covers and Tater’s Picks stay as they are. No settings
  changes or regeneration are needed.

## 2026-12-17 — Tater Tube Core 1.8.0

- Core can now draw pixel covers for movies, TV series and games in
  Tater Tube Server 2.8.0. Turn on **Pixel art for Retro** in Core and
  **Settings → Background jobs → Retro pixel art** on the server.
- Choose **Edit** and **Generate** in **Tater → Images**. Edit redraws
  your existing poster or box art. If the title has no image, Generate
  creates a scene from the title and library details, like Tater’s Picks.
  Existing artwork waits for Edit if that model is unavailable.
- Core handles one cover at a time, gives Picks priority and follows the
  server’s playback pause. Library covers can run outside the daily Picks
  window. No changes to your Picks schedule are needed.
- Compatible Retro builds show the current cover until the new one is
  ready. Regular players keep their original posters and box art.

## 2026-12-17 — Tater Tube Core 1.7.0

- Tater’s Picks now runs once a day at **2 AM** on the computer running
  Tater. Open **Schedule** to choose another time or repeat every few
  hours. The old six-hour default switches to daily. Other saved intervals
  stay in place. **Make Fresh Picks** still works whenever you want.
- A new pairing gets its first picks right away. If Tater misses a refresh,
  it catches up once when it comes back online. Daily picks last at least
  26 hours so there’s time to prepare their replacements. If generation
  fails, Tater retries once after 15 minutes, then waits for the next
  scheduled refresh.
- In daily mode, Retro starts new pixel art jobs for up to four hours after
  each refresh. Players can use cached images all day. Activity sync and
  spoken suggestions continue independently.
- Overview shows the next refresh and a featured movie or show and game.
  Browse **Watch** and **Play** separately, search by title and see why
  Tater picked each one. Settings now groups art and voice, pick preferences,
  activity and server controls.

## 2026-12-16 — Tater Tube Core 1.6.1

- Retro pixel art now uses the setting, action, distinctive props and colors
  of each movie, series or game. Your primary language model plans a scene
  from catalog details. Your local Generate model draws it. Existing picks
  request fresh art automatically, and original artwork stays available.
- Compatible Tater installations render wide 640 × 320 scenes directly
  for Retro. These temporary images stay out of your gallery. Regular
  Tater Tube players keep their usual posters and recommendations.
- Tater retries an invalid response once for Watch, Play and the main menu.
  If both Play responses are invalid, Retro gets eligible games ranked by
  the server using play history and favorites.

## 2026-12-16 — Tater Tube Core 1.6.0

- Tater’s Picks now chooses games alongside movies and TV during the same
  refresh. Play suggestions use the household’s Game Center playtime,
  recent games and favorites. Each Retro device shows up to three games
  it can run. Watch keeps all its movie and TV slots.
- Optional **Retro pixel art** prepares scenes in the background when Tater
  has a Generate model enabled. Retro shows original artwork while it waits.
  The regular Tater Tube Player keeps its movie and TV artwork.
- Fixed an issue that could silence spoken picks when the installed Tater
  speech engine accepted different voice settings.

Game recommendations and pixel art require matching support in Tater Tube
Server and Tater Tube Retro. Existing movie and TV setups can update Core
independently.

## 2026-12-13 — Core workspace and reliability updates

- **Environment Core 1.6.10.** Refreshed current weather, forecast days, station
  labels, room readings, source settings, and reading history.
- **Memory Core 1.1.7.** Added a focused memory workspace, fact review and expiration,
  current and historical recall, and better commitment tracking. Clearing memory
  lets future learning start with new messages.
- **Personal Core 1.0.62.** Refreshed Agenda, Overview, Accounts, Notifications,
  Settings, and Review & cleanup. Mail scans resume from saved progress, recent
  mail can be recovered silently, private calendar names use safe labels, and
  failed calendar reads preserve the last good snapshot. Old renewals and tasks
  can be reviewed in the archive, and referenced updates can revise existing
  reservations or subscriptions.
- **Automation 1.6.7, Awareness 4.12.11, Reachy 1.2.9.** Use Tater's current Face ID
  modules with compatibility for older installations.
- **Music Core 3.6.7.** Uses Tater's current AirPlay module for playback controls
  and retains compatibility with older installations.
- **Weather Forecast 1.2.4.** Adds support for configured Weather Underground
  stations for current local weather, including pressure, alongside WeatherAPI.com.

Tater 3.0.21 includes the renderer for the full Environment, Memory, and Personal layouts.

## 2026-12-12 — Terminal progress in chat portals

- Discord 1.0.13, Matrix 1.0.8, and Telegram 1.0.7 update a single live Terminal
  status while a task runs and show the final reply when it finishes.
- IRC 1.0.4 sends one Terminal start notice and then the final reply.

## 2026-11-19 — Meshtastic Core 0.3.6

- Start an explicit 10-second discovery window when the user scans for radios;
  use Tater 3.0.5's bounded Bluetooth discovery API instead of background room
  presence observations. Require compatible on-demand proxy firmware.
- Use generic satellite Bluetooth labels for Native ESP32, Echo, ThirdReality,
  and supported Linux proxies. Preserve transport IDs, saved satellite/radio
  selections, bond keys, chat history, and the compatibility bridge transport.
- Keep existing active radio connections open when discovery stops. Older Tater
  versions show a clear upgrade message when discovery is requested.

Requires Tater 3.0.5 (build 229) for satellite discovery. Pairing and physical
connection/reconnect/voice coexistence testing remain pending.

## 2026-11-18 — Music Core 3.6.6

Adds the Music workspace support used by Tater 3.0.2:

- Browse albums, artists, genres, and paginated song search without interrupting
  playback. Play a specific catalog track or the displayed selection.
- Match category selections exactly, keeping similarly named album editions
  separate, and order multi-disc albums by disc and track number.
- Publish playback progress, seek availability, repeat state, recent listening,
  and playback warnings for the persistent player.
- Show stereo pairs as one destination with two named left/right speakers.

Existing settings, playback routes, sync tests, recommendations, voice tools, and
legacy UI actions remain available. Update Tater to 3.0.2 for the new workspace;
older Tater versions can continue using the existing Music Core interface.

## 2026-11-16 — Awareness Core 4.12.10

Removed the Cameras, Doorbells, Sensors, and List View toggles from Awareness
event history. All event types now appear together in the regular timeline cards
with their descriptions and media previews. Previously saved filter and list
view choices no longer hide events or suppress previews. Monitoring settings,
notifications, and event pagination are unchanged.

## 2026-11-15 — Library first Core workspaces

All twelve Cores now publish the screen metadata used by Tater 3.0.1's focused
workspaces. Update Tater and your installed Cores for the complete visual refresh.
Existing Core behavior, settings, tool descriptions, and action handlers are
unchanged; older apps can continue using the existing UI contract.

| Core | Previous version | New version | Workspace changes |
| --- | --- | --- | --- |
| AI Task Scheduler | 1.2.6 | 1.2.7 | Task list, schedule and delivery details, explicit task editor |
| Automation | 1.6.5 | 1.6.6 | Rule details, run timeline, trigger/condition/action/audio editor |
| Awareness | 4.12.8 | 4.12.9 | Event timeline, media previews, monitored source details |
| Environment | 1.6.4 | 1.6.5 | Current conditions, room readings, forecasts, source context |
| Guardian | 1.3.14 | 1.3.15 | Network briefings, device review, change timeline |
| Memory | 1.1.4 | 1.1.5 | Remembered context, people, insights, data management |
| Meshtastic | 0.3.4 | 0.3.5 | Radio context, node details, pairing views |
| Music | 3.6.4 | 3.6.5 | Library, playlist, recommendation screen metadata |
| Personal | 1.0.59 | 1.0.60 | Agenda, personal context, account details, cleanup views |
| Reachy | 1.2.7 | 1.2.8 | Per-device behavior workspace and existing control groups |
| RSS | 1.0.13 | 1.0.14 | Feed details, destinations, explicit feed editor |
| Tater Tube | 1.5.3 | 1.5.4 | Media context, pick cards, viewing history |

The Core manifest includes the new versions and refreshed file checksums.
Workspace metadata tests validate the screen recipes and manifest records.
