# Changelog

## 0.2.15

- Add a persistent Home Assistant notification for confirmed M1S player and group switch assignment problems. It identifies each affected hub, the field, the saved ID when available, and the reason. A verified alternative is shown when possible.
- Recheck changes before notifying, update a single alert, and clear it automatically after recovery. Keep notifications independent of Android and the audio session.

## 0.2.14

- Keep MP Group available when an individual player is unchecked in the web editor. After receiving audio, temporarily remove only unchecked members that HA had selected. Confirm their exclusion before startup gain changes and playback.
- Restore only changes made by this session after a verified stop. Handle partial failure, disconnection and restart, and respect manual switch changes, priority sounds and new sources. The group still needs at least one eligible member.

## 0.2.13

- Add an optional media player entity field next to each hub's group switch. Keep automatic discovery for a single registered player and let the administrator resolve multiple candidates explicitly.
- Verify each assignment against the hub's M1S integration entry. Reject stale or foreign destinations, use the selected entity for individual playback and per-member volume, and preserve existing names, exclusions and group switches.

## 0.2.12

- Add an optional group switch field for each individual hub in the M1S Cast web editor. The receiver can also detect renamed group switches using the M1S integration entry, original switch name and icon.
- Check the assignment before startup volume changes. A missing, ambiguous or mismatched switch blocks individual playback on a selected member. A hub already outside MP Group stays outside.
- Confirm exclusion twice, 300 ms apart, before starting the individual stream. Recheck ownership before restoring a renamed switch after Stop or recovery.

## 0.2.11

- Temporarily remove every selected individual hub from MP Group before playback, including idle members. Wait for HA to confirm removal. A hub already outside the group receives no membership command.
- Restore only the membership changed by AriaCast after verified playback ends, including Stop, lost senders and HA-side stops. Allow for delayed stop updates and respect manual switch changes, priority sounds and new sources.

## 0.2.10

- Recognize an individual cast outside MP Group when its exact URL and intent generation match, HA reports the correct player and its FFmpeg reader is attached. Respect unavailable players, priority sounds and new sources.
- Handle fast switches, including a return to the first player while its Stop is still propagating. A recent stop can trigger read-only state checks for the same phone. The receiver never issues duplicate play commands.
- Verify stale individual markers against idle, excluded HA players with expired local Cast URLs before allowing a group start.
- Leave ordinary idle and excluded players in their original selection. Temporarily release a selected player waiting for synchronization or an approved member of a live group, and verify its return after playback. Honor manual switch changes.

## 0.2.9

- Manage M1S names and the Active checkbox from the Home Assistant ingress page. Save settings by integration entry and enforce exclusions for both the player list and playback, including old clients.
- Keep HA membership unchanged. Block a group containing a manually disabled hub. Allow a healthy subset when HA confirms temporary offline or priority audio states. Scope partial group gain to active receivers.
- Wait briefly for HA ownership diagnostics and require a new availability check after a failed start. Never retry playback automatically or stop a different source.
- Add opt-in safe startup for M1S Cast phones on a trusted LAN. The control maximum remains independent of the startup ceiling.

## 0.2.8

- Start the same free player again after exiting M1S Cast, even if its remembered volume exceeds the startup cap. Require the configured sender, a fresh matching preflight, incoming PCM and a verified volume reduction before playback.
- Check selected group members individually and keep quiet levels from being raised at startup. Keep live source replacement subject to explicit approval and the existing volume limit.
- Handle a lost sender during startup or a stream timeout without leaving an owned source behind. Add the gold M1S Cast icon and logo.

## 0.2.7

- Recognize the same expired group while HA is retrying prefill, with zero streamed sequence, no ready members, and all selected members waiting. Never permanently lock the receiver for a rejected request before issuing a playback command.

## 0.2.6

- Recover the verified expired AriaCast group after Home Assistant resets its watchdog attempt counter to zero. All source, membership and safety checks remain required.

## 0.2.5

- Release a confirmed owned source on sender disconnect after fresh ownership checks. Recover the failed, empty AriaCast group after a disconnected sender, including a request for an individual member. Preserve protections for all other sources.

## 0.2.4

- Advertise a persistent receiver identity during discovery and expose stable router IDs in the player list for per-HA display preferences.

## 0.2.3

- Report live group membership from the verified router diagnostics in the player list for the Gold Edition connection lines.

## 0.2.2

- Recover an expired single-use AriaCast source after sender disconnect when Home Assistant reports buffering and source_unavailable. Revalidate the exact source and intent generation before starting playback.

## 0.2.1

- Allow an individually stopped hub to start again while an idle group retains a waiting-for-sync marker.
- Allow the next explicitly requested cast immediately after a confirmed explicit stop, while keeping the cooldown for unexpected disconnects.
- Keep the stop session reserved until the HA stop service has completed.

## 0.2.0

- Discover verified individual M1S media players and MP Group.
- Allow an individually authorized source replacement of one group member while protecting priority sounds and other playback.
- Control the volume or stop the active selected destination using the session authorization and fresh ownership checks.

## 0.1.4

- Use the existing M1S integration single-client Cast URL format to exclude ICY metadata probes.
- Permit only FFmpeg's decoder to claim the unique audio stream.

## 0.1.3

- Allow an explicitly confirmed replacement of an intact playing M1S group.
- Bind a single-use, short-lived authorization to the selected source, media intent, sender IP and cohort.
- Preserve the occupied-player refusal for sessions without authorization.

## 0.1.2

- Add read-only availability preflight for M1S Cast before Android capture.
- Return the reason for rejected WebSocket sessions.

## 0.1.1

- Preserve the Supervisor environment when launching Node under the HA base image.

## 0.1.0

- Initial experimental independent receiver.
- UDP discovery, WebSocket PCM and statistics, temporary HTTP Matroska stream.
- Conservative Home Assistant group availability and ownership checks.
