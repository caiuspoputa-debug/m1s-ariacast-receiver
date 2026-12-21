# M1S AriaCast Receiver

Development preview for Aqara M1S Zigbee Router integration 0.37.43 and its MP Group contract.

## Configuration and first test

- Set stream_host to the LAN IPv4 address of your Home Assistant host.
- Set sender_ip to the Android phone's IPv4 address. An empty sender_ip allows the same /24 network.
- Set target_entity to the M1S Media Group entity, default media_player.m1s_media_group.
- The default startup ceiling is 3% (max_start_volume=0.03). Use a free player at a low volume for the first test.
- Start the add-on manually and select M1S AriaCast in Android. Test with a short clip while all selected members are idle and available.
- Disconnect the sender, inspect the add-on log, and check that the group returns to idle. The M1S integration may retry an ended stream. If this happens, verify the current source in HA and manually stop only the AriaCast stream.

Keep UDP 12888 and TCP 12889 inside the trusted LAN.

## Names, exclusions and entity assignments

Open the add-on web UI in Home Assistant. The editor uses [Supervisor ingress](https://contributors.home-assistant.io/apps/guides/ingress/) and is separate from the audio API. The MP badge identifies media players. Enter the desired name, or clear the field for the HA name. Save while no cast is connected, then refresh the Android list. A local alias already set in Android overrides the shared name until cleared on that device.

Uncheck **Activ** to hide an individual and reject playback on it, even from a cached list. Preferences are stored in the add-on data directory by HA integration entry. The central group has its own **Activ** checkbox. Saving the form leaves HA membership unchanged.

On a group cast, AriaCast temporarily removes unchecked hubs that were selected in HA. It validates their player and switch assignments before the first change. Once audio arrives it waits for HA to confirm each exclusion and checks the full set again before adjusting volume or starting group playback. Members already outside the group are left alone. There must be at least one eligible checked member. A missing switch, a protected hub that cannot be detached safely or an unconfirmed exclusion cancels startup. The receiver attempts to undo only the changes it can verify.

After Stop, disconnection or the end of playback in HA, AriaCast checks the original switch timestamps and waits for safe restoration. Changing a switch manually takes precedence. If another source has taken over, restoration can be deferred. Check the log for pending returns. External HA commands can race the periodic checks. For permanent exclusion across all audio sources also remove the hub from MP Group in HA.

Offline, unavailable and priority-sound destinations disappear from the Android list until available. For a temporary offline or priority state, the HA integration can play on its remaining eligible members and rejoin a recovered hub. The receiver checks the reported membership and refuses ambiguous states. Partial group volume applies only to verified active receivers, so the HA master level can differ from the app. A high master volume on a partial group prevents startup because lowering the master would also affect protected members.

### Individual media player entities

In the add-on web UI, find the hub and its **Entitate media player** field. Leave it empty to follow a single registered M1S player automatically, even if its HA entity ID changes. If more than one candidate exists, choose the correct player from the list. You can also type a full ID such as **media_player.terasa**, the short ID **terasa** or an exact unique HA display name. Choose **Salvează** while no cast is connected and refresh the Android list. The individual player and group switch may have completely different names.

AriaCast stores a manual assignment by hub. It only accepts a compatible media player registered under that same M1S integration entry. An invalid or missing manual ID keeps that individual player out of the Android list until corrected. Clear the manual field and save to return to automatic selection. If no compatible player is listed, check that its entity is enabled in HA, then use **Reîncarcă**. Recreating a hub in HA can change its integration entry and require a new mapping.

This setting only selects an existing entity for AriaCast. It does not rename HA entities, create players, or edit the HA group. The central group still uses **target_entity**. Use **Activ** for exclusions.

### Group switches

In the add-on web UI, find the individual player and its **Comutator de grup** field. Leave it empty for automatic detection. A grey ID shows the detected switch. The group itself has no such field.

To pick a switch manually, select it from the suggestions or type its full entity ID (for example **switch.grup_baie**), short ID (**grup_baie**) or exact, unique HA display name. Choose **Salvează** while no cast is connected. The mapping applies immediately and survives restarts. Clearing the field and saving restores automatic selection.

Only group switches registered under the same Aqara M1S integration entry as the player are eligible. Automatic selection recognizes the standard entity ID or the original Include in M1S Media Group name with the speaker-multiple icon. A manually selected switch must still have a recognizable group ID, name or icon. A missing or reassigned manual ID blocks individual startup on a selected member until corrected. Check that the switch is enabled in HA and use **Reîncarcă** after changing HA entities. Saving the form never toggles a switch.

### Automatic assignment warnings

While the add-on is running, check **Notifications** in Home Assistant for **M1S AriaCast · Verifică entitățile**. The first check starts about 10 seconds after startup. AriaCast checks again after saving settings and about once a minute. Changes require a second reading 15 seconds later. The monitor works with the Android app closed.

One [persistent notification](https://www.home-assistant.io/integrations/persistent_notification/) groups problems by hub. It shows the room, local address, affected field and problem. A moved ID can identify the other hub. A missing, ambiguous or incompatible player, an unrecognized membership switch or a switch state inconsistent with MP Group can trigger the warning. Different display names are fine. Open **M1S Cast**, check the IDs for those hubs and save the corrections. The notification updates when the confirmed problem list changes and clears once the checks succeed.

Offline or priority-sound hubs and switches under temporary AriaCast control are skipped during the affected checks. Unchecked hubs still selected in HA are checked because they may need to leave MP Group. An unchecked hub already outside the group is ignored. The monitor reads the registry and HA states. It never changes player settings, membership, volume or playback. It sends no Android push messages.

## M1S Cast destinations and volume

Use the player selector in M1S Cast to choose MP Group or one individual M1S speaker. The receiver discovers members from the integration registration and the group diagnostics. For a selected member of a playing group, explicit approval allows the integration to detach only that member and retain the other group receivers. For the selected individual already playing another source, approval is bound to that individual source. Other sources and priority audio remain protected. The group destination follows the original group checks.

Volume controls apply to the currently owned cast destination. The default control maximum is 10% (max_control_volume=0.10). This configurable ceiling is independent of max_start_volume. Use the Android slider while a cast owns its destination.

With sender_ip configured, M1S Cast 0.3.6 or newer can restart a free player even if its remembered volume is above max_start_volume. To allow this on a trusted local /24 with sender_ip empty, enable allow_lan_safe_start. Any permitted client can start a free destination and adjust its own session up to the configured ceiling. Device identifiers correlate requests and do not authenticate users. Source takeover always requires a pinned sender. The receiver only lowers volume after a matching sender address, device ID, availability check and first audio frame. It rechecks the source, intent, player identity and volume before making changes and confirms the result before playback. The lower volume remains in HA. An unconfirmed change cancels startup.

When starting a free group, the receiver also checks the selected individual levels. If the group level is safe, only the louder members are capped. If the group level is too high, the new group level cannot exceed the quietest selected member. A zero level can therefore start the group silently. These adjustments never apply to a live external source.

M1S Cast saves and sets only Android STREAM_MUSIC to zero when it detects capturable media, then confirms audio is still available at zero before requesting HA playback. It restores the prior level on stop or recoverable failure. If Android process termination prevents cleanup, opening the app again restores a still-zero saved stream. Device-specific capture at media volume zero needs physical testing.

## Conflict protection

After the first PCM frame, the receiver checks whether the chosen individual player belongs to MP Group. For a selected member, even an idle one, it turns off the matching **Include in M1S Media Group** switch and waits for HA to confirm the hub has left before starting playback. An active group still requires authorization. A hub already outside the group stays outside and receives no membership commands. Discovery and connection alone leave the selection unchanged.

The receiver records its own switch change in the add-on data directory. After Stop, disconnection or a confirmed end of playback in HA, it checks the switch timestamp, source, player and group before restoring membership. A manual switch change takes precedence. Recovery is deferred when a priority sound, missing diagnostics or an unavailable hub prevents a safe return. A new individual source keeps control. Check the log and HA membership if the switch was renamed, HA restarted mid-transfer or control of a switch could not be confirmed. Independent HA automations can also change the selection.

When rapidly switching destinations, the receiver can recheck a recently stopped stream for up to 2.2 seconds while HA catches up. After removing a selected hub, the receiver verifies its switch and exclusion again after 300 ms before sending the play command. A hub already outside the group skips this delay. The receiver will not replace another sender's stream based on timing. An excluded player can only be confirmed outside the group with a matching URL, intent generation, active HA decoder connection and consistent membership diagnostics.

M1S Cast can query /availability before Android capture. Busy and unavailable groups are refused without issuing a media service command. Raw AriaCast audio sessions still undergo the two checks and cannot authorize a volume reduction.

With allow_takeover enabled and an explicit sender_ip, M1S Cast 0.1.2 offers an authorization dialog for a healthy playing group. The authorization expires after 90 seconds, is single use, and is bound to the exact source, media intent generation, selected members and sender IP. The app must present it on the audio connection. Only after PCM arrives and fresh HA checks confirm the same group source will the receiver call play_media. The existing integration performs the group source transition. Individual playback, priority sounds, missing members and excessive volume remain protected. Canceling leaves the current source playing.

Two successive HA checks precede playback. The receiver waits briefly for the player and its group diagnostics to agree. Loss of ownership closes the stream. After a cooldown a new availability check is required. Only the exact URL and intent generation can authorize controls.

An explicit stop, sender disconnect or timeout releases playback only after ownership checks. A failed, expired AriaCast stream can be recovered on a fresh play request. HA state checks and service calls are separate requests, so simultaneous external commands can race. Metadata POST is accepted without changing the HA title.

## Local regression tests

With Node and FFmpeg installed, run `npm ci`, `node test.mjs`, `node test-destinations.mjs`, `node test-safe-start.mjs`, `node test-transfer.mjs` and `node test-assignment-alerts.mjs`. These tests use a simulated HA endpoint and local network sockets.
