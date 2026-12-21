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

## M1S Cast destinations and volume

Use the player selector in M1S Cast to choose MP Group or one individual M1S speaker. The receiver discovers members from the integration registration and the group diagnostics. For a selected member of a playing group, explicit approval allows the integration to detach only that member and retain the other group receivers. For the selected individual already playing another source, approval is bound to that individual source. Other sources and priority audio remain protected. The group destination follows the original group checks.

Volume controls apply to the currently owned cast destination. The default control maximum is 10% (max_control_volume=0.10). This configurable ceiling is independent of max_start_volume. Use the Android slider while a cast owns its destination.

With sender_ip configured, M1S Cast 0.3.6 can restart a free player even if its remembered volume is above max_start_volume. The receiver only lowers volume after a matching availability check and the first audio frame. It rechecks the source, intent, player identity and volume before making changes and confirms the result before playback. The lower volume remains in HA. An unconfirmed change cancels startup.

When starting a free group, the receiver also checks the selected individual levels. If the group level is safe, only the louder members are capped. If the group level is too high, the new group level cannot exceed the quietest selected member. A zero level can therefore start the group silently. These adjustments never apply to a live external source.

M1S Cast saves and sets only Android STREAM_MUSIC to zero when it detects capturable media, then confirms audio is still available at zero before requesting HA playback. It restores the prior level on stop or recoverable failure. If Android process termination prevents cleanup, opening the app again restores a still-zero saved stream. Device-specific capture at media volume zero needs physical testing.

## Conflict protection

M1S Cast can query /availability before Android capture. Busy and unavailable groups are refused without issuing a media service command. Raw AriaCast audio sessions still undergo the two checks and existing lock protection.

With allow_takeover enabled and an explicit sender_ip, M1S Cast 0.1.2 offers an authorization dialog for a healthy playing group. The authorization expires after 90 seconds, is single use, and is bound to the exact source, media intent generation, selected members and sender IP. The app must present it on the audio connection. Only after PCM arrives and fresh HA checks confirm the same group source will the receiver call play_media. The existing integration performs the group source transition. Individual playback, priority sounds, missing members and excessive volume remain protected. Canceling leaves the current source playing.

Two successive HA checks precede playback. The receiver checks the current URL and intent generation while streaming. Loss of ownership during monitoring closes the stream and locks the receiver until it is restarted.

An explicit stop, sender disconnect or timeout releases playback only after ownership checks. A failed, expired AriaCast stream can be recovered on a fresh play request. HA state checks and service calls are separate requests, so simultaneous external commands can race. Metadata POST is accepted without changing the HA title.

## Local regression tests

With Node and FFmpeg installed, run `npm ci`, `node test.mjs`, `node test-destinations.mjs` and `node test-safe-start.mjs`. These tests use a simulated HA endpoint and local network sockets.
