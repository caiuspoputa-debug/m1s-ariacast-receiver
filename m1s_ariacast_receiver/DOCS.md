# M1S AriaCast Receiver 0.1.0

Development preview for Aqara M1S Zigbee Router integration 0.37.43 and its MP Group contract.

## Configuration and first test

- Set stream_host to the LAN IPv4 address of your Home Assistant host.
- Set sender_ip to the Android phone's IPv4 address. An empty sender_ip allows the same /24 network.
- Set target_entity to the M1S Media Group entity, default media_player.m1s_media_group.
- The receiver checks the existing group volume, default maximum 0.03. Set a very low volume on a free group before testing.
- Start the add-on manually and select M1S AriaCast in Android. Test with a short clip while all selected members are idle and available.
- Disconnect the sender, inspect the add-on log, and check that the group returns to idle. The M1S integration may retry an ended stream. If this happens, verify the current source in HA and manually stop only the AriaCast stream.

Ports: UDP 12888, TCP 12889. Do not expose these ports outside the trusted LAN.

## M1S Cast 0.2.0 destinations and volume

Use the player selector in M1S Cast to choose MP Group or one individual M1S speaker. The receiver discovers members from the integration registration and the group diagnostics. For a selected member of a playing group, explicit approval allows the integration to detach only that member and retain the other group receivers. For the selected individual already playing another source, approval is bound to that individual source. Other sources and priority audio remain protected. The group destination follows the original group checks.

Volume controls apply to the currently owned cast destination. The initial maximum is 10% (max_control_volume=0.10); this configurable ceiling is independent of the existing max_start_volume safety check. Use the Android slider while a cast owns its destination. Explicit stop checks current session ownership immediately before calling media_stop.

M1S Cast saves and sets only Android STREAM_MUSIC to zero when it detects capturable media, then confirms audio is still available at zero before requesting HA playback. It restores the prior level on stop or recoverable failure. If Android process termination prevents cleanup, opening the app again restores a still-zero saved stream. Device-specific capture at media volume zero needs physical testing.

## Conflict protection

M1S Cast can query /availability before Android capture. Busy and unavailable groups are refused without issuing a media service command. Raw AriaCast audio sessions still undergo the two checks and existing lock protection.

With allow_takeover enabled and an explicit sender_ip, M1S Cast 0.1.2 offers an authorization dialog for a healthy playing group. The authorization expires after 90 seconds, is single use, and is bound to the exact source, media intent generation, selected members and sender IP. The app must present it on the audio connection. Only after PCM arrives and fresh HA checks confirm the same group source will the receiver call play_media. The existing integration performs the group source transition. Individual playback, priority sounds, missing members and excessive volume remain protected. Canceling leaves the current source playing.

Two successive HA checks precede the single play_media call, which is triggered by PCM frames. The receiver refuses unavailable, occupied or uncertain groups, unavailable members, individual playback or priority sound, and excessive volume. It checks the current URL and intent generation while streaming. Loss of ownership closes the stream and locks the receiver until it is restarted.

No stop or volume HA services are sent by the receiver. The stream ends by EOF. HA REST state checks and play_media are separate requests, so simultaneous external play commands can race. Full atomic conflict guarantees require an integration-level conditional service. Metadata POST is accepted without changing the HA title.

## Test status

Eight local scenarios have passed: discovery and complete PCM conversion, busy group, individual playback, offline member, excessive volume, unknown state, disconnect during HA check, and takeover. Run npm ci then node test.mjs with Node and FFmpeg installed. Container build, Android broadcast, group EOF behavior and physical playback remain unverified.
