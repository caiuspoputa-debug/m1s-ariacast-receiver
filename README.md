<img src="m1s_ariacast_receiver/icon.png" width="80" alt="M1S Cast">

# M1S AriaCast Receiver

Independent Home Assistant add-on for streaming Android audio via AriaCast to an individual Aqara M1S player or the M1S Media Group. See the [configuration guide](m1s_ariacast_receiver/DOCS.md) for volume limits and playback protection.

## M1S Cast for Android

**[Download M1S Cast 0.3.10 (APK)](https://github.com/caiuspoputa-debug/m1s-ariacast-receiver/releases/download/android-v0.3.10/M1S-Cast-0.3.10.apk)** · Android 10 or later · [Release notes](https://github.com/caiuspoputa-debug/m1s-ariacast-receiver/releases/tag/android-v0.3.10) · [SHA-256](https://github.com/caiuspoputa-debug/m1s-ariacast-receiver/releases/download/android-v0.3.10/M1S-Cast-0.3.10.apk.sha256)

Install the APK on your phone or tablet. Connect to the same Wi-Fi network as your receiver, then select AUTO or enter the Home Assistant LAN address in M1S Cast. If you configured `sender_ip`, use the authorized device.

## Home Assistant add-on

Add this repository to the Home Assistant app store.

https://github.com/caiuspoputa-debug/m1s-ariacast-receiver

Install M1S AriaCast Receiver and read the Documentation tab before starting it. Set the HA host's LAN IPv4 address and the phone's IPv4 address. The app starts only on request, uses its own ports and processes, and accepts a single audio sender.

For protocol details see https://github.com/AriaCast/AriaCast-Protocol-Spec.
