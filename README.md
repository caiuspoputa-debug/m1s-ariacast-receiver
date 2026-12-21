# M1S AriaCast Receiver

Experimental independent Home Assistant add-on for streaming Android audio over AriaCast to the Aqara M1S Media Group. Version 0.1.0 is a development preview validated with a simulated Home Assistant endpoint and FFmpeg on a PC. Actual Android, HA Supervisor image build, and physical M1S playback remain to be verified.

Add this repository to the Home Assistant app store:

https://github.com/caiuspoputa-debug/m1s-ariacast-receiver

Install M1S AriaCast Receiver and read the Documentation tab before starting it. Set the HA host's LAN IPv4 address and the phone's IPv4 address. The app starts only on request, uses its own ports and processes, and accepts a single audio sender.

For protocol details see https://github.com/AriaCast/AriaCast-Protocol-Spec.
