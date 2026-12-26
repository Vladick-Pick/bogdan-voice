#!/bin/sh
set -eu
cd /opt/bogdan-voice/kit
umask 077
export DISPLAY=:99 XAUTHORITY=/run/bogdan-voice/Xauthority
export PULSE_SERVER=unix:/run/bogdan-voice/pulse.sock PULSE_SOURCE=bogdan_mic PULSE_SINK=bogdan_output
children=''
trap 'kill $children 2>/dev/null || true; wait || true' EXIT
trap 'exit 0' TERM INT
# Xauthority also protects Linux abstract X sockets outside the private /tmp.
/usr/bin/node -e 'console.log("add :99 . "+require("node:crypto").randomBytes(16).toString("hex"))' | /usr/bin/xauth -q -f "$XAUTHORITY" source -
/usr/bin/Xvfb :99 -screen 0 1440x900x24 -nolisten tcp -auth "$XAUTHORITY" & children="$children $!"
/usr/bin/pulseaudio --daemonize=no --use-pid-file=no --exit-idle-time=-1 --disallow-exit --file=/opt/bogdan-voice/pulse.pa -n & children="$children $!"
attempt=0
until /usr/bin/pactl info >/dev/null 2>&1 && [ -S /tmp/.X11-unix/X99 ]; do
  attempt=$((attempt+1)); [ "$attempt" -lt 30 ] || exit 1; sleep 1
done
/usr/bin/node scripts/start.mjs & children="$children $!"
/usr/bin/google-chrome-stable --user-data-dir=/var/lib/bogdan-voice/profile --no-first-run --disable-dev-shm-usage --disable-gpu --no-default-browser-check "$(/usr/bin/node --input-type=module -e 'import { readPairing, validateDotUrl } from "./scripts/configuration.mjs"; console.log(validateDotUrl(readPairing().dotUrl))')" & children="$children $!"
# POSIX wait does not fail when a single child exits; fail closed on any exit.
while :; do
  for child in $children; do kill -0 "$child" 2>/dev/null || exit 1; done
  sleep 2
done
