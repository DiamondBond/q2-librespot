#!/bin/sh
# Installed as run in the app folder: Spotify as a Q2 Pod card app (Q2 Pod 2.0.2 and later, whose
# patch/addon.c runs it from Streaming's Spotify row and stops it with a TERM to the loop's pid in
# /tmp/q2-librespot). librespot restarts after a failure, waiting 5 s and doubling to a minute; its
# exit 0, after five idle minutes, ends the loop. .cache-size ("4096M") caps the audio cache, 2G
# when it is missing or malformed, and .quality (96, 160 or 320; 320 by default) is the bitrate in
# kbit/s, both read at each start. The first run moves the login, the downloads and those two
# files from .spotify, where Q2 Pod 2.0.1 and older kept Spotify, and deletes that folder.
cd "${Q2_APP_DIR:-$(dirname "$0")}" || exit 1
pid=/tmp/q2-librespot
[ -f $pid ] && kill -0 "$(cat $pid)" 2> /dev/null && exit 0
old=/mnt/mmc/.spotify
if [ -d "$old" ] && [ ! -e cache ]; then
    for f in cache .cache-size .quality; do
        [ -e "$old/$f" ] && mv "$old/$f" .
    done
    if [ ! -e "$old/cache" ] && [ ! -e "$old/.cache-size" ] && [ ! -e "$old/.quality" ]; then
        rm -rf "$old"
    fi
fi
(
    child=
    trap '[ -n "$child" ] && kill $child 2> /dev/null && wait $child; rm -f $pid /tmp/q2-librespot.state; exit 0' TERM INT
    wait=5
    while :; do
        start=$(date +%s)
        limit=$(cat .cache-size 2> /dev/null)
        case $limit in '' | [!0-9]* | *[!0-9KMG]* | *[KMG]?*) limit=2G ;; esac
        q=$(cat .quality 2> /dev/null)
        case $q in 96 | 160 | 320) ;; *) q=320 ;; esac
        rm -rf /tmp/q2-librespot.tmp ./tmp
        ./q2-librespot --card-app -n Q2 -b "$q" --cache ./cache --cache-size-limit "$limit" \
            --tmp /tmp/q2-librespot.tmp --tmp-fallback ./tmp \
            --backend subprocess --device "/bin/sh ./aplay.sh" \
            --volume-ctrl fixed --initial-volume 100 \
            --control-socket /tmp/q2-librespot.sock --status-file /tmp/q2-librespot.state \
            --browse-socket /tmp/q2-librespot.browse.sock 2>> ./spot.log &
        child=$!
        wait $child
        code=$?
        child=
        echo "exit $code $(date)" >> ./spot.log
        [ $code = 0 ] && break
        if [ $(($(date +%s) - start)) -gt 60 ]; then wait=5; elif [ $wait -lt 60 ]; then wait=$((wait * 2)); fi
        [ $wait -le 60 ] || wait=60
        sleep $wait &
        wait $! # a TERM ends the wait at once
    done
    rm -f $pid /tmp/q2-librespot.state
) < /dev/null > /dev/null 2>&1 &
echo $! > $pid
exit 0
