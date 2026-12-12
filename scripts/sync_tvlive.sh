#!/usr/bin/env bash
# Publish the split M3U files from a single GitHub revision and refresh XMLTV.
set -euo pipefail

ENV_FILE="/home/ubuntu/.hermes/.env"
if [[ -f "$ENV_FILE" ]]; then
    set -a
    source "$ENV_FILE"
    set +a
fi
export GITHUB_TOKEN

DEST_DIR="/srv/tvlive"
LOG="/home/ubuntu/iptv-epg/tvlive_sync.log"
REPO="Shincyann128/iptv"
EPG_REPO="Shincyann128/iptv-epg"

# The scheduled run, livecam updates, and sports refresh share this publisher.
exec 9>"$LOG.lock"
flock -w 60 9
exec >>"$LOG" 2>&1

stage=$(mktemp -d "$DEST_DIR/.tvlive-sync.XXXXXX")
trap 'rm -rf -- "$stage"' EXIT

marker() {
    local name=$1 sha=$2
    if [[ ! -f "$DEST_DIR/$name.sha" ]] || [[ $(<"$DEST_DIR/$name.sha") != "$sha" ]]; then
        printf '%s\n' "$sha" >"$stage/$name.sha"
        chmod 664 "$stage/$name.sha"
        mv -fT -- "$stage/$name.sha" "$DEST_DIR/$name.sha"
    fi
}

same_blob() {
    local path=$1 sha=$2
    [[ -f "$path" ]] && [[ $(git hash-object -- "$path") == "$sha" ]]
}

valid_m3u() {
    # Older channel files can be headerless, but every record must have an address.
    LC_ALL=C awk '
        NR == 1 { sub(/^\357\273\277/, "") }
        { sub(/\r$/, ""); sub(/^[ \t]+/, ""); sub(/[ \t]+$/, "") }
        /^#EXTINF:/ {
            if (pending) invalid = 1
            pending = 1
            next
        }
        /^#/ || /^$/ { next }
        {
            if ($0 !~ /^[[:alpha:]][[:alnum:]+.-]*:\/\/[^ \t]/) invalid = 1
            else if (pending) records++
            pending = 0
        }
        END { exit (invalid || pending || records < 1) ? 1 : 0 }
    ' "$1"
}

echo "=== $(date '+%Y-%m-%d %H:%M:%S') ==="
sync_playlists() {
    revision=$(gh api "repos/$REPO/git/ref/heads/main" --jq '.object.sha')
    [[ "$revision" =~ ^[0-9a-f]{40}$ ]]
    listing=$(gh api "repos/$REPO/contents?ref=$revision" \
        --jq '.[] | select(.type=="file" and (.name | endswith(".m3u")) and .name!="myself.m3u") | [.name,.sha] | @tsv')
    [[ -n "$listing" ]]
    echo "M3U revision $revision"

    declare -A blobs
    names=()
    updates=()
    skipped=0
    while IFS=$'\t' read -r remote_name blob; do
        [[ "$blob" =~ ^[0-9a-f]{40}$ ]]
        name=$(printf '%s' "$remote_name" | tr '[:upper:] ' '[:lower:]-')
        if [[ -z "$name" || "$name" == .* || "$name" == */* || -n "${blobs[$name]+set}" ]]; then
            echo "ERROR: invalid or duplicate publication name $remote_name"
            exit 1
        fi
        names+=("$name")
        blobs[$name]=$blob

        if same_blob "$DEST_DIR/$name" "$blob"; then
            skipped=$((skipped + 1))
            continue
        fi

        gh api "repos/$REPO/git/blobs/$blob" --jq '.content' | base64 -d >"$stage/$name"
        if ! same_blob "$stage/$name" "$blob" || ! valid_m3u "$stage/$name"; then
            echo "ERROR: failed verification for $remote_name"
            exit 1
        fi
        chmod 664 "$stage/$name"
        updates+=("$name")
    done <<<"$listing"

    for name in "${updates[@]}"; do
        mv -fT -- "$stage/$name" "$DEST_DIR/$name"
        echo "OK: $name ($(wc -c <"$DEST_DIR/$name") bytes)"
    done
    for name in "${names[@]}"; do
        marker "$name" "${blobs[$name]}"
    done
    echo "M3U: ${#updates[@]} updated, $skipped unchanged"
}

if [[ ${1:-} != --epg-only ]]; then sync_playlists; fi

# Resolve both public representations at a single immutable Git revision.
epg_revision=$(gh api "repos/$EPG_REPO/git/ref/heads/main" --jq '.object.sha')
[[ "$epg_revision" =~ ^[0-9a-f]{40}$ ]]
epg_listing=$(gh api "repos/$EPG_REPO/contents/epg?ref=$epg_revision" \
    --jq '.[] | select(.type=="file" and (.name=="epg.xml" or .name=="epg.xml.gz")) | [.name,.sha,.size] | @tsv')
epg_names=(epg.xml epg.xml.gz)
declare -A epg_blobs epg_sizes
while IFS=$'\t' read -r name blob size extra; do
    if [[ "$name" != epg.xml && "$name" != epg.xml.gz ]] ||
       [[ ! "$blob" =~ ^[0-9a-f]{40}$ || ! "$size" =~ ^[1-9][0-9]*$ || -n "$extra" || -n "${epg_blobs[$name]+seen}" ]]; then
        echo "ERROR: invalid EPG listing"
        exit 1
    fi
    epg_blobs[$name]=$blob
    epg_sizes[$name]=$size
done <<<"$epg_listing"
[[ ${#epg_blobs[@]} == 2 ]] || { echo "ERROR: incomplete EPG listing"; exit 1; }

epg_changes=()
for name in "${epg_names[@]}"; do
    for path in "$DEST_DIR/$name" "$DEST_DIR/$name.sha"; do
        [[ ! -L "$path" && ( ! -e "$path" || -f "$path" ) ]] ||
            { echo "ERROR: expected ordinary EPG files"; exit 1; }
    done
    if ! same_blob "$DEST_DIR/$name" "${epg_blobs[$name]}"; then epg_changes+=("$name"); fi
    if [[ ! -f "$DEST_DIR/$name.sha" || $(<"$DEST_DIR/$name.sha") != "${epg_blobs[$name]}" ]]; then
        printf '%s\n' "${epg_blobs[$name]}" >"$stage/$name.sha"
        chmod 664 "$stage/$name.sha"
        epg_changes+=("$name.sha")
    fi
done

if (( ${#epg_changes[@]} )); then
    epg_gz="$DEST_DIR/epg.xml.gz"
    for name in "${epg_changes[@]}"; do
        if [[ "$name" == epg.xml.gz ]]; then
            epg_gz="$stage/epg.xml.gz"
            curl -fsSL --max-time 60 "https://raw.githubusercontent.com/$EPG_REPO/$epg_revision/epg/epg.xml.gz" -o "$epg_gz"
            same_blob "$epg_gz" "${epg_blobs[epg.xml.gz]}" || { echo "ERROR: EPG gzip blob mismatch"; exit 1; }
            chmod 664 "$epg_gz"
        fi
    done
    # Decode the exact compressed blob once, checking its CRC, XML and GitHub's independent plain length/hash.
    python3 - "$epg_gz" "$stage/epg.xml" "${epg_sizes[epg.xml]}" <<'PYGUIDE'
import gzip
import sys
from xml.parsers import expat

source, target, length = sys.argv[1:]
size = int(length)
written = 0
parser = expat.ParserCreate()
tags = set()
def start(name, attrs):
    if not tags and name != "tv":
        raise ValueError("EPG root is not tv")
    if name in ("tv", "channel", "programme"):
        tags.add(name)
parser.StartElementHandler = start
with gzip.open(source, "rb") as archive, open(target, "xb") as plain:
    while chunk := archive.read(256 * 1024):
        written += len(chunk)
        if written > size:
            raise ValueError("EPG exceeds its declared size")
        parser.Parse(chunk, False)
        plain.write(chunk)
parser.Parse(b"", True)
if written != size or tags != {"tv", "channel", "programme"}:
    raise ValueError("incomplete XMLTV guide")
PYGUIDE
    same_blob "$stage/epg.xml" "${epg_blobs[epg.xml]}" || { echo "ERROR: EPG plain blob mismatch"; exit 1; }
    chmod 664 "$stage/epg.xml"
    # Keep original inodes in our same-filesystem staging directory until every rename succeeds.
    for name in "${epg_changes[@]}"; do
        if [[ -f "$DEST_DIR/$name" ]]; then ln -- "$DEST_DIR/$name" "$stage/previous.$name"; fi
    done
    epg_cleanup() {
        local rc=$? failed=0 name
        trap - EXIT
        trap '' HUP INT TERM
        if (( epg_committing )); then
            for name in "${epg_changes[@]}"; do
                if [[ -f "$stage/previous.$name" ]]; then
                    if [[ ! "$stage/previous.$name" -ef "$DEST_DIR/$name" ]]; then
                        mv -fT -- "$stage/previous.$name" "$DEST_DIR/$name" || failed=1
                    fi
                else
                    rm -f -- "$DEST_DIR/$name" || failed=1
                fi
            done
        fi
        if (( failed )); then echo "ERROR: EPG rollback incomplete; preserved $stage"; exit 1; fi
        rm -rf -- "$stage"
        exit "$rc"
    }
    epg_committing=0
    trap epg_cleanup EXIT
    trap 'exit 129' HUP
    trap 'exit 130' INT
    trap 'exit 143' TERM
    epg_committing=1
    for name in "${epg_changes[@]}"; do mv -fT -- "$stage/$name" "$DEST_DIR/$name"; done
    epg_committing=0
    echo "EPG: updated $epg_revision"
else
    echo "EPG: unchanged $epg_revision"
fi
echo "Done: $(date '+%Y-%m-%d %H:%M:%S')"
