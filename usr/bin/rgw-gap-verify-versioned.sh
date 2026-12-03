#!/bin/bash
#
# When using the rgw-gap-list script, it has been noted that deleted
# versioned objects ( delete markers ) can be incorrectly identified as gaps:
# a delete marker is a version with no data, so its RADOS head object never
# exists.  This script checks each reported gap against the bucket index and
# drops the ones that belong to a delete marker, passing everything else
# through.
#
# Usage:
#   rgw-gap-list -g | ./rgw-gap-verify-versioned.sh
#   rgw-gap-list -x | ./rgw-gap-verify-versioned.sh
#
# ( Text output only: '-j' JSON output is not supported. )
#
# Results, for each "s3://<bucket>/<object> [STILL ]MISSING <rados object>" line:
# - A version head whose index entry is a delete marker is omitted (false
#   positive).
# - A version head whose index entry exists and is not a delete marker is output
#   unchanged: a real gap.
# - A version head with no matching index entry is output with the prefix
#   "Not Versioned Instance: " -- also indicative of a real gap.
# - A non-versioned head object is output with the prefix
#   "Not Versioned Instance: " -- a real gap.
# - A multipart / shadow tail object is output with the prefix
#   "Unverified Tail Object: ": its name does not identify the version it
#   belongs to, so it cannot be checked here; treat it as a real gap.
# - If radosgw-admin fails for a line, it is output with the prefix
#   "Unverified (radosgw-admin error): " and the error goes to stderr.
# - All other lines ( e.g. the summary and warnings ) are passed through.
#
# The instance (version id) and the object name are taken from the RADOS object
# name: a version head is named "<bucket marker>__:<instance>_<object name>".
#
# rgw-gap-list 5.8.1 and later no longer record delete marker heads as gaps, and
# '-x' drops those recorded by earlier versions, so this script is only needed
# for results of earlier versions read with '-g'.
#
# Requires: radosgw-admin, jq.

set -o pipefail

declare -A MARKERS   # bucket name -> bucket marker (cached)

# Print the bucket marker for a bucket, caching it.  Returns non-zero on failure.
bucket_marker() {
    local bucket="$1" marker
    if [[ -z "${MARKERS[$bucket]+set}" ]]; then
        marker=$(radosgw-admin bucket stats --bucket="$bucket" 2>/dev/null | jq -er '.marker') || return 1
        MARKERS[$bucket]="$marker"
    fi
    printf '%s\n' "${MARKERS[$bucket]}"
}

# Print "delete", "present" or "none" for an object version's bucket index entry.
index_state() {
    local bucket="$1" object="$2" instance="$3"
    radosgw-admin bi list --bucket="$bucket" --object="$object" 2>/dev/null | jq -er --arg O "$object" --arg I "$instance" '
        [ .[] | select(.type == "plain" or .type == "instance")
              | select(.entry.name == $O and .entry.instance == $I)
              | (.entry.flags // 0) ] as $flags
        | if ($flags | length) == 0 then "none"
          # flag 0x4 = RGW_BUCKET_DIRENT_FLAG_DELETE_MARKER ( jq has no bitwise operators )
          elif any($flags[]; ((. / 4) | floor) % 2 == 1) then "delete"
          else "present" end'
}

while IFS= read -r line; do
    # Only gap lines are checked; everything else passes through unchanged.
    if [[ ! "$line" =~ ^s3://.+\ MISSING\ .+ ]]; then
        printf '%s\n' "$line"
        continue
    fi

    rest="${line#s3://}"
    # The bucket is the text before the first "/" ( or, for a tenant bucket
    # "tenant/bucket", before the second ): whichever radosgw-admin recognizes.
    bucket="${rest%%/*}"
    if ! marker=$(bucket_marker "$bucket"); then
        tenant_bucket="${rest#*/}"; tenant_bucket="${bucket}/${tenant_bucket%%/*}"
        if marker=$(bucket_marker "$tenant_bucket"); then
            bucket="$tenant_bucket"
        else
            echo "rgw-gap-verify-versioned: unable to get the marker for bucket '${bucket}'" >&2
            printf 'Unverified (radosgw-admin error): %s\n' "$line"
            continue
        fi
    fi
    rest="${rest#"$bucket"/}"

    # Split "<object> [STILL ]MISSING <marker>_<key>" at the bucket marker, which
    # is safe for object names containing spaces.
    if [[ "$rest" == *" STILL MISSING ${marker}_"* ]]; then
        sep=" STILL MISSING "       # '-x' output
    else
        sep=" MISSING "             # '-g' output
    fi
    object="${rest%%"${sep}${marker}"_*}"
    if [[ "$object" == "$rest" ]]; then
        # The RADOS object does not start with this bucket's marker; can't classify it.
        printf 'Not Versioned Instance: %s\n' "$line"
        continue
    fi
    key="${rest#"${object}${sep}${marker}"_}"

    case "$key" in
        _:*)
            # Version head: "_:<instance>_<name>" ( instances never contain "_" ).  The
            # name is taken from it: the object field may be "name" or "name[instance]".
            # The index escapes a name starting with "_" with one more "_".
            instance="${key#_:}"; instance="${instance%%_*}"
            index_name="${key#"_:${instance}_"}"
            [[ "$index_name" == _* ]] && index_name="_${index_name}"
            if ! state=$(index_state "$bucket" "$index_name" "$instance"); then
                echo "rgw-gap-verify-versioned: 'bi list' failed for s3://${bucket}/${object}" >&2
                printf 'Unverified (radosgw-admin error): %s\n' "$line"
                continue
            fi
            case "$state" in
                delete)  ;;                                          # Delete marker: not a real gap
                present) printf '%s\n' "$line" ;;
                *)       printf 'Not Versioned Instance: %s\n' "$line" ;;
            esac
            ;;
        _multipart_*|_shadow_*)
            printf 'Unverified Tail Object: %s\n' "$line"
            ;;
        *)
            printf 'Not Versioned Instance: %s\n' "$line"
            ;;
    esac
done
