# Usage: stage_json_shards_into_kv.sh <s3_uri/> <staging_dir> <host> <bucket> <scope.collection>
#                                     <generate_key> <threads>
# Imports every gzipped JSON-Lines shard under <s3_uri/> into KV with cbimport, which cannot read
# S3 itself. Credentials come from CB_USERNAME and CB_PASSWORD. Run from the perfrunner directory
# that holds ./opt/couchbase.
set -euo pipefail
s3_uri=$1 staging_dir=$2 host=$3 bucket=$4 scope_collection=$5 generate_key=$6 threads=$7

if ! command -v aws >/dev/null 2>&1; then
    echo "installing AWS CLI"
    command -v unzip >/dev/null 2>&1 || \
        DEBIAN_FRONTEND=noninteractive apt-get install -y -qq unzip >/dev/null 2>&1
    case "$(uname -m)" in
        aarch64|arm64) awscli_arch=aarch64 ;;
        *)             awscli_arch=x86_64 ;;
    esac
    curl -sS "https://awscli.amazonaws.com/awscli-exe-linux-${awscli_arch}.zip" \
        -o /tmp/awscliv2.zip
    unzip -q -o /tmp/awscliv2.zip -d /tmp
    /tmp/aws/install --update >/dev/null
    aws --version
fi

mkdir -p "$staging_dir"
aws s3 ls "$s3_uri" | awk '{print $4}' | { grep '\.gz$' || true; } | sort > /tmp/shards.txt
total=$(wc -l < /tmp/shards.txt)
echo "shards to stage: $total"
if [ "$total" -eq 0 ]; then
    echo "no .gz shards found under $s3_uri -- nothing to stage"
    exit 1
fi

i=0
seq=0
while read -r shard; do
    i=$((i + 1))
    aws s3 cp "$s3_uri$shard" "$staging_dir/$shard" --quiet
    plain="$staging_dir/${shard%.gz}"
    # Contiguous 0-based keys for spring's SequentialKey; #MONO_INCR# restarts per shard.
    gunzip -c "$staging_dir/$shard" \
        | awk -v s="$seq" '{ sub(/}[[:space:]]*$/, ",\"seq\":" (s + NR - 1) "}"); print }' \
        > "$plain"
    rm -f "$staging_dir/$shard"
    rc=0
    ./opt/couchbase/bin/cbimport json --dataset "file://$plain" --format lines \
        --cluster "http://$host" --bucket "$bucket" --scope-collection-exp "$scope_collection" \
        --username "$CB_USERNAME" --password "$CB_PASSWORD" \
        --generate-key "$generate_key" --threads "$threads" || rc=$?
    seq=$((seq + $(wc -l < "$plain")))
    rm -f "$plain"
    if [ $rc -ne 0 ]; then
        echo "cbimport failed on $shard (rc=$rc)"
        exit $rc
    fi
    echo "staged $i/$total ($shard)"
done < /tmp/shards.txt

# cbbackupmgr config refuses a non-empty --obj-staging-dir.
rm -rf "${staging_dir:?}"
echo "staging complete: $i shards, $seq documents (keys 0..$((seq - 1)))"
