# Shared by the remote scripts. Sourced, not run.
set -Eeuo pipefail   # -E: the ERR trap also fires in functions
trap 'echo "failed (exit $?) at line $LINENO: $BASH_COMMAND" >&2' ERR
export DEBIAN_FRONTEND=noninteractive
B=/opt/bench          # binaries and tools
D=/data               # the instance-store NVMe

# Formats and mounts the instance-store NVMe at /data (ext4, default options), once.
mount_nvme() {
  mountpoint -q "$D" && return 0
  dev=$(lsblk -d -n -o NAME,MODEL | awk '/Instance Storage/ {print $1; exit}')
  [ -n "$dev" ] || { echo "no instance-store NVMe" >&2; exit 1; }
  mkfs.ext4 -q -F "/dev/$dev"
  mkdir -p "$D" && mount "/dev/$dev" "$D"
  echo "mounted /dev/$dev at $D: $(findmnt -n -o FSTYPE,OPTIONS "$D")"
}

# Downloads a URL and checks it against an expected SHA-256.
fetch() {  # fetch <url> <sha256> <dest>
  curl -fsSL --retry 3 -o "$3" "$1"
  echo "$2  $3" | sha256sum -c --quiet
}

account() {
  T=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60")
  curl -s -H "X-aws-ec2-metadata-token: $T" "http://169.254.169.254/latest/dynamic/instance-identity/document" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["accountId"])'
}

# Copies a file or directory to the results bucket under the campaign's prefix.
upload() {  # upload <path> <key under results/>
  command -v aws >/dev/null || snap install aws-cli --classic >/dev/null
  aws s3 cp --recursive --quiet "$1" "s3://tritandb-bench-$(account)/results/$CAMPAIGN/$2" 2>/dev/null ||
    aws s3 cp --quiet "$1" "s3://tritandb-bench-$(account)/results/$CAMPAIGN/$2"
}
