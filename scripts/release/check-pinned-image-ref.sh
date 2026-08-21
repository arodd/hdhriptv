#!/usr/bin/env bash
set -euo pipefail

image_ref="${1:-}"
if [ -z "$image_ref" ]; then
  echo "image reference is required" >&2
  exit 1
fi

case "$image_ref" in
  *@sha256:*)
    exit 0
    ;;
esac

ref_without_digest="${image_ref%%@*}"
last_path_segment="${ref_without_digest##*/}"
case "$last_path_segment" in
  *:latest)
    echo "image reference must not use floating :latest tag (${image_ref}); use a version tag or digest" >&2
    exit 1
    ;;
  *:*)
    exit 0
    ;;
  *)
    echo "image reference must include an explicit version tag or digest (${image_ref})" >&2
    exit 1
    ;;
esac
