#!/usr/bin/env bash
set -euo pipefail

# anchor to this script's directory so the relative ../dns-lib, ../pcap-lib cd's below always work
cd "$(dirname "$0")"

usage() {
  cat <<EOF
Usage: $0 [release|-h|--help]

Builds dns-lib, pcap-lib and entrada2 with Maven, then builds the Docker image
sidnlabs/entrada2:<project.version>.

Arguments:
  (none)         Local build: image for the host platform only, loaded into the
                 local Docker image store. Nothing is pushed.
  release        Release build: multi-platform image (linux/amd64, linux/arm64)
                 that is pushed to the registry.
  -h, --help     Show this help text.
EOF
}

RELEASE=false
case "${1:-}" in
  "") ;;
  release) RELEASE=true ;;
  -h|--help) usage; exit 0 ;;
  *) usage >&2; exit 1 ;;
esac

export TOOL_VERSION=$(mvn help:evaluate -Dexpression=project.version -q -DforceStdout)

if [[ -z "$TOOL_VERSION" ]]; then
  echo "ERROR: could not determine project.version from pom.xml (mvn help:evaluate returned empty output)" >&2
  exit 1
fi

echo "Build image for version $TOOL_VERSION (release=$RELEASE)"

cd ../dns-lib && \
  mvn clean && mvn install -U && \
  cd ../pcap-lib && \
  mvn clean && mvn install -U && \
  cd ../entrada2 && \
  mvn clean && mvn package -U &&  \
  if [[ "$RELEASE" == "true" ]]; then
    docker buildx build --platform=linux/amd64,linux/arm64 --tag=sidnlabs/entrada2:$TOOL_VERSION --push .
  else
    # local build for the host platform only, loaded into the local docker image store
    docker buildx build --tag=sidnlabs/entrada2:$TOOL_VERSION --load .
  fi
