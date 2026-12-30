# An emulator for ARM, with glibc and libstdc++ for its programs.
FROM ubuntu:24.04
RUN apt-get update -q && DEBIAN_FRONTEND=noninteractive apt-get install -q -y --no-install-recommends \
    qemu-user libc6-arm64-cross libstdc++6-arm64-cross > /dev/null && rm -rf /var/lib/apt/lists/*
