#!/usr/bin/env -S uv run --no-sync python
"""Report build storage or reject a build that exceeds the workspace budget."""
import argparse
import os
from pathlib import Path
import shutil
import stat

GIB = 1024 ** 3
DISPOSABLE_CI = os.environ.get('GITHUB_ACTIONS') == 'true'
MAX_BUILD_BYTES = (16 if DISPOSABLE_CI else 80) * GIB
MIN_FREE_BYTES = (4 if DISPOSABLE_CI else 50) * GIB
CCACHE_MAX_SIZE = '2GiB' if DISPOSABLE_CI else '8GiB'


def allocated_bytes(directory):
    """Count allocated regular-file storage once, without following symlinks."""
    total = 0
    seen = set()
    for parent, _, files in os.walk(directory, followlinks=False):
        for name in files:
            try:
                info = (Path(parent) / name).lstat()
            except FileNotFoundError:
                continue
            identity = (info.st_dev, info.st_ino)
            if stat.S_ISREG(info.st_mode) and identity not in seen:
                seen.add(identity)
                # Windows reports no allocated blocks; the file size bounds them there.
                total += info.st_blocks * 512 if hasattr(info, 'st_blocks') else info.st_size
    return total


def free_bytes(directory):
    # A new build tree still belongs to its nearest existing parent's volume.
    directory = directory.resolve()
    while not directory.exists():
        directory = directory.parent
    return shutil.disk_usage(directory).free


def check(root, max_build_bytes=MAX_BUILD_BYTES, min_free_bytes=MIN_FREE_BYTES,
          *, build_directory=None):
    build_directory = build_directory if build_directory is not None else root / 'build'
    used = allocated_bytes(build_directory)
    free = free_bytes(build_directory)
    if used > max_build_bytes:
        raise RuntimeError(
            f'build budget exceeded: {used / GIB:.1f} GiB used, '
            f'{max_build_bytes / GIB:.1f} GiB limit; prune completed builds')
    if free < min_free_bytes:
        raise RuntimeError(
            f'insufficient free space: {free / GIB:.1f} GiB available, '
            f'{min_free_bytes / GIB:.1f} GiB required; reclaim storage first')
    return used, free


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('status', 'check'))
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument('--build-directory', type=Path,
                        help='Shared directory covered by the build budget')
    args = parser.parse_args()
    if args.action == 'check':
        try:
            used, free = check(args.root, build_directory=args.build_directory)
        except RuntimeError as error:
            parser.exit(1, f'{error}\n')
    else:
        build_directory = args.build_directory if args.build_directory is not None else args.root / 'build'
        used = allocated_bytes(build_directory)
        free = free_bytes(build_directory)
    print(f'Builds: {used / GIB:.1f}/{MAX_BUILD_BYTES / GIB:.0f} GiB; '
          f'free space: {free / GIB:.1f} GiB '
          f'(minimum {MIN_FREE_BYTES / GIB:.0f} GiB)')


if __name__ == '__main__':
    main()
