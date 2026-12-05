"""Observe loaded image paths for Linux, macOS, and Windows artifact qualification."""
import ctypes
import os
from pathlib import Path
import sys


def loaded_libraries():
    if sys.platform == "linux":
        paths = set()
        for line in Path("/proc/self/maps").read_text().splitlines():
            fields = line.split(maxsplit=5)
            if len(fields) == 6 and fields[5].startswith("/"):
                paths.add(fields[5].removesuffix(" (deleted)"))
        return sorted(paths)
    if sys.platform == "darwin":
        library = ctypes.CDLL(None)
        count = library._dyld_image_count
        count.argtypes = []
        count.restype = ctypes.c_uint32
        name = library._dyld_get_image_name
        name.argtypes = [ctypes.c_uint32]
        name.restype = ctypes.c_char_p
        return sorted({os.fsdecode(path) for index in range(count()) if (path := name(index))})
    if sys.platform == "win32":
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentProcess.argtypes = []
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.K32EnumProcessModules.argtypes = [
            wintypes.HANDLE,
            ctypes.POINTER(wintypes.HMODULE),
            wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
        ]
        kernel32.K32EnumProcessModules.restype = wintypes.BOOL
        kernel32.GetModuleFileNameW.argtypes = [
            wintypes.HMODULE,
            wintypes.LPWSTR,
            wintypes.DWORD,
        ]
        kernel32.GetModuleFileNameW.restype = wintypes.DWORD

        process = kernel32.GetCurrentProcess()
        capacity = 256
        while True:
            modules = (wintypes.HMODULE * capacity)()
            needed = wintypes.DWORD(0)
            if not kernel32.K32EnumProcessModules(
                process, modules, ctypes.sizeof(modules), ctypes.byref(needed)
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            count = needed.value // ctypes.sizeof(wintypes.HMODULE)
            if count <= capacity:
                break
            capacity = count + 64

        paths = set()
        for index in range(count):
            buf_len = 512
            while True:
                buf = ctypes.create_unicode_buffer(buf_len)
                length = kernel32.GetModuleFileNameW(modules[index], buf, buf_len)
                if length == 0:
                    raise ctypes.WinError(ctypes.get_last_error())
                if length < buf_len:
                    paths.add(buf.value)
                    break
                buf_len *= 2
        return sorted(paths)
    raise RuntimeError("loaded-library qualification requires Linux, macOS, or Windows")
