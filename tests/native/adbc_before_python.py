"""adbc_before_python.py PROGRAM MODULE: runs adbc_dlopen_test so that it loads the module as the ADBC driver, and starts Python after that."""
import os
from pathlib import Path
import subprocess
import sys
import sysconfig

program, module = sys.argv[1:]
if sys.platform == "win32":
    import ctypes

    name = ctypes.create_unicode_buffer(1024)
    ctypes.windll.kernel32.GetModuleFileNameW(ctypes.c_void_p(sys.dllhandle), name, len(name))
    library = Path(name.value)
else:
    library = Path(sysconfig.get_config_var("LIBDIR"), sysconfig.get_config_var("LDLIBRARY"))
if not library.is_file() or library.suffix == ".a":
    print("this Python is no shared library, so no other program can start it")
    sys.exit(77)
environment = {**os.environ, "PYTHONHOME": sys.base_prefix, "PYTHONPATH": str(Path(module).resolve().parent)}
sys.exit(subprocess.run([program, module, library], env=environment, timeout=25).returncode)
