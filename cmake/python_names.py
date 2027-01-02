"""python_names.py OUTPUT: for Windows, a pointer for each name that the DLL of this Python exports, for python/bindings/python_names.cc.

The compiler reads such a pointer for each use of Python, and the linker usually takes it from the import table. Each one is in a
section of its own here, and so is its entry in the list of names. So the linker keeps only those that something uses.
"""
from pathlib import Path
import re
import sys
import sysconfig

stem = "python" + sysconfig.get_config_var("py_version_nodot") + ("t" if sysconfig.get_config_var("Py_GIL_DISABLED") else "")
library = Path(sys.base_prefix, "libs", stem + ".lib").read_bytes()
names = sorted({name.decode() for name in re.findall(rb"(?<=__imp_)\w+", library)})
assert "PyModuleDef_Init" in names and "_Py_NoneStruct" in names, f"{stem}.lib names no pointers"
entry = r'''__asm__(".section .data,\"dw\",discard,__imp_{0}\n.globl __imp_{0}\n.p2align 3\n__imp_{0}: .quad 0\n"
".section .rdata,\"dr\",associative,__imp_{0}\n.Lname_{0}: .asciz \"{0}\"\n"
".section .qxpy$m,\"dr\",associative,__imp_{0}\n.p2align 3\n.quad .Lname_{0}\n.quad __imp_{0}\n");
'''
text = f'#define QUIXOTE_PYTHON_DLL L"{stem}.dll"\n' + "".join(entry.format(name) for name in names)
output = Path(sys.argv[1])
if not output.exists() or output.read_text() != text:
    output.write_text(text)
