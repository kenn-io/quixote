# Kernel read-advice diagnostic

`owning_advice_probe` builds the existing file-backed Acero control with an
optional read-advice wrapper. It uses the same installed Arrow libraries,
plain executors, positional reads and asynchronous read context. The engine
and original control images remain unchanged.

With `--collect-only=true`, `--read-advice=on` forwards `WillNeed` and
`--read-advice=off` suppresses it. Both modes count actual requests, ranges,
bytes, forwarded calls and returned errors during the measured collection.
`--read-advice=default` (also the default without the option) leaves the file
unwrapped. Its zero counters are unobserved placeholders; they do not mean
the underlying file received no advice. The page source calls `PreBuffer`
per row group. The stock source disables prebuffering and is an inactive
control for this intervention.

Run `contracts.py PROBE` under uv to check literal results across two real
row groups, actual advice requests, cold-copy cleanup and invalid modes.
Also run the existing file-cancellation and cold-control contracts against
this target. Keep new default versus protected original measurements to
identify unrelated binary-layout or harness changes. Disabled-advice results
are diagnostics and must never replace the original performance controls.

Use the shared experiment runner and the existing helper slot, ccache and
native toolchain. Preserve exact images, flags and raw data; do not archive a
build tree or Python environment.
