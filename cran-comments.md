## R CMD check for delta.sharing 0.3.0

On macOS arm64, `R CMD check --as-cran` completed with no errors or warnings
on R-devel (r91079), R 4.6.2 Patched and R 4.5.1. All 1,284 assertions passed
on each version with no skips.

All three checks noted the source archive size. We request the same size
allowance as for 0.2.1. The 15.9 MB archive includes the same 314 Rust
dependencies so Cargo can build offline with at most two jobs.

R 4.5.1 also reported that it could not verify the current time. Both newer
versions verified the timestamps successfully.

There are no reverse dependencies on CRAN, including Suggests.
