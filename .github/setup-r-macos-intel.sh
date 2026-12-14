#!/usr/bin/env bash
set -euo pipefail

cd "$(mktemp -d "${RUNNER_TEMP:?}/r-intel.XXXXXX")"

download_tool() {
  curl -fsSL --proto '=https' --retry 3 --max-time 300 -o "$1" "$2"
  if [[ -n "${3:-}" ]]; then
    echo "$3  $1" | shasum -a 256 -c -
  fi
}

# Use the same R release and Fortran compiler as setup-r. Both installers
# are signed with the R for macOS developer's Apple team ID.
download_tool gfortran.pkg \
  https://github.com/R-macos/gcc-14-branch/releases/download/gcc-14.2-darwin-r2.1/gfortran-14.2-universal.pkg
download_tool R.pkg \
  "https://github.com/r-hub/R/releases/download/v${R_VERSION}/R-${R_VERSION}-x86_64.pkg"
for package in gfortran.pkg R.pkg; do
  pkgutil --check-signature "$package" | grep -F '(VZLD955F6P)'
  sudo installer -pkg "$package" -target /
done

r_bin=/Library/Frameworks/R.framework/Resources/bin
"$r_bin/Rscript" --vanilla -e '
  stopifnot(R.version[["arch"]] == "x86_64", getRversion() == Sys.getenv("R_VERSION"))
'

# Expose only the two PDF tools. The runner already provides pkg-config.
download_tool micromamba \
  https://github.com/mamba-org/micromamba-releases/releases/download/2.10.0-0/micromamba-osx-64 \
  8421462a1ef1df9f7acd114f9e2a24c1332ce4f4e29f44465b4acb44e2755172
chmod +x micromamba
./micromamba create --no-rc --yes --root-prefix "$PWD/mamba" \
  --prefix "$PWD/tools" -c conda-forge qpdf ghostscript
mkdir bin
ln -s "$PWD/tools/bin/gs" "$PWD/tools/bin/qpdf" bin/

# checkbashisms is a standalone Perl script from Debian devscripts.
download_tool devscripts.tar.xz \
  https://snapshot.debian.org/file/8b6ebd98bb00762ae9d0e28a4d296a6547710d21 \
  d91d27930dd6b99573752b77e5a4821ce5f6eec82b95f765dce39744ab5b97ef
tar -xOf devscripts.tar.xz devscripts-2.25.15+deb13u1/scripts/checkbashisms.pl |
  sed -e '1s|^#!/usr/bin/perl$|#!/usr/bin/perl -T|' -e 's/###VERSION###/2.25.15+deb13u1/g' > bin/checkbashisms
chmod +x bin/checkbashisms

for tool in pkg-config bin/gs bin/qpdf bin/checkbashisms; do
  "$tool" --version
done
printf '%s\n' "$r_bin" /opt/gfortran/bin "$PWD/bin" >> "$GITHUB_PATH"
