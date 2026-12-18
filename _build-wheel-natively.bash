#!/bin/bash

set -e
set -x

# On macOS and Windows, this is expected to run on bare metal
# On Linux, this is expected to run in a container from the manylinux image

os=$(uname -s)

set +e
[[ "$os" =~ CYGWIN* || "$os" =~ MINGW* ]]
# Known issue: https://github.com/koalaman/shellcheck/issues/2937
# shellcheck disable=SC2319
running_on_windows=$?
set -e

if [[ $running_on_windows -eq 0 ]]; then
    cd aerospike-client-c/vs
    nuget restore
    cd -

    export PATH="$PATH:/c/Program Files/Microsoft Visual Studio/2022/Enterprise/MSBuild/Current/bin"
fi

arch=$(uname -m)

if [[ $os =~ Darwin* ]]; then
    # It is not documented in Github that openssl 3 / libyaml is installed in their macos images
    # so we install it here to be safe
    export SSL_INCLUDE_PATH
    if [[ $arch == "x86_64" ]]; then
        export YAML_INCLUDE_PATH
        # Homebrew no longer publishes bottles for macOS on Intel, so it builds openssl@3 and libyaml's build tools
        # from source. MacPorts still publishes prebuilt archives for it.
        macos_major_version="$(sw_vers -productVersion | cut -d"." -f 1)"
        if [[ $macos_major_version != "15" ]]; then
            echo "The MacPorts installer below is for macOS 15, but this runner has macOS $macos_major_version" >&2
            exit 1
        fi
        macports_version=2.12.7
        macports_release_url="https://github.com/macports/macports-base/releases/download/v${macports_version}"
        macports_pkg="MacPorts-${macports_version}-15-Sequoia.pkg"
        # From MacPorts-<version>.chk.txt in the release
        macports_pkg_sha256=87b2e87ed7adc4aca947b42eb7ff991614cc0edfccb486237f2bbc75f28aae63
        macports_pkg_dir="$(mktemp -d)"
        curl -fsSL --retry 3 -o "$macports_pkg_dir/$macports_pkg" "$macports_release_url/$macports_pkg"
        echo "$macports_pkg_sha256  $macports_pkg_dir/$macports_pkg" | shasum -a 256 -c -
        sudo installer -pkg "$macports_pkg_dir/$macports_pkg" -target /
        # The installer always uses this prefix
        macports_prefix=/opt/local

        sudo "$macports_prefix/bin/port" -N selfupdate
        # -b only installs prebuilt archives, so this fails instead of building from source
        sudo "$macports_prefix/bin/port" -N -b install openssl3 libyaml

        # openssl3 installs into its own directory. We don't install the openssl port, which links it into
        # the MacPorts prefix, because that port installs whichever OpenSSL major version MacPorts defaults to.
        macports_openssl_dir="$macports_prefix/libexec/openssl3"
        SSL_INCLUDE_PATH="$macports_openssl_dir/include"
        # libyaml (and openssl3's zlib dependency) install directly into the MacPorts prefix
        macports_libyaml_dir="$macports_prefix"
        # Otherwise the C client gets yaml.h from the runner's preinstalled Homebrew libyaml
        YAML_INCLUDE_PATH="$macports_libyaml_dir/include"
    else
        libraries=('libyaml' 'openssl@3')
        for library in "${libraries[@]}"; do
            brew install "$library"
        done

        # Compile against the headers of the openssl that delocate bundles, not Homebrew's unversioned openssl
        # Otherwise the wheel can reference symbols that the bundled libcrypto doesn't have
        SSL_INCLUDE_PATH="$(brew --prefix openssl@3)/include"
    fi

    # Set minimum macos version required to install wheel
    #
    # By default, clang will try to build the wheel to be compatible with macOS 11.0 / 10.13
    # We are trying to make the wheel compatible with the lowest supported macOS version for the Python client
    # Here, we are telling clang to target the latter.
    #
    # We use delocate to repair the wheel because it throws an error if
    # the openssl library version is newer than the wheel's macOS version tag
    # Linking the static libraries produces a warning for that same reason but it doesn't throw an error.
    #
    # Use single dash for backwards compatibility with older sw_vers
    export MACOSX_DEPLOYMENT_TARGET
    MACOSX_DEPLOYMENT_TARGET="$(sw_vers -productVersion | cut -d"." -f 1).0"

    # By default on Github Actions, a universal wheel will be built.
    # (I believe because Github Actions uses universal versions of Python)
    # Here, we try to override that behavior
    # https://github.com/pypa/packaging/issues/882#issuecomment-2752417594
    export _PYTHON_HOST_PLATFORM="macosx-${MACOSX_DEPLOYMENT_TARGET}-${arch}"
    export ARCHFLAGS="-arch $arch"

    if [[ $arch == "arm64" ]]; then
        # Ensure that linker can find brew packages
        # On mac arm64, packages installed via brew are not in the linker's default library path
        for library in "${libraries[@]}"; do
          LIBRARY_PATH="${LIBRARY_PATH}:$(brew --prefix "$library")/lib"
        done
        export LIBRARY_PATH="$LIBRARY_PATH"
    else
        # setup.py passes -L/usr/local/opt/openssl/lib and -L/usr/local/lib, which have the runner's preinstalled
        # Homebrew libraries. LDFLAGS comes before them in the link command, so the MacPorts libraries are linked instead.
        #
        # -headerpad_max_install_names fixes an issue where there is not enough room in the wheel's shared library
        # to replace the rpath
        # Just do it for all Python versions (even those that don't require more room) for futureproofing
        export LDFLAGS="-L$macports_openssl_dir/lib -L$macports_libyaml_dir/lib -headerpad_max_install_names"
    fi
elif [[ $os =~ Linux* && $arch == "x86_64" ]]; then
    # manylinux_2_28 x64 image doesn't search in this directory for shared libraries
    export LD_LIBRARY_PATH=/usr/local/lib64
fi

PYTHON_VERSION="${1:-3}"

REQUIREMENTS_TXT=requirements.txt
"python${PYTHON_VERSION}" -m pip install build -c "$REQUIREMENTS_TXT"

if [[ -n "$SKIP_REPAIR_WHEEL" ]]; then
    FLAGS_FOR_CUSTOM_DEST_FOLDER="-o ./wheelhouse"
fi
# shellcheck disable=SC2086
"python${PYTHON_VERSION}" -m build --wheel $FLAGS_FOR_CUSTOM_DEST_FOLDER

REPAIRED_WHEEL_DIR=wheelhouse

if [[ -n "$SKIP_REPAIR_WHEEL" ]]; then
    exit 0
fi

unrepaired_wheel_path=$(find dist/ -type f -name '*.whl' | head -n 1)
if [[ $os =~ Linux* ]]; then
    if [[ "$VERIFY_REPAIR" != "" ]]; then
        # We want to check that our wheel links to the new openssl 3 install, not the system default
        # This assumes that ldd prints out the "soname" for the libraries
        # We can also manually verify the repair worked by checking the repaired wheel's compatibility tag
        auditwheel show "$unrepaired_wheel_path"
        WHEEL_DIR=wheel-contents
        unzip "$unrepaired_wheel_path" -d $WHEEL_DIR
        ldd $WHEEL_DIR/*.so | awk '{print $1}' | grep libssl.so.3
        ldd $WHEEL_DIR/*.so | awk '{print $1}' | grep libcrypto.so.3
    fi

    auditwheel repair -w "$REPAIRED_WHEEL_DIR" "$unrepaired_wheel_path"

    if [[ "$VERIFY_REPAIR" != "" ]]; then
        auditwheel show "$REPAIRED_WHEEL_DIR/*"
        rm -rf "$WHEEL_DIR"
    fi

elif [[ $os =~ Darwin* ]]; then
    pip install delocate -c "$REQUIREMENTS_TXT"
    delocate-wheel --require-archs "$arch" -w "$REPAIRED_WHEEL_DIR" -v "$unrepaired_wheel_path"

    if [[ "$VERIFY_REPAIR" != "" ]]; then
        # Do the same verification step like with Linux
        delocate-listdeps "$REPAIRED_WHEEL_DIR/*.whl" | grep libcrypto.3.dylib
        delocate-listdeps "$REPAIRED_WHEEL_DIR/*.whl" | grep libssl.3.dylib
    fi
elif [[ $running_on_windows ]]; then
    pip install delvewheel -c "$REQUIREMENTS_TXT"
    delvewheel repair -vv --add-path ./aerospike-client-c/vs/x64/Release -w "$REPAIRED_WHEEL_DIR" "$unrepaired_wheel_path"
fi
