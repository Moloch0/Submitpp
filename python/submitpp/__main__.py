"""Print the SDK location for use in build scripts."""

import argparse

from . import __version__, get_cmake_dir, get_include

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--version", action="version", version=__version__)
paths = parser.add_mutually_exclusive_group(required=True)
paths.add_argument("--cmakedir", action="store_true", help="Print SubmitPP_DIR")
paths.add_argument("--include", action="store_true", help="Print the C++ include root")
args = parser.parse_args()
print(get_cmake_dir() if args.cmakedir else get_include())
