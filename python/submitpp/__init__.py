"""Locate the Submit++ C++20 SDK installed by pip."""

from importlib.metadata import distribution
from pathlib import Path

_dist = distribution("submitpp")
__version__ = _dist.version


def _directory(name: str) -> str:
    directory = Path(_dist.locate_file("submitpp")) / name
    if not directory.is_dir():
        raise RuntimeError(f"Submit++ SDK directory is missing: {directory}")
    return str(directory)


def get_include() -> str:
    """Return the include root containing submitpp/submitpp.hpp."""
    return _directory("include")


def get_cmake_dir() -> str:
    """Return the installed SubmitPP package directory for CMake."""
    return _directory("cmake")
