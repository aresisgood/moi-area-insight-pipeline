"""商業據點營運與區域洞察資料產品管線套件。"""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("moi-area-insight-pipeline")
except PackageNotFoundError:  # pragma: no cover - editable/uninstalled fallback
    __version__ = "0.1.0"

__all__ = ["__version__"]
