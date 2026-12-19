"""Dynamic plugin loader for external or private ChannelAdapter implementations."""

from __future__ import annotations

import importlib
import importlib.util
import os
import sys
from typing import Any, Dict, List

from fulcrum.adapters.base import ChannelAdapter


def load_adapter_class(entrypoint: str) -> type:
    """
    Loads a ChannelAdapter subclass from either:
    1) Python import path: `my_pkg.adapter:MyCustomAdapter`
    2) Local file path:    `~/.fulcrum/plugins/private_im.py:PrivateIMAdapter`
    """
    if ":" not in entrypoint:
        raise ValueError(f"Plugin entrypoint must be '<module_or_file>:<ClassName>', got: {entrypoint!r}")
    target, cls_name = entrypoint.rsplit(":", 1)
    target = target.strip()
    cls_name = cls_name.strip()

    if target.endswith(".py") or os.path.sep in target:
        file_path = os.path.abspath(os.path.expanduser(target))
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Plugin file not found: {file_path}")
        mod_name = f"fulcrum_plugin_{abs(hash(file_path))}"
        spec = importlib.util.spec_from_file_location(mod_name, file_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load plugin module from {file_path}")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = mod
        spec.loader.exec_module(mod)
    else:
        mod = importlib.import_module(target)

    cls = getattr(mod, cls_name, None)
    if cls is None or not isinstance(cls, type) or not issubclass(cls, ChannelAdapter):
        raise TypeError(f"{entrypoint!r} is not a subclass of ChannelAdapter")
    return cls


def instantiate_plugins(kernel: Any, plugin_specs: List[Dict[str, Any]]) -> List[ChannelAdapter]:
    loaded: List[ChannelAdapter] = []
    for spec in plugin_specs or []:
        if not spec.get("enabled", True):
            continue
        ep = str(spec.get("entrypoint") or "").strip()
        if not ep:
            continue
        cls = load_adapter_class(ep)
        adapter = cls(kernel=kernel, settings=dict(spec.get("settings") or {}))
        if spec.get("name"):
            adapter.name = str(spec["name"])
        loaded.append(adapter)
    return loaded
