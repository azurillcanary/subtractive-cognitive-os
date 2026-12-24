"""Subtractive Cognitive OS 拡張ローダ（既定は純粋減算コア NullExtension）"""
import os
from .base import NullExtension
from .gemma4_suite import Gemma4Suite


def load_extension():
    """環境変数 OS_EXT_GEMMA4=1 のときだけ Gemma4Suite を装着し、既定は NullExtension を返す"""
    if os.environ.get("OS_EXT_GEMMA4", "0").strip() == "1":
        return Gemma4Suite()
    return NullExtension()


__all__ = ["NullExtension", "Gemma4Suite", "load_extension"]
