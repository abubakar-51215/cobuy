"""
Atomic JSON checkpoint persistence for the CoBuy Master node.
Saves task states and aggregated Pass-1/Pass-2 results after every finished
task so a stopped Master can restart cleanly with --resume and rerun only
unfinished tasks.
"""

import json
import os
from pathlib import Path
from typing import Any, Dict, Optional


def save_checkpoint(checkpoint_path: Path, state: Dict[str, Any]) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = checkpoint_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(state), encoding="utf-8")
    os.replace(tmp_path, checkpoint_path)


def load_checkpoint(checkpoint_path: Path) -> Optional[Dict[str, Any]]:
    if not checkpoint_path.exists():
        return None
    return json.loads(checkpoint_path.read_text(encoding="utf-8"))
