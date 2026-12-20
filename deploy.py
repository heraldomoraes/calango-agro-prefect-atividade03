"""Registra os deployments a partir da imagem dos workers."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path


def main() -> None:
    project_dir = Path(__file__).resolve().parent
    prefect_yaml = project_dir / "prefect.yaml"
    if not prefect_yaml.is_file():
        raise SystemExit("prefect.yaml não encontrado na raiz do projeto.")

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "prefect",
            "deploy",
            "--all",
            "--prefect-file",
            str(prefect_yaml),
        ],
        cwd=project_dir,
        check=False,
    )
    if result.returncode:
        raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
