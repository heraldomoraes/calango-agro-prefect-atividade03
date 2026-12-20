"""Cria/atualiza o Secret Block sem gravar a API key em arquivo ou log."""
from __future__ import annotations

import getpass

from prefect.blocks.system import Secret


def main() -> None:
    api_key = getpass.getpass("OpenWeatherMap API key (entrada oculta): ").strip()
    if not api_key:
        raise SystemExit("A chave vazia não foi salva.")
    Secret(value=api_key).save(name="openweathermap-api-key", overwrite=True)
    print("Secret Block 'openweathermap-api-key' salvo; valor mascarado.")


if __name__ == "__main__":
    main()
