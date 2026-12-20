"""Coleta climática paralela por município."""
from __future__ import annotations

import csv
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.task_runners import ThreadPoolTaskRunner

from flows.storage import DATA_ROOT, daily_directory, write_json


TIMEZONE = "America/Sao_Paulo"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
PORTFOLIO_PATH = Path(__file__).resolve().parents[1] / "carteira.csv"
TIMEOUT_SECONDS = 25


def _reference_date() -> date:
    return datetime.now(ZoneInfo(TIMEZONE)).date()


def _municipalities() -> list[dict[str, Any]]:
    """Lê a carteira e consulta uma única vez cada município/coordenada."""
    unique: dict[tuple[str, float, float], dict[str, Any]] = {}
    with PORTFOLIO_PATH.open("r", encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            item = {
                "municipio": row["municipio"].strip(),
                "uf": row["uf"].strip(),
                "latitude": float(row["latitude"]),
                "longitude": float(row["longitude"]),
            }
            key = (item["municipio"], item["latitude"], item["longitude"])
            unique.setdefault(key, item)
    return list(unique.values())


def _safe_json_get(
    source_name: str, url: str, params: dict[str, Any]
) -> dict[str, Any]:
    """Não propaga a URL, pois a consulta OpenWeather contém a chave."""
    try:
        response = requests.get(url, params=params, timeout=TIMEOUT_SECONDS)
    except requests.RequestException as exc:
        raise RuntimeError(
            f"{source_name}: erro de transporte ({type(exc).__name__})"
        ) from None

    if response.status_code != 200:
        # Não usar raise_for_status(): sua mensagem inclui a URL completa.
        raise RuntimeError(f"{source_name}: HTTP {response.status_code}")

    try:
        body = response.json()
    except ValueError:
        raise RuntimeError(f"{source_name}: resposta JSON inválida") from None
    if not isinstance(body, dict):
        raise RuntimeError(f"{source_name}: formato de resposta inválido")
    return body


def _precipitation_windows(
    body: dict[str, Any], reference_date: date
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    daily = body.get("daily") or {}
    dates = daily.get("time")
    amounts = daily.get("precipitation_sum")
    if not isinstance(dates, list) or not isinstance(amounts, list):
        raise RuntimeError("Open-Meteo: série diária ausente")

    by_date: dict[date, float | None] = {}
    for date_text, value in zip(dates, amounts):
        try:
            parsed_date = date.fromisoformat(date_text)
        except (TypeError, ValueError):
            continue
        by_date[parsed_date] = None if value is None else float(value)

    history_start = reference_date - timedelta(days=30)
    forecast_end = reference_date + timedelta(days=6)
    historical: list[dict[str, Any]] = []
    forecast: list[dict[str, Any]] = []

    for day in (history_start + timedelta(days=i) for i in range(30)):
        amount = by_date.get(day)
        if amount is None or not math.isfinite(amount):
            raise RuntimeError("Open-Meteo: histórico incompleto")
        historical.append({"date": day.isoformat(), "precipitation_mm": amount})

    for offset in range(7):
        day = reference_date + timedelta(days=offset)
        amount = by_date.get(day)
        if amount is None or not math.isfinite(amount):
            raise RuntimeError("Open-Meteo: previsão incompleta")
        forecast.append({"date": day.isoformat(), "precipitation_mm": amount})

    if historical[-1]["date"] >= reference_date.isoformat():
        raise RuntimeError("Open-Meteo: janela histórica inválida")
    if forecast[-1]["date"] != forecast_end.isoformat():
        raise RuntimeError("Open-Meteo: janela de previsão inválida")
    return historical, forecast


@task(
    name="captura-municipio",
    retries=3,
    retry_delay_seconds=[5, 15, 30],
    log_prints=True,
)
def capturar_municipio(municipio: dict[str, Any], reference_date: str) -> dict[str, Any]:
    ref_date = date.fromisoformat(reference_date)
    coordinates = {
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
    }
    meteo = _safe_json_get(
        "Open-Meteo",
        OPEN_METEO_URL,
        {
            **coordinates,
            "current": "temperature_2m",
            "daily": "precipitation_sum",
            "past_days": 30,
            "forecast_days": 7,
            "timezone": TIMEZONE,
        },
    )

    try:
        api_key = Secret.load("openweathermap-api-key").get()
    except Exception as exc:
        raise RuntimeError(
            f"OpenWeatherMap: Secret Block indisponível ({type(exc).__name__})"
        ) from None
    if not isinstance(api_key, str) or not api_key.strip():
        raise RuntimeError("OpenWeatherMap: Secret Block vazio")

    weather = _safe_json_get(
        "OpenWeatherMap",
        OPENWEATHER_URL,
        {**coordinates, "appid": api_key.strip(), "units": "metric"},
    )

    try:
        temperature_meteo = float(meteo["current"]["temperature_2m"])
        temperature_weather = float(weather["main"]["temp"])
    except (KeyError, TypeError, ValueError):
        raise RuntimeError("Fonte climática: temperatura ausente ou inválida") from None

    historical, forecast = _precipitation_windows(meteo, ref_date)
    rainfall_30d = sum(item["precipitation_mm"] for item in historical)
    forecast_7d = sum(item["precipitation_mm"] for item in forecast)
    temperature_difference = abs(temperature_meteo - temperature_weather)
    suspect_reasons: list[str] = []
    if temperature_difference > 3:
        suspect_reasons.append("temperaturas_diferem_mais_de_3_c")
    if rainfall_30d == 0:
        suspect_reasons.append("chuva_30_dias_igual_a_zero_revisar_gatilho")

    return {
        "municipio": municipio["municipio"],
        "uf": municipio["uf"],
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "reference_date": reference_date,
        "status": "ok",
        "rain_30_days_mm": round(rainfall_30d, 3),
        "rain_30_days_daily": historical,
        "forecast_7_days_mm": round(forecast_7d, 3),
        "forecast_7_days_daily": forecast,
        "temperature_open_meteo_c": round(temperature_meteo, 2),
        "temperature_openweathermap_c": round(temperature_weather, 2),
        "temperature_difference_c": round(temperature_difference, 2),
        "suspect": bool(suspect_reasons),
        "suspect_reasons": suspect_reasons,
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
    }


@flow(
    name="coleta-clima",
    log_prints=True,
    task_runner=ThreadPoolTaskRunner(max_workers=10),
)
def coleta_clima() -> dict[str, Any]:
    """Coleta todos os municípios e só conclui após avaliar a taxa de falha."""
    logger = get_run_logger()
    reference_date = _reference_date().isoformat()
    municipalities = _municipalities()
    if not municipalities:
        raise RuntimeError("A carteira não contém municípios.")

    # Invalida o ponteiro anterior enquanto a nova coleta está em andamento.
    write_json(
        DATA_ROOT / "latest_success.json",
        {
            "status": "pending",
            "reference_date": reference_date,
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        },
    )

    futures = [
        (municipality, capturar_municipio.submit(municipality, reference_date))
        for municipality in municipalities
    ]
    results: dict[str, dict[str, Any]] = {}
    failed: list[dict[str, str]] = []

    # Todos os submits são feitos antes de aguardar os resultados: o Prefect
    # executa as tarefas de I/O em paralelo no ThreadPoolTaskRunner.
    for municipality, future in futures:
        name = municipality["municipio"]
        try:
            result = future.result()
        except Exception as exc:
            error_type = type(exc).__name__
            failed.append({"municipio": name, "error_type": error_type})
            results[name] = {
                "municipio": name,
                "reference_date": reference_date,
                "status": "failed",
                "error_type": error_type,
                "suspect": False,
                "suspect_reasons": [],
            }
            logger.error("Município %s falhou após retries (%s).", name, error_type)
        else:
            results[name] = result
            if result["suspect"]:
                logger.warning(
                    "Município suspeito: %s; motivos=%s",
                    name,
                    ",".join(result["suspect_reasons"]),
                )

    failure_ratio = len(failed) / len(municipalities)
    threshold_exceeded = failure_ratio > 0.20
    collection = {
        "reference_date": reference_date,
        "timezone": TIMEZONE,
        "municipality_count": len(municipalities),
        "failed_count": len(failed),
        "failure_ratio": round(failure_ratio, 4),
        "threshold_exceeded": threshold_exceeded,
        "municipalities": results,
        "failed_municipalities": failed,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    collection_path = daily_directory(reference_date) / "coleta.json"
    collection_digest = write_json(collection_path, collection)

    if threshold_exceeded:
        logger.error(
            "Coleta encerrada com falha: %s/%s municípios falharam (%.1f%% > 20%%).",
            len(failed),
            len(municipalities),
            failure_ratio * 100,
        )
        raise RuntimeError(
            f"Falha sistêmica: {len(failed)} de {len(municipalities)} municípios."
        )

    # O ponteiro pequeno é o único dado de coordenação entre os flows.
    # Ele só é publicado se a coleta passar pelo limite de falhas.
    write_json(
        DATA_ROOT / "latest_success.json",
        {
            "status": "success",
            "reference_date": reference_date,
            "collection_sha256": collection_digest,
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        },
    )
    logger.info(
        "Coleta concluída: %s municípios, %s falha(s), auditoria=%s.",
        len(municipalities),
        len(failed),
        collection_path,
    )
    return {
        "reference_date": reference_date,
        "failed_count": len(failed),
        "suspect_count": sum(
            1 for value in results.values()
            if value.get("status") == "ok" and value.get("suspect")
        ),
        "collection_sha256": collection_digest,
    }


if __name__ == "__main__":
    coleta_clima()
