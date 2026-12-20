"""Cálculo de indenizações, alertas e conferência manual."""
from __future__ import annotations

import csv
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from prefect import flow, get_run_logger

from flows.storage import (
    DATA_ROOT,
    daily_directory,
    read_json,
    verify_digest,
    write_json,
)


TIMEZONE = "America/Sao_Paulo"
PORTFOLIO_PATH = Path(__file__).resolve().parents[1] / "carteira.csv"


def _portfolio() -> list[dict[str, Any]]:
    with PORTFOLIO_PATH.open("r", encoding="utf-8-sig", newline="") as source:
        rows = []
        for row in csv.DictReader(source):
            rows.append(
                {
                    "apolice": row["apolice"],
                    "municipio": row["municipio"].strip(),
                    "limite_chuva_mm": Decimal(row["limite_chuva_mm"]),
                    "valor_segurado": Decimal(row["valor_segurado"]),
                    "fator": Decimal(row["fator"]),
                }
            )
    return rows


def _money(value: Decimal) -> str:
    return str(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _reference_date() -> tuple[str, str]:
    pointer_path = DATA_ROOT / "latest_success.json"
    if not pointer_path.is_file():
        raise FileNotFoundError("Não existe coleta aprovada para indenizar.")
    pointer = read_json(pointer_path)
    if pointer.get("status") != "success":
        raise RuntimeError("Não existe uma coleta aprovada disponível.")
    reference_date = str(pointer.get("reference_date", ""))
    from datetime import date

    date.fromisoformat(reference_date)
    return reference_date, str(pointer.get("collection_sha256", ""))


@flow(name="calcular-indenizacoes", log_prints=True)
def calcular_indenizacoes() -> dict[str, Any]:
    """Lê a coleta aprovada, sem receber os dados climáticos por parâmetro."""
    logger = get_run_logger()
    reference_date, expected_digest = _reference_date()
    collection_path = daily_directory(reference_date) / "coleta.json"
    if not collection_path.is_file():
        raise FileNotFoundError(f"Coleta ausente para {reference_date}.")
    if not expected_digest or not verify_digest(collection_path, expected_digest):
        raise ValueError("SHA-256 da coleta não confere; execução bloqueada.")

    collection = read_json(collection_path)
    if collection.get("threshold_exceeded"):
        raise ValueError("Coleta acima do limite de falhas; execução bloqueada.")

    weather_by_city = collection.get("municipalities", {})
    payouts: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []
    manual: list[dict[str, Any]] = []
    decisions: list[dict[str, Any]] = []

    for policy in _portfolio():
        city = policy["municipio"]
        weather = weather_by_city.get(city)
        if not weather or weather.get("status") != "ok":
            reason = "municipio_com_falha_de_coleta"
            manual.append(
                {"apolice": policy["apolice"], "municipio": city, "motivo": reason}
            )
            decisions.append(
                {
                    "apolice": policy["apolice"],
                    "municipio": city,
                    "decisao": "conferencia_manual",
                    "motivo": reason,
                }
            )
            continue

        if weather.get("suspect"):
            reason = ",".join(weather.get("suspect_reasons", [])) or "municipio_suspeito"
            manual.append(
                {"apolice": policy["apolice"], "municipio": city, "motivo": reason}
            )
            decisions.append(
                {
                    "apolice": policy["apolice"],
                    "municipio": city,
                    "decisao": "conferencia_manual",
                    "motivo": reason,
                    "rain_30_days_mm": weather["rain_30_days_mm"],
                }
            )
            continue

        rainfall = Decimal(str(weather["rain_30_days_mm"]))
        forecast = Decimal(str(weather["forecast_7_days_mm"]))
        limit = policy["limite_chuva_mm"]

        if rainfall < limit:
            amount = (policy["valor_segurado"] * policy["fator"]).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item = {
                "apolice": policy["apolice"],
                "municipio": city,
                "chuva_30_dias_mm": str(rainfall),
                "limite_chuva_mm": str(limit),
                "valor_segurado_brl": str(policy["valor_segurado"]),
                "fator": str(policy["fator"]),
                "valor_indenizacao_brl": _money(amount),
            }
            payouts.append(item)
            decisions.append({**item, "decisao": "indenizacao"})
            continue

        alert_upper_bound = limit * Decimal("1.2")
        if limit <= rainfall <= alert_upper_bound and forecast < Decimal("5"):
            item = {
                "apolice": policy["apolice"],
                "municipio": city,
                "chuva_30_dias_mm": str(rainfall),
                "limite_chuva_mm": str(limit),
                "previsao_7_dias_mm": str(forecast),
            }
            alerts.append(item)
            decisions.append({**item, "decisao": "alerta"})
            continue

        decisions.append(
            {
                "apolice": policy["apolice"],
                "municipio": city,
                "decisao": "sem_gatilho",
                "chuva_30_dias_mm": str(rainfall),
                "limite_chuva_mm": str(limit),
                "previsao_7_dias_mm": str(forecast),
            }
        )

    report = {
        "reference_date": reference_date,
        "timezone": TIMEZONE,
        "source_collection_sha256": expected_digest,
        "policy_count": len(decisions),
        "indemnities": payouts,
        "alerts": alerts,
        "manual_review": manual,
        "decisions": decisions,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    report_path = daily_directory(reference_date) / "indenizacoes.json"
    report_digest = write_json(report_path, report)

    total = sum(
        (Decimal(item["valor_indenizacao_brl"]) for item in payouts),
        Decimal("0"),
    )
    logger.info(
        "Indenizações: %s apólice(s); total R$ %s.",
        len(payouts),
        _money(total),
    )
    for item in payouts:
        logger.info(
            "INDENIZAÇÃO %s | %s | R$ %s",
            item["apolice"],
            item["municipio"],
            item["valor_indenizacao_brl"],
        )
    logger.info("Alertas: %s apólice(s).", len(alerts))
    for item in alerts:
        logger.info(
            "ALERTA %s | %s | chuva %.3f mm | previsão %.3f mm",
            item["apolice"],
            item["municipio"],
            float(item["chuva_30_dias_mm"]),
            float(item["previsao_7_dias_mm"]),
        )
    logger.info("Conferência manual: %s apólice(s).", len(manual))
    logger.info("Auditoria de indenização: %s.", report_path)
    return {
        "reference_date": reference_date,
        "indemnity_count": len(payouts),
        "alert_count": len(alerts),
        "manual_review_count": len(manual),
        "report_sha256": report_digest,
    }


if __name__ == "__main__":
    calcular_indenizacoes()
