"""Write the four-sheet CRM hygiene workbook."""

import json
from collections.abc import Iterable, Sequence
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from .g2_cartographer import ContactRole, HoldingGraph

if TYPE_CHECKING:
    from .g3_sanitizer import DuplicateCluster, HygieneMetrics, HygieneROI


def _sheet(
    workbook: Workbook, name: str, headers: Sequence[str], widths: Sequence[int],
    rows: Iterable[Sequence[object]], *, formats: dict[int, str] | None = None,
) -> None:
    sheet = workbook.create_sheet(name)
    sheet.append(headers)
    for cell in sheet[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="18455B")
        cell.alignment = Alignment(wrap_text=True, vertical="center")
    sheet.row_dimensions[1].height = 32
    for index, width in enumerate(widths, 1):
        sheet.column_dimensions[get_column_letter(index)].width = width
    for row_index, row in enumerate(rows, 2):
        for column, value in enumerate(row, 1):
            cell = sheet.cell(row_index, column, value)
            if isinstance(value, str):
                cell.data_type = "s"
            if formats and column in formats and isinstance(value, Decimal):
                cell.number_format = formats[column]
    sheet.freeze_panes = "A2"
    sheet.auto_filter.ref = sheet.dimensions


def _cluster_rows(clusters: Sequence["DuplicateCluster"]) -> Iterable[Sequence[object]]:
    for cluster in clusters:
        evidence = "\n".join(item.model_dump_json() for item in cluster.evidence)
        slaves = ", ".join(cluster.slave_ids)
        parts = max(1, (max(len(evidence), len(slaves)) + 29999) // 30000)
        for part in range(parts):
            start, end = part * 30000, (part + 1) * 30000
            yield (cluster.cluster_id, cluster.entity_type.value, cluster.master_id,
                   slaves[start:end], cluster.confidence, cluster.decision,
                   ", ".join(cluster.reasons), evidence[start:end], part + 1, cluster.merged_slaves)


def write_report(
    path: Path, summary: dict[str, Any], clusters: Sequence["DuplicateCluster"],
    holdings: Sequence[HoldingGraph], before: "HygieneMetrics", after: "HygieneMetrics",
    roi: "HygieneROI",
) -> None:
    """Build an XLSX with numeric KPIs and literal CRM text, then replace it atomically."""
    workbook = Workbook()
    if workbook.active is not None:
        workbook.remove(workbook.active)
    _sheet(workbook, "Индекс чистоты базы", ("Показатель", "До",
           "Прогноз" if summary["dry_run"] else "После прогона"), (38, 24, 24), [
        ("Всего сущностей", before.total_entities, after.total_entities),
        ("Кластеры дублей", len(clusters), summary["remaining_clusters"]),
        ("Лишних дублей", before.duplicate_slaves, after.duplicate_slaves),
        ("Индекс чистоты, %", before.hygiene_index_pct, after.hygiene_index_pct),
        ("B2B-холдинги G2 на момент сканирования", len(holdings), None),
        ("ID пакетного прогона", summary["batch_run_id"], None),
    ], formats={2: "0.00", 3: "0.00"})
    _sheet(workbook, "Кластеры дублей",
           ("cluster_id", "Тип", "master_id", "slave_ids", "confidence", "Решение",
            "Причины", "Подтверждающие цитаты", "Часть записи", "Слито"),
           (20, 16, 16, 30, 16, 25, 37, 80, 16, 12), _cluster_rows(clusters),
           formats={5: "0.0000"})
    _sheet(workbook, "B2B-группы", ("group_id", "Головная компания", "Филиалы", "ЛПР / закупщики",
           "LTV, ₽", "Активные сделки", "Открытая дебиторка, ₽"), (24, 36, 45, 45, 18, 18, 22), (
        (group.group_id,
         next((f"{company.name} #{company.company_id}" for company in group.companies
               if company.company_id == group.head_company_id), group.head_company_id),
         json.dumps([f"{company.name} #{company.company_id}" for company in group.companies
                     if company.company_id != group.head_company_id], ensure_ascii=False),
         json.dumps([f"{contact.name} #{contact.contact_id} ({', '.join(contact.roles)})"
                     for contact in group.contacts
                     if ContactRole.DECISION_MAKER in contact.roles
                     or ContactRole.BUYER in contact.roles], ensure_ascii=False),
         group.total_ltv_rub, group.active_deals_count, group.open_receivables_rub)
        for group in holdings
    ), formats={5: "0.00", 7: "0.00"})
    _sheet(workbook, "Прогноз ROI и лицензий", ("Показатель", "В месяц"), (49, 22), [
        ("Часы менеджеров", roi.manager_hours_month),
        ("Часы РОПа", roi.supervisor_hours_month),
        ("Экономия трудозатрат, ₽", roi.labor_savings_rub_month),
        ("Потенциально освобождаемые лицензии", roi.potential_seats),
        ("Экономия на лицензиях, ₽", roi.license_savings_rub_month),
    ], formats={2: "0.00"})
    if path.suffix.lower() != ".xlsx":
        raise ValueError("report path must end in .xlsx")
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".xlsx", delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        workbook.save(staged)
        staged.replace(path)
    finally:
        workbook.close()
        staged.unlink(missing_ok=True)
