# Эксплуатация B24_Graph_Entity-Resolver 1.0.0

## Запуск и мониторинг

Разместите локальный `.env` по [шаблону](../.env.example). Для облака задайте `B24_WEBHOOK_URL`, `B24_OUTBOUND_TOKEN`, `G1_HMAC_SECRET`, ключ и модели LLM, бюджет и ставки из шаблона. Ограничьте права доступа к `.env`, SQLite и Excel: они могут содержать секреты, доказательства и снимки CRM.

```powershell
$python = '.venv/Scripts/python.exe'
& $python -m b24_graph_entity_resolver.cli serve --host 127.0.0.1 --port 8051 --db var/portal.sqlite --policy policies/default_resolver.yaml --mode cloud --judge llm
```

Проверяйте `GET http://127.0.0.1:8051/health` из локального мониторинга. Ожидайте HTTP 200, `status=ok`, `sqlite_journal_mode=wal`. Следите за `limiter_rps` и `remaining_daily_budget_rub`. Доступность облачного REST проверяйте отдельным безопасным чтением. На входном HTTPS-прокси публикуйте только `POST /webhooks/bitrix24`. Операторы открывают [локальную панель](http://127.0.0.1:8051/ui) с доверенного узла.

## MANUAL_REVIEW и pending

1. В `/ui` откройте кейс. Сверьте исходные карточки, цитаты, ИНН, ответственных и сделки. Утвердите допущенную пару или отклоните кейс. При изменении ревизии обновите страницу и повторно проверьте карточки.
2. При неопределённом исходе найдите `merge_id` в журнале панели или через `inspect-audit --db var/portal.sqlite`. Сверьте MASTER, SLAVE, историю CRM и привязки. При подтверждённом слиянии укажите `--outcome merged`, при подтверждённом отсутствии слияния — `--outcome not-merged`. До подтверждения оставьте операцию на сверке.
3. Для неопределённого восстановления найдите маркер `RESTORED_FROM_UNDO`. При наличии единственной восстановленной карточки используйте `resume-rollback`. При подтверждённом отсутствии карточки используйте `restore-not-created`, затем повторите `rollback-merge`.

```powershell
& $python -m b24_graph_entity_resolver.cli reconcile-merge --db var/portal.sqlite --mode cloud --merge-id <operation_id> --outcome merged
```

## Граф и периодический аудит

До G2 загрузите принятые карточки COMPANY и CONTACT через `SQLiteStore.save_graph_node`, выполните `map-holdings --dry-run`, проверьте состав групп, поля `UF_CRM_GROUP_*` и параметры `--invoice-stage`. Публикацию выполняйте после проверки, убрав `--dry-run`.

Запускайте G3 еженедельно вне пика или по согласованному окну. Настройте запуск из корня проекта, архивирование XLSX по внутренней политике и контроль кода возврата, статуса и времени отчёта. Просматривайте кластеры, ручные кейсы, B2B-группы и прогноз ROI. Пакетное применение требует отдельного решения оператора.

```powershell
& $python -m b24_graph_entity_resolver.cli sanitize-db --db var/portal.sqlite --policy policies/default_resolver.yaml --mode cloud --dry-run --report-out var/entity_hygiene_report.xlsx
```

## Аварийная компенсация

Приостановите конкурирующие мутации по затронутым карточкам. Сохраните согласованную резервную копию SQLite через SQLite backup, затем сверяйте ID операции и снимок. Для цепочки связанных слияний идите от последней операции к первой. Получите новый ID, проверьте восстановленные каналы, основную и дополнительные связи сделок через REST и поля MASTER. Зафиксируйте итог `ROLLED_BACK`. Если исход остался неопределённым, вернитесь к процедуре сверки.

```powershell
& $python -m b24_graph_entity_resolver.cli rollback-merge --db var/portal.sqlite --mode cloud --merge-id <operation_id>
```

Облачная компенсация выполняется через CLI. Для лида со сделками предварительно проверьте возможность записи `crm.deal.LEAD_ID`. [Контракты](contracts.md) · [Облачная приёмка](live_smoke_report.md)

