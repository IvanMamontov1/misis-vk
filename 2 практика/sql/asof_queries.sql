-- Запросы к SCD2 в Lakehouse. Метки mark_N - моменты между волнами изменений (вывод changes.sql).

-- 1. Полная история изменённых счетов
SELECT account_id, owner_name, city, status, source_op,
       format_datetime(valid_from, 'HH:mm:ss.SSS') AS valid_from,
       CASE WHEN year(valid_to) = 9999 THEN '∞' ELSE format_datetime(valid_to, 'HH:mm:ss.SSS') END AS valid_to,
       is_current
FROM lakehouse.silver.dim_account_scd2
WHERE account_id IN (1, 2, 3, 4, 20, 21)
ORDER BY account_id, valid_from;

-- 2. "Кто был владельцем счёта 1 на момент T?" - для каждой метки
SELECT m.mark, d.owner_name, d.status
FROM (VALUES ('mark_0', TIMESTAMP '2026-11-25 19:24:44.675 UTC'),
             ('mark_1', TIMESTAMP '2026-11-25 19:25:00.687 UTC'),
             ('mark_2', TIMESTAMP '2026-11-25 19:25:16.698 UTC'),
             ('mark_3', TIMESTAMP '2026-11-25 19:25:32.709 UTC')) AS m(mark, t)
LEFT JOIN lakehouse.silver.dim_account_scd2 d
       ON d.account_id = 1 AND m.t >= d.valid_from AND m.t < d.valid_to
ORDER BY m.mark;

-- 3. "Какой статус был у счёта 3 до закрытия?" - предпоследняя версия перед status='closed'
SELECT prev_status, closed_at
FROM (SELECT status,
             lag(status) OVER (ORDER BY valid_from) AS prev_status,
             valid_from AS closed_at
      FROM lakehouse.silver.dim_account_scd2 WHERE account_id = 3)
WHERE status = 'closed';

-- 4. Срез всего справочника на mark_1 (сколько счетов в каком статусе было тогда)
SELECT status, count(*) AS accounts
FROM lakehouse.silver.dim_account_scd2
WHERE TIMESTAMP '2026-11-25 19:25:00.687 UTC' >= valid_from
  AND TIMESTAMP '2026-11-25 19:25:00.687 UTC' < valid_to
GROUP BY status ORDER BY status;

-- 5. Контроль: версии и текущие записи; удалённый счёт 20 не имеет текущей версии
SELECT count(*) AS versions, count_if(is_current) AS current_rows,
       count(DISTINCT account_id) AS accounts_ever,
       count_if(account_id = 20 AND is_current) AS deleted_20_current
FROM lakehouse.silver.dim_account_scd2;

-- 6. Bronze: сырые CDC-события по типам операций
SELECT op, count(*) AS events FROM lakehouse.bronze.accounts_cdc_raw GROUP BY op ORDER BY op;

-- 7. Снапшоты Iceberg таблицы SCD2: один MERGE на микробатч
SELECT format_datetime(committed_at, 'HH:mm:ss') AS committed_at, operation,
       element_at(summary, 'added-records') AS added, element_at(summary, 'deleted-records') AS deleted,
       element_at(summary, 'total-records') AS total
FROM lakehouse.silver."dim_account_scd2$snapshots" ORDER BY committed_at;
