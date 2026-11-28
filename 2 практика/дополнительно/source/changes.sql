-- Нагрузка на источник: три волны бизнес-изменений с паузами.
-- Метки mark_* печатаются, чтобы потом спрашивать Lakehouse "как было на момент mark_N".
\echo '--- mark_0 (до изменений)'
SELECT 'mark_0' AS mark, now() AS at;
SELECT pg_sleep(15);

-- Волна 1: смена владельца, переезд, блокировка
UPDATE accounts SET owner_name = 'Орлова В.К.', updated_at = now() WHERE account_id = 1;
UPDATE accounts SET city = 'Сочи',              updated_at = now() WHERE account_id = 2;
UPDATE accounts SET status = 'blocked',          updated_at = now() WHERE account_id = 3;
\echo '--- mark_1 (после волны 1)'
SELECT pg_sleep(1);
SELECT 'mark_1' AS mark, now() AS at;
SELECT pg_sleep(15);

-- Волна 2: счёт 1 снова меняет владельца, счёт 3 разблокирован, новый счёт, удаление
UPDATE accounts SET owner_name = 'Белов Р.Н.', updated_at = now() WHERE account_id = 1;
UPDATE accounts SET status = 'active',          updated_at = now() WHERE account_id = 3;
INSERT INTO accounts (account_id, account_no, owner_name, city, status)
VALUES (21, 'LS-000021', 'Захаров Л.М.', 'Казань', 'active');
DELETE FROM accounts WHERE account_id = 20;
\echo '--- mark_2 (после волны 2)'
SELECT pg_sleep(1);
SELECT 'mark_2' AS mark, now() AS at;
SELECT pg_sleep(15);

-- Волна 3: две правки одного счёта в одной транзакции (попадут в один микробатч), закрытие счёта
BEGIN;
UPDATE accounts SET city = 'Тула',     updated_at = now() WHERE account_id = 4;
UPDATE accounts SET status = 'blocked', updated_at = now() WHERE account_id = 4;
COMMIT;
UPDATE accounts SET status = 'closed', updated_at = now() WHERE account_id = 3;
\echo '--- mark_3 (после волны 3)'
SELECT pg_sleep(1);
SELECT 'mark_3' AS mark, now() AS at;
