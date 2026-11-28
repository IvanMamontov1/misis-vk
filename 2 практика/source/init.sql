-- Операционная БД биллинга: справочник лицевых счетов.
CREATE TABLE accounts (
    account_id  int PRIMARY KEY,
    account_no  text NOT NULL UNIQUE,
    owner_name  text NOT NULL,
    city        text NOT NULL,
    status      text NOT NULL CHECK (status IN ('active', 'blocked', 'closed')),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- before-образ строки целиком в WAL: Debezium отдаст старые значения при UPDATE/DELETE
ALTER TABLE accounts REPLICA IDENTITY FULL;

INSERT INTO accounts (account_id, account_no, owner_name, city, status)
SELECT i,
       'LS-' || lpad(i::text, 6, '0'),
       (ARRAY['Иванов И.И.','Петрова А.С.','Сидоров П.П.','Кузнецова Е.В.','Смирнов Д.А.',
              'Попова М.Н.','Волков С.Г.','Соколова О.Л.','Морозов К.Б.','Новикова Т.Р.'])[1 + (i - 1) % 10],
       (ARRAY['Москва','Казань','Самара','Пермь','Тверь'])[1 + (i - 1) % 5],
       'active'
FROM generate_series(1, 20) AS i;
