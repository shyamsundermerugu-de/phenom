CREATE TABLE IF NOT EXISTS public.customers (
    customer_id BIGINT,
    name VARCHAR(256),
    email VARCHAR(256)
);

CREATE TABLE IF NOT EXISTS public.orders (
    order_id BIGINT,
    customer_id BIGINT,
    amount DECIMAL(18, 2)
);

CREATE TABLE IF NOT EXISTS public.products (
    product_id BIGINT,
    name VARCHAR(256),
    price DECIMAL(18, 2)
);

CREATE TABLE IF NOT EXISTS public.employee (
    employee_id BIGINT NOT NULL,
    name VARCHAR(256),
    department VARCHAR(256),
    email VARCHAR(256),
    active BOOLEAN
);

CREATE TABLE IF NOT EXISTS public.etl_table_metadata (
    schema_name VARCHAR(128) NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    source_name VARCHAR(128) NOT NULL,
    load_type VARCHAR(32) NOT NULL,
    source_config VARCHAR(65535),
    active BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMP NOT NULL DEFAULT GETDATE(),
    PRIMARY KEY (schema_name, table_name)
);

CREATE TABLE IF NOT EXISTS public.etl_column_metadata (
    schema_name VARCHAR(128) NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    column_name VARCHAR(128) NOT NULL,
    data_type VARCHAR(128) NOT NULL,
    ordinal_position INTEGER NOT NULL,
    nullable BOOLEAN NOT NULL,
    PRIMARY KEY (schema_name, table_name, column_name)
);

-- Example centralized registry entries.
-- source_config must be valid JSON. Secrets should use environment placeholders
-- such as ${SQLSERVER_PASSWORD}; those placeholders are expanded at runtime.
DELETE FROM public.etl_table_metadata
WHERE schema_name = 'public' AND table_name = 'employee';

INSERT INTO public.etl_table_metadata
(schema_name, table_name, source_name, load_type, source_config, active)
VALUES ('public', 'employee',
        'employee_kafka', 'streaming',
        '{"transport":"kafka","topic":"employee","truncate":false,"batch_size":500}', TRUE);

DELETE FROM public.etl_column_metadata
WHERE schema_name = 'public' AND table_name = 'employee';

INSERT INTO public.etl_column_metadata
(schema_name, table_name, column_name, data_type, ordinal_position, nullable)
VALUES
('public','employee','employee_id','BIGINT',1,FALSE),
('public','employee','name','VARCHAR(256)',2,TRUE),
('public','employee','department','VARCHAR(256)',3,TRUE),
('public','employee','email','VARCHAR(256)',4,TRUE),
('public','employee','active','BOOLEAN',5,TRUE);
