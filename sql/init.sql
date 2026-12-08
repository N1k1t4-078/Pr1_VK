CREATE TABLE public.accounts (
    account_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    owner_name text NOT NULL,
    city text NOT NULL,
    status text NOT NULL CHECK (status IN ('active', 'blocked', 'closed'))
);

INSERT INTO public.accounts (owner_name, city, status)
VALUES ('Анна Орлова', 'Москва', 'active');

CREATE ROLE cdc_reader WITH LOGIN REPLICATION PASSWORD 'cdc_demo';
GRANT CONNECT ON DATABASE operations TO cdc_reader;
GRANT USAGE ON SCHEMA public TO cdc_reader;
GRANT SELECT ON public.accounts TO cdc_reader;

CREATE PUBLICATION accounts_publication FOR TABLE public.accounts;
