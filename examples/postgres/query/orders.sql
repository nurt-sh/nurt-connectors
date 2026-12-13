-- The example's own table, dropped where the database holds one and made again: 1,000 orders
-- placed a day ago, each changed a second after the order before it, with the index a read by
-- `updated_at` wants. `updated_at` takes the time of an insert by default; an update sets it
-- itself. The notice that a first `DROP` finds no table is left unsaid.
SET client_min_messages = warning;
DROP TABLE IF EXISTS public.nurt_example_orders;
CREATE TABLE public.nurt_example_orders (
    id bigint PRIMARY KEY,
    customer text NOT NULL,
    status text NOT NULL DEFAULT 'placed',
    total numeric(10, 2) NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX nurt_example_orders_updated_at ON public.nurt_example_orders (updated_at, id);
INSERT INTO public.nurt_example_orders (id, customer, total, updated_at)
    SELECT i, 'customer ' || i % 100, i * 1.25, now() - interval '1 day' + i * interval '1 second'
    FROM generate_series(1, 1000) AS i;
