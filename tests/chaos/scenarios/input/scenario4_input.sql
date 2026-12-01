-- Scenario 4: Mixed operations (INSERT, UPDATE, DELETE)
-- This scenario tests complex transaction patterns under chaos
--
-- Fully deterministic: every run inserts the same rows, so the UPDATE and the DELETE always hit
-- the same rows and the end state is always 55 rows, 4 of them with val = 999999 and none with
-- val < 100000 (the verification files check exactly that). With random values the UPDATE matched
-- no row in about 1 run in 800 and the verification could then never pass.

-- Insert batch 1: val = 30000, 60000, ..., 900000 (30 rows)
DO $$
DECLARE
    i INT;
BEGIN
    FOR i IN 1..30 LOOP
        INSERT INTO public.t1 (val, col1, col2)
        VALUES (
            i * 30000,
            md5('s4-batch1-a-' || i)::uuid,
            md5('s4-batch1-b-' || i)::uuid
        );
    END LOOP;
END $$;

SELECT pg_sleep(1);

-- Update some records: the 4 rows with val 810000..900000 become 999999 (UPDATE 4)
UPDATE public.t1
SET val = 999999
WHERE val > 800000;

SELECT pg_sleep(1);

-- Insert batch 2: val = 40000, 80000, ..., 800000 (20 rows, none above 800000)
DO $$
DECLARE
    i INT;
BEGIN
    FOR i IN 1..20 LOOP
        INSERT INTO public.t1 (val, col1, col2)
        VALUES (
            i * 40000,
            md5('s4-batch2-a-' || i)::uuid,
            md5('s4-batch2-b-' || i)::uuid
        );
    END LOOP;
END $$;


-- Delete some records: 30000, 60000, 90000 of batch 1 and 40000, 80000 of batch 2 (DELETE 5)
DELETE FROM public.t1 WHERE val < 100000;

-- Final insert: val = 500001, ..., 500010 (10 rows, inserted after the DELETE)
DO $$
DECLARE
    i INT;
BEGIN
    FOR i IN 1..10 LOOP
        INSERT INTO public.t1 (val, col1, col2)
        VALUES (
            500000 + i,
            md5('s4-final-a-' || i)::uuid,
            md5('s4-final-b-' || i)::uuid
        );
    END LOOP;
END $$;
