-- Scenario 2: UPDATE operations
-- This scenario tests update replication with chaos

-- First, insert some baseline records. val = 1..50 is far below 10000, so a row has
-- val >= 10000 only after the UPDATE below: the verification (50 rows with val >= 10000)
-- fails when the UPDATE was not replicated. With random values a row was already >= 10000 with
-- probability 99%, so a lost UPDATE went unnoticed in about 60% of the runs.
DO $$
DECLARE
    i INT;
BEGIN
    FOR i IN 1..50 LOOP
        INSERT INTO public.t1 (val, col1, col2)
        VALUES (
            i,
            md5('s2-a-' || i)::uuid,
            md5('s2-b-' || i)::uuid
        );
    END LOOP;
END $$;

-- Update records with a specific pattern
UPDATE public.t1 
SET val = val + 10000;
