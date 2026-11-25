
BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;
DO $$
DECLARE
  frozen bigint;
  applied integer;
  duplicated integer;
BEGIN
  SELECT requires_through INTO STRICT frozen FROM proposals WHERE collection='handoff' AND id='to-shadow';
  SELECT count(*) INTO applied FROM route_history WHERE collection='handoff' AND epoch IN (2,3);
  IF applied <> 2 THEN
    RAISE EXCEPTION 'expected cutover and rollback in physical route history';
  END IF;
  IF EXISTS (
    SELECT seq,artifact,label,version,value,deleted,author,category,previous
    FROM revisions WHERE collection='handoff' AND seq<=frozen
    EXCEPT
    SELECT seq,artifact,label,version,value,deleted,author,category,previous
    FROM shadow_revisions WHERE collection='handoff' AND seq<=frozen
  ) THEN
    RAISE EXCEPTION 'shadow history differs at frozen proposal boundary';
  END IF;
  SELECT count(*) INTO duplicated FROM (
    SELECT event_id FROM receipts WHERE collection='handoff' AND subscription='all-tags'
    GROUP BY event_id HAVING count(*)>1
  ) repeated;
  IF duplicated <> 0 THEN
    RAISE EXCEPTION 'duplicate effect at subscription';
  END IF;
  IF EXISTS (SELECT 1 FROM witnesses WHERE collection='handoff' AND copied<>last_seq-first_seq+1) THEN
    RAISE EXCEPTION 'bad witness range';
  END IF;
END;
$$;
SELECT epoch,source,through,request FROM route_history WHERE collection='handoff' ORDER BY epoch;
SELECT id AS collection,tail,source,epoch,mirror_after FROM collections WHERE id='handoff';
SELECT collection,published,received FROM delivery_state WHERE collection='handoff';
ROLLBACK;
