-- The upstream contract must provide a globally unique MEMBER_ID and preferably
-- SOURCE_UPDATED_AT (business-effective update timestamp). INGESTED_AT is only a
-- fallback "latest arrival wins" timestamp, not proof of business recency.

-- Quarantine ID collisions: same global ID attached to different names.
INSERT INTO SKYPOINTS.DQ_REJECTS (SOURCE_FILE, SOURCE_ROW_NUMBER, MEMBER_ID, ISSUE_CODE, ISSUE_DETAIL)
SELECT SOURCE_FILE, SOURCE_ROW_NUMBER, MEMBER_ID,
       'GLOBAL_IDENTITY_COLLISION_DIFFERENT_NAMES',
       'Same MEMBER_ID is associated with more than one normalized MEMBER_NAME'
FROM SKYPOINTS.STG_MEMBER
WHERE MEMBER_ID IN (
    SELECT MEMBER_ID
    FROM SKYPOINTS.STG_MEMBER
    GROUP BY MEMBER_ID
    HAVING COUNT(DISTINCT LOWER(TRIM(MEMBER_NAME))) > 1
);

-- Example for India. Repeat the same MERGE for AU, USA, PHIL, CAN, etc.
-- Only IDs without a name collision are eligible.
MERGE INTO SKYPOINTS.MEMBER_IND T
USING (
    SELECT *
    FROM SKYPOINTS.STG_MEMBER S
    WHERE COUNTRY = 'IND'
      AND MEMBER_ID NOT IN (
          SELECT MEMBER_ID
          FROM SKYPOINTS.STG_MEMBER
          GROUP BY MEMBER_ID
          HAVING COUNT(DISTINCT LOWER(TRIM(MEMBER_NAME))) > 1
      )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY MEMBER_ID
        ORDER BY COALESCE(SOURCE_UPDATED_AT, INGESTED_AT) DESC,
                 INGESTED_AT DESC, SOURCE_FILE DESC, SOURCE_ROW_NUMBER DESC
    ) = 1
) S
ON T.MEMBER_ID = S.MEMBER_ID
WHEN MATCHED AND COALESCE(S.SOURCE_UPDATED_AT, S.INGESTED_AT)
                    >= COALESCE(T.SOURCE_UPDATED_AT, T.INGESTED_AT)
    THEN UPDATE SET
        MEMBER_NAME = S.MEMBER_NAME,
        ENROLLMENT_DATE = S.ENROLLMENT_DATE,
        FLIGHT_DATE = S.FLIGHT_DATE,
        TIER_CODE = S.TIER_CODE,
        COUNTRY = S.COUNTRY,
        DOB = S.DOB,
        AGE = S.AGE,
        STALE_MEMBER = S.STALE_MEMBER,
        SOURCE_FILE = S.SOURCE_FILE,
        SOURCE_ROW_NUMBER = S.SOURCE_ROW_NUMBER,
        SOURCE_UPDATED_AT = S.SOURCE_UPDATED_AT,
        INGESTED_AT = S.INGESTED_AT,
        RECORD_HASH = S.RECORD_HASH
WHEN NOT MATCHED THEN INSERT (
    MEMBER_ID, MEMBER_NAME, ENROLLMENT_DATE, FLIGHT_DATE, TIER_CODE, COUNTRY,
    DOB, AGE, STALE_MEMBER, SOURCE_FILE, SOURCE_ROW_NUMBER,
    SOURCE_UPDATED_AT, INGESTED_AT, RECORD_HASH
) VALUES (
    S.MEMBER_ID, S.MEMBER_NAME, S.ENROLLMENT_DATE, S.FLIGHT_DATE, S.TIER_CODE, S.COUNTRY,
    S.DOB, S.AGE, S.STALE_MEMBER, S.SOURCE_FILE, S.SOURCE_ROW_NUMBER,
    S.SOURCE_UPDATED_AT, S.INGESTED_AT, S.RECORD_HASH
);

-- Country moves: after resolving the latest global record, remove that ID from
-- every non-current country target. Example cleanup for India target:
DELETE FROM SKYPOINTS.MEMBER_AU T
USING SKYPOINTS.STG_MEMBER L
WHERE T.MEMBER_ID = L.MEMBER_ID
  AND L.COUNTRY <> 'AU'
  AND L.MEMBER_ID NOT IN (
      SELECT MEMBER_ID FROM SKYPOINTS.STG_MEMBER
      GROUP BY MEMBER_ID
      HAVING COUNT(DISTINCT LOWER(TRIM(MEMBER_NAME))) > 1
  );

-- Repeat cleanup against each country table, comparing with the globally latest
-- eligible staging record. In production, materialize that latest-record set once
-- (e.g. SKYPOINTS.CURR_MEMBER) and use it for all country merges/deletes.
