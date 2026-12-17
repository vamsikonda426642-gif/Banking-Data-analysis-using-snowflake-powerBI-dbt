USE DATABASE BANKING;
USE SCHEMA STAGING_LAYER;


-- =========================================================
-- 1. CREATE STAGING CARD TABLE
-- =========================================================

CREATE OR REPLACE TABLE STAGING_LAYER.CARD
(
    CARD_ID             TEXT,
    DISP_ID             TEXT,
    TYPE                TEXT,
    CARD_DATE           TEXT,

    _STG_FILE_NAME      TEXT,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       TEXT,
    _COPY_DATA_TS       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
COMMENT = 'This is the Card staging table';


-- =========================================================
-- 2. CREATE STREAM ON STAGING CARD
-- =========================================================

CREATE OR REPLACE STREAM CARD_SCH_STM
ON TABLE STAGING_LAYER.CARD;


-- Check Stream
SELECT *
FROM CARD_SCH_STM;


-- =========================================================
-- 3. LOAD CARD CSV INTO STAGING TABLE
-- =========================================================

COPY INTO STAGING_LAYER.CARD
(
    CARD_ID,
    DISP_ID,
    TYPE,
    CARD_DATE,

    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)
FROM
(
  Select 
     TRIM(t.$1::text,'"') as card_id,
     TRIM(t.$2::TEXT,'"') as disp_id, 
     TRIM(t.$3::TEXT,'"') as type,
TO_DATE(TRIM(t.$4::text,'"'), 'YYMMDD HH24:MI:SS') as ISSUED,
METADATA$FILENAME as _stg_file_name,
     METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts, 
     METADATA$FILE_CONTENT_KEY AS _stg_file_md5, 
     CURRENT_TIMESTAMP AS _copy_data_ts 
from 
      @STAGE_CSV      
      (FILE_FORMAT => 'CSV3', PATTERN => '.*card 1\.csv' ) AS t
);


-- Check Staging Data
SELECT *
FROM STAGING_LAYER.CARD;


-- =========================================================
-- 4. CREATE DIM_CARD TABLE
-- =========================================================

CREATE OR REPLACE TABLE CONSUMPATION_SCH.DIM_CARD
(
    CARD_DIM_KEY        NUMBER AUTOINCREMENT,

    CARD_ID             NUMBER,
    DISP_ID             NUMBER,
    CARD_TYPE           VARCHAR,
    CARD_DATE           DATE,

    _STG_FILE_NAME      VARCHAR,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       VARCHAR,
    _COPY_DATA_TS       TIMESTAMP
);


-- =========================================================
-- 5. MERGE STREAM DATA INTO DIM_CARD
-- =========================================================

MERGE INTO CONSUMPATION_SCH.DIM_CARD AS TARGET

USING
(
    SELECT *
    FROM CARD_SCH_STM
    WHERE METADATA$ACTION = 'INSERT'
) AS SOURCE

ON TARGET.CARD_ID = TRY_TO_NUMBER(SOURCE.CARD_ID)


-- =========================================================
-- MATCHED RECORD
-- =========================================================

WHEN MATCHED THEN
    UPDATE SET

        TARGET.DISP_ID =
            TRY_TO_NUMBER(SOURCE.DISP_ID),

        TARGET.CARD_TYPE =
            SOURCE.TYPE,

        TARGET.CARD_DATE =
            TRY_TO_DATE(SOURCE.CARD_DATE, 'YYMMDD'),

        TARGET._STG_FILE_NAME =
            SOURCE._STG_FILE_NAME,

        TARGET._STG_FILE_LOAD_TS =
            SOURCE._STG_FILE_LOAD_TS,

        TARGET._STG_FILE_MD5 =
            SOURCE._STG_FILE_MD5,

        TARGET._COPY_DATA_TS =
            SOURCE._COPY_DATA_TS


-- =========================================================
-- NEW RECORD
-- =========================================================

WHEN NOT MATCHED THEN

    INSERT
    (
        CARD_ID,
        DISP_ID,
        CARD_TYPE,
        CARD_DATE,

        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS
    )

    VALUES
    (
        TRY_TO_NUMBER(SOURCE.CARD_ID),
        TRY_TO_NUMBER(SOURCE.DISP_ID),
        SOURCE.TYPE,
        TRY_TO_DATE(SOURCE.CARD_DATE, 'YYMMDD'),

        SOURCE._STG_FILE_NAME,
        SOURCE._STG_FILE_LOAD_TS,
        SOURCE._STG_FILE_MD5,
        SOURCE._COPY_DATA_TS
    );


-- =========================================================
-- 6. VALIDATE DIM_CARD
-- =========================================================

SELECT *
FROM CONSUMPATION_SCH.DIM_CARD
ORDER BY CARD_ID;


-- =========================================================
-- 7. CHECK STREAM
-- =========================================================

SELECT *
FROM CARD_SCH_STM;