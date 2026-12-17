

/* ============================================================
   STEP 1: CREATE STAGING TABLE
   ============================================================ */

CREATE OR REPLACE TABLE STAGING_LAYER.TXN
(
    TRANS_ID            TEXT,
    ACCOUNT_ID          TEXT,
    TXN_DATE            TEXT,
    TXN_TYPE            TEXT,
    OPERATION           TEXT,
    PURPOSE             TEXT,
    BANK                TEXT,
    ACCOUNT_PARTNER_ID  TEXT,
    AMOUNT              TEXT,
    BALANCE             TEXT,

    _STG_FILE_NAME      TEXT,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       TEXT,
    _COPY_DATA_TS       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);


/* ============================================================
   STEP 2: COPY DATA FROM STAGE INTO STAGING_LAYER
   ============================================================ */

COPY INTO STAGING_LAYER.TXN
(
    TRANS_ID,
    ACCOUNT_ID,
    TXN_DATE,
    TXN_TYPE,
    OPERATION,
    AMOUNT,
    BALANCE,
    PURPOSE,
    BANK,
    ACCOUNT_PARTNER_ID,
    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)
FROM
(
Select 
     t.$1::Text as trans_id,
     t.$2::Text as account_id,
     t.$3::Text as Date,
     t.$4::Text as Type,
     t.$5::text as operation,
     t.$6::NUMBER as Amount, 
     t.$7::NUMBER as balance, 
     t.$8::text as Purpose, 
     t.$9::TEXT as bank, 
     t.$10::TEXT as account_partern_id,
     METADATA$FILENAME as _stg_file_name,
     METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts, 
     METADATA$FILE_CONTENT_KEY AS _stg_file_md5, 
     CURRENT_TIMESTAMP AS _copy_data_ts 
     FROM @STAGE_CSV ( FILE_FORMAT => 'CSV1', PATTERN => '.*trnx_16 1\.csv' ) AS t
);


/* ============================================================
   STEP 3: CREATE STREAM ON STAGING TABLE
   ============================================================ */

CREATE OR REPLACE STREAM STAGING_LAYER.TXN_SCH_STM
ON TABLE STAGING_LAYER.TXN;

Select *from  STAGING_LAYER.TXN;

/* ============================================================
   STEP 4: CREATE CLEAN LAYER
   ============================================================ */

CREATE OR REPLACE TABLE CLEAN_SCH.TXN
(
    TRANS_ID            NUMBER,
    ACCOUNT_ID          NUMBER,
    TXN_DATE            TEXT,
    TXN_TYPE            VARCHAR,
    OPERATION           VARCHAR,
    PURPOSE             VARCHAR,
    BANK                VARCHAR,
    ACCOUNT_PARTNER_ID  NUMBER,
    AMOUNT              NUMBER(15,2),
    BALANCE             NUMBER(15,2),

    ROW_HASH            VARCHAR,

    _STG_FILE_NAME      VARCHAR,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       VARCHAR,
    _COPY_DATA_TS       TIMESTAMP
);


/* ============================================================
   STEP 5: LOAD / MERGE STREAM DATA INTO CLEAN LAYER
   ============================================================ */

MERGE INTO CLEAN_SCH.TXN AS TARGET

USING
(
    SELECT
        TRY_TO_NUMBER(TRANS_ID) AS TRANS_ID,
        TRY_TO_NUMBER(ACCOUNT_ID) AS ACCOUNT_ID,
        TXN_DATE,
        NULLIF(TRIM(TXN_TYPE), '') AS TXN_TYPE,
        NULLIF(TRIM(OPERATION), '') AS OPERATION,
        NULLIF(TRIM(PURPOSE), '') AS PURPOSE,
        NULLIF(TRIM(BANK), '') AS BANK,

        TRY_TO_NUMBER(
            NULLIF(TRIM(ACCOUNT_PARTNER_ID), '')
        ) AS ACCOUNT_PARTNER_ID,

        TRY_TO_NUMBER(
            NULLIF(TRIM(AMOUNT), '')
        ) AS AMOUNT,

        TRY_TO_NUMBER(
            NULLIF(TRIM(BALANCE), '')
        ) AS BALANCE,

        SHA2(
            CONCAT_WS(
                '|',
                COALESCE(TRANS_ID, ''),
                COALESCE(ACCOUNT_ID, ''),
                COALESCE(TXN_DATE, ''),
                COALESCE(TXN_TYPE, ''),
                COALESCE(OPERATION, ''),
                COALESCE(PURPOSE, ''),
                COALESCE(BANK, ''),
                COALESCE(ACCOUNT_PARTNER_ID, ''),
                COALESCE(AMOUNT, ''),
                COALESCE(BALANCE, '')
            ),
            256
        ) AS ROW_HASH,

        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS

    FROM STAGING_LAYER.TXN_SCH_STM
    WHERE METADATA$ACTION = 'INSERT'
) AS SOURCE

ON TARGET.TRANS_ID = SOURCE.TRANS_ID


WHEN MATCHED
     AND TARGET.ROW_HASH <> SOURCE.ROW_HASH

THEN UPDATE SET

    TARGET.ACCOUNT_ID = SOURCE.ACCOUNT_ID,
    TARGET.TXN_DATE = SOURCE.TXN_DATE,
    TARGET.TXN_TYPE = SOURCE.TXN_TYPE,
    TARGET.OPERATION = SOURCE.OPERATION,
    TARGET.PURPOSE = SOURCE.PURPOSE,
    TARGET.BANK = SOURCE.BANK,
    TARGET.ACCOUNT_PARTNER_ID = SOURCE.ACCOUNT_PARTNER_ID,
    TARGET.AMOUNT = SOURCE.AMOUNT,
    TARGET.BALANCE = SOURCE.BALANCE,
    TARGET.ROW_HASH = SOURCE.ROW_HASH,

    TARGET._STG_FILE_NAME = SOURCE._STG_FILE_NAME,
    TARGET._STG_FILE_LOAD_TS = SOURCE._STG_FILE_LOAD_TS,
    TARGET._STG_FILE_MD5 = SOURCE._STG_FILE_MD5,
    TARGET._COPY_DATA_TS = SOURCE._COPY_DATA_TS


WHEN NOT MATCHED THEN

INSERT
(
    TRANS_ID,
    ACCOUNT_ID,
    TXN_DATE,
    TXN_TYPE,
    OPERATION,
    PURPOSE,
    BANK,
    ACCOUNT_PARTNER_ID,
    AMOUNT,
    BALANCE,
    ROW_HASH,

    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)

VALUES
(
    SOURCE.TRANS_ID,
    SOURCE.ACCOUNT_ID,
    SOURCE.TXN_DATE,
    SOURCE.TXN_TYPE,
    SOURCE.OPERATION,
    SOURCE.PURPOSE,
    SOURCE.BANK,
    SOURCE.ACCOUNT_PARTNER_ID,
    SOURCE.AMOUNT,
    SOURCE.BALANCE,
    SOURCE.ROW_HASH,

    SOURCE._STG_FILE_NAME,
    SOURCE._STG_FILE_LOAD_TS,
    SOURCE._STG_FILE_MD5,
    SOURCE._COPY_DATA_TS
);


Select *from clean_sch.txn limit 5

/* ============================================================
   STEP 6: CREATE FACT_TXN IN CONSUMPTION LAYER
   ============================================================ */

CREATE OR REPLACE TABLE CONSUMPATION_SCH.FACT_TXN
(
    TXN_DIM_KEY         NUMBER AUTOINCREMENT,

    TRANS_ID            NUMBER,
    ACCOUNT_KEY         NUMBER,
    ACCOUNT_ID          NUMBER,

    TXN_DATE            DATE,
    TXN_TYPE            VARCHAR,
    OPERATION           VARCHAR,
    PURPOSE             VARCHAR,
    BANK                VARCHAR,
    ACCOUNT_PARTNER_ID  NUMBER,

    AMOUNT              NUMBER(15,2),
    BALANCE             NUMBER(15,2),

    ROW_HASH            VARCHAR,

    _STG_FILE_NAME      VARCHAR,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       VARCHAR,
    _COPY_DATA_TS       TIMESTAMP
);


/* ============================================================
   STEP 7: MERGE CLEAN DATA INTO FACT_TXN
   ============================================================ */

MERGE INTO CONSUMPATION_SCH.FACT_TXN AS TARGET

USING
(
    SELECT
        C.TRANS_ID,

        A.ACCOUNT_DIM_KEY,
        C.ACCOUNT_ID,

        C.TXN_DATE,
        C.TXN_TYPE,
        C.OPERATION,
        C.PURPOSE,
        IFNULL(C.BANK,'NO Bank') as BANK ,
        IFNULL(C.ACCOUNT_PARTNER_ID,0) as ACCOUNT_PARTNER_ID,

        C.AMOUNT,
        C.BALANCE,

        C.ROW_HASH,

        C._STG_FILE_NAME,
        C._STG_FILE_LOAD_TS,
        C._STG_FILE_MD5,
        C._COPY_DATA_TS

    FROM CLEAN_SCH.TXN C

    LEFT JOIN CONSUMPATION_SCH.DIM_ACCOUNT A
        ON A.ACCOUNT_ID = C.ACCOUNT_ID

) AS SOURCE

ON TARGET.TRANS_ID = SOURCE.TRANS_ID

--- Select *from Consumpation_SCh.DIM_ACCOUNT
WHEN MATCHED
     AND TARGET.ROW_HASH <> SOURCE.ROW_HASH

THEN UPDATE SET

    TARGET.ACCOUNT_KEY = SOURCE.ACCOUNT_DIM_KEY,
    TARGET.ACCOUNT_ID = SOURCE.ACCOUNT_ID,
    TARGET.TXN_DATE = SOURCE.TXN_DATE,
    TARGET.TXN_TYPE = SOURCE.TXN_TYPE,
    TARGET.OPERATION = SOURCE.OPERATION,
    TARGET.PURPOSE = SOURCE.PURPOSE,
    TARGET.BANK = SOURCE.BANK,
    TARGET.ACCOUNT_PARTNER_ID = SOURCE.ACCOUNT_PARTNER_ID,
    TARGET.AMOUNT = SOURCE.AMOUNT,
    TARGET.BALANCE = SOURCE.BALANCE,
    TARGET.ROW_HASH = SOURCE.ROW_HASH,

    TARGET._STG_FILE_NAME = SOURCE._STG_FILE_NAME,
    TARGET._STG_FILE_LOAD_TS = SOURCE._STG_FILE_LOAD_TS,
    TARGET._STG_FILE_MD5 = SOURCE._STG_FILE_MD5,
    TARGET._COPY_DATA_TS = SOURCE._COPY_DATA_TS


WHEN NOT MATCHED THEN

INSERT
(
    TRANS_ID,
    ACCOUNT_KEY,
    ACCOUNT_ID,

    TXN_DATE,
    TXN_TYPE,
    OPERATION,
    PURPOSE,
    BANK,
    ACCOUNT_PARTNER_ID,

    AMOUNT,
    BALANCE,
    ROW_HASH,

    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)

VALUES
(
    SOURCE.TRANS_ID,
    SOURCE.ACCOUNT_DIM_KEY,
    SOURCE.ACCOUNT_ID,

    SOURCE.TXN_DATE,
    SOURCE.TXN_TYPE,
    SOURCE.OPERATION,
    SOURCE.PURPOSE,
    SOURCE.BANK,
    SOURCE.ACCOUNT_PARTNER_ID,

    SOURCE.AMOUNT,
    SOURCE.BALANCE,
    SOURCE.ROW_HASH,

    SOURCE._STG_FILE_NAME,
    SOURCE._STG_FILE_LOAD_TS,
    SOURCE._STG_FILE_MD5,
    SOURCE._COPY_DATA_TS
);



Select *from CONSUMPATION_SCH.FACT_TXN order by TRANS_ID
 
Select *from CLEAN_SCH.TXN order by trans_id

Select *from STAGING_LAYER.TXN order by TRANS_ID
