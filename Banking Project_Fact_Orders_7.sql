/* ============================================================
   STEP 1: CREATE STAGING TABLE
   ============================================================ */

CREATE OR REPLACE TABLE STAGING_LAYER.ORDERS
(
    ORDER_ID            TEXT,
    ACCOUNT_ID          TEXT,
    BANK_TO             TEXT,
    ACCOUNT_TO          TEXT,
    AMOUNT              TEXT,

    _STG_FILE_NAME      TEXT,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       TEXT,
    _COPY_DATA_TS       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);


/* ============================================================
   STEP 2: COPY DATA FROM STAGE INTO STAGING_LAYER
   ============================================================ */

COPY INTO STAGING_LAYER.ORDERS
(
    ORDER_ID,
    ACCOUNT_ID,
    BANK_TO,
    ACCOUNT_TO,
    AMOUNT,
    

    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)

FROM
(
    SELECT

        TRIM(t.$1::TEXT, '"') AS ORDER_ID,
        TRIM(t.$2::TEXT, '"') AS ACCOUNT_ID,
        TRIM(t.$3::TEXT, '"') AS BANK_TO,
        TRIM(t.$4::TEXT, '"') AS ACCOUNT_TO,
        TRIM(t.$5::TEXT, '"') AS AMOUNT,

        METADATA$FILENAME AS _STG_FILE_NAME,
        METADATA$FILE_LAST_MODIFIED AS _STG_FILE_LOAD_TS,
        METADATA$FILE_CONTENT_KEY AS _STG_FILE_MD5,
        CURRENT_TIMESTAMP AS _COPY_DATA_TS

    FROM @STAGE_CSV
    (
        FILE_FORMAT => 'CSV1',
        PATTERN => '.*order.*csv'
    ) AS t
);


/* ============================================================
   STEP 3: CREATE STREAM ON STAGING TABLE
   ============================================================ */

CREATE OR REPLACE STREAM STAGING_LAYER.ORDERS_SCH_STM
ON TABLE STAGING_LAYER.ORDERS;


Select *from STAGING_LAYER.ORDERS_SCH_STM

/* ============================================================
   STEP 4: CREATE CLEAN LAYER
   ============================================================ */

CREATE OR REPLACE TABLE CLEAN_SCH.ORDERS
(
    ORDER_ID       NUMBER,
    ACCOUNT_ID     NUMBER,

    BANK_TO        VARCHAR,
    ACCOUNT_TO     NUMBER,

    AMOUNT         NUMBER(15,2),
    K_SYMBOL       VARCHAR,

    ROW_HASH       VARCHAR,

    _STG_FILE_NAME      VARCHAR,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       VARCHAR,
    _COPY_DATA_TS       TIMESTAMP
);


/* ============================================================
   STEP 5: MERGE STREAM DATA INTO CLEAN_LAYER
   ============================================================ */

MERGE INTO CLEAN_SCH.ORDERS AS TARGET

USING
(
    SELECT

        TRY_TO_NUMBER(ORDER_ID) AS ORDER_ID,
        TRY_TO_NUMBER(ACCOUNT_ID) AS ACCOUNT_ID,

        NULLIF(TRIM(BANK_TO), '') AS BANK_TO,

        TRY_TO_NUMBER(
            NULLIF(TRIM(ACCOUNT_TO), '')
        ) AS ACCOUNT_TO,

        TRY_TO_NUMBER(
            NULLIF(TRIM(AMOUNT), '')
        ) AS AMOUNT,


        SHA2(
            CONCAT_WS(
                '|',
                COALESCE(ORDER_ID, ''),
                COALESCE(ACCOUNT_ID, ''),
                COALESCE(BANK_TO, ''),
                COALESCE(ACCOUNT_TO, ''),
                COALESCE(AMOUNT, '')
                
            ),
            256
        ) AS ROW_HASH,

        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS

    FROM STAGING_LAYER.ORDERS_SCH_STM

    WHERE METADATA$ACTION = 'INSERT'

) AS SOURCE

ON TARGET.ORDER_ID = SOURCE.ORDER_ID


WHEN MATCHED
     AND TARGET.ROW_HASH <> SOURCE.ROW_HASH

THEN UPDATE SET

    TARGET.ACCOUNT_ID = SOURCE.ACCOUNT_ID,
    TARGET.BANK_TO = SOURCE.BANK_TO,
    TARGET.ACCOUNT_TO = SOURCE.ACCOUNT_TO,
    TARGET.AMOUNT = SOURCE.AMOUNT,
    TARGET.ROW_HASH = SOURCE.ROW_HASH,

    TARGET._STG_FILE_NAME = SOURCE._STG_FILE_NAME,
    TARGET._STG_FILE_LOAD_TS = SOURCE._STG_FILE_LOAD_TS,
    TARGET._STG_FILE_MD5 = SOURCE._STG_FILE_MD5,
    TARGET._COPY_DATA_TS = SOURCE._COPY_DATA_TS


WHEN NOT MATCHED THEN

INSERT
(
    ORDER_ID,
    ACCOUNT_ID,
    BANK_TO,
    ACCOUNT_TO,
    AMOUNT,
    ROW_HASH,

    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)

VALUES
(
    SOURCE.ORDER_ID,
    SOURCE.ACCOUNT_ID,
    SOURCE.BANK_TO,
    SOURCE.ACCOUNT_TO,
    SOURCE.AMOUNT,
    SOURCE.ROW_HASH,

    SOURCE._STG_FILE_NAME,
    SOURCE._STG_FILE_LOAD_TS,
    SOURCE._STG_FILE_MD5,
    SOURCE._COPY_DATA_TS
);


/* ============================================================
   STEP 6: CREATE FACT_ORDERS IN CONSUMPTION LAYER
   ============================================================ */

CREATE OR REPLACE TABLE CONSUMPATION_SCH.FACT_ORDERS
(
    ORDER_DIM_KEY   NUMBER AUTOINCREMENT,

    ORDER_ID        NUMBER,
    ACCOUNT_KEY     NUMBER,
    ACCOUNT_ID      NUMBER,

    BANK_TO         VARCHAR,
    ACCOUNT_TO      NUMBER,

    AMOUNT          NUMBER(15,2),

    ROW_HASH        VARCHAR,

    _STG_FILE_NAME      VARCHAR,
    _STG_FILE_LOAD_TS   TIMESTAMP,
    _STG_FILE_MD5       VARCHAR,
    _COPY_DATA_TS       TIMESTAMP
);


/* ============================================================
   STEP 7: MERGE CLEAN DATA INTO FACT_ORDERS
   ============================================================ */

MERGE INTO CONSUMPATION_SCH.FACT_ORDERS AS TARGET

USING
(
    SELECT

        C.ORDER_ID,

        A.ACCOUNT_DIM_KEY,
        C.ACCOUNT_ID,

        C.BANK_TO,
        C.ACCOUNT_TO,

        C.AMOUNT,

        C.ROW_HASH,

        C._STG_FILE_NAME,
        C._STG_FILE_LOAD_TS,
        C._STG_FILE_MD5,
        C._COPY_DATA_TS

    FROM CLEAN_SCH.ORDERS C

    LEFT JOIN CONSUMPATION_SCH.DIM_ACCOUNT A

        ON A.ACCOUNT_ID = C.ACCOUNT_ID

) AS SOURCE

ON TARGET.ORDER_ID = SOURCE.ORDER_ID


WHEN MATCHED
     AND TARGET.ROW_HASH <> SOURCE.ROW_HASH

THEN UPDATE SET

    TARGET.ACCOUNT_KEY = SOURCE.ACCOUNT_DIM_KEY,
    TARGET.ACCOUNT_ID = SOURCE.ACCOUNT_ID,

    TARGET.BANK_TO = SOURCE.BANK_TO,
    TARGET.ACCOUNT_TO = SOURCE.ACCOUNT_TO,

    TARGET.AMOUNT = SOURCE.AMOUNT,

    TARGET.ROW_HASH = SOURCE.ROW_HASH,

    TARGET._STG_FILE_NAME = SOURCE._STG_FILE_NAME,
    TARGET._STG_FILE_LOAD_TS = SOURCE._STG_FILE_LOAD_TS,
    TARGET._STG_FILE_MD5 = SOURCE._STG_FILE_MD5,
    TARGET._COPY_DATA_TS = SOURCE._COPY_DATA_TS


WHEN NOT MATCHED THEN

INSERT
(
    ORDER_ID,
    ACCOUNT_KEY,
    ACCOUNT_ID,

    BANK_TO,
    ACCOUNT_TO,

    AMOUNT,
    ROW_HASH,

    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)

VALUES
(
    SOURCE.ORDER_ID,
    SOURCE.ACCOUNT_DIM_KEY,
    SOURCE.ACCOUNT_ID,

    SOURCE.BANK_TO,
    SOURCE.ACCOUNT_TO,

    SOURCE.AMOUNT,
    SOURCE.ROW_HASH,

    SOURCE._STG_FILE_NAME,
    SOURCE._STG_FILE_LOAD_TS,
    SOURCE._STG_FILE_MD5,
    SOURCE._COPY_DATA_TS
);


