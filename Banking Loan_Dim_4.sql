USE database BANKING;
USE SCHEMA STAGING_LAYER;

select *from STAGING_LAYER.disp

Create or replace table STAGING_LAYER.Loan 
(
     loan_id text,
     account_id text,
     date text,
     amount varchar,
     duration varchar,
     payments varchar,
     Status text,
     _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
)
Comment =' This is the Loan table';


CREATE or replace STREAM LOAN_SCH_STM
ON TABLE 
STAGING_LAYER.loan

Select *from LOAN_SCH_STM

COPY INTO STAGING_LAYER.LOAN
(
    loan_id,
    account_id,
    date,
    amount,
    duration,
    payments,
    Status,
    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)
FROM
(
   Select 
     t.$1::text as loan_id,
     t.$2::TEXT as account_id, 
     TO_DATE(t.$3::TEXT, 'YYMMDD') as Date,
     t.$4::NUMBER as amount,
     t.$5::NUMBER as duration,
     t.$6::NUMBER as payments,
     t.$7::TEXT as Status,
     METADATA$FILENAME as _stg_file_name,
     METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts, 
     METADATA$FILE_CONTENT_KEY AS _stg_file_md5, 
     CURRENT_TIMESTAMP AS _copy_data_ts 
from 
      @STAGE_CSV      
      (FILE_FORMAT => 'CSV2', PATTERN => '.*loan 1\.csv' ) AS t
);

Select *from STAGING_LAYER.LOAN

CREATE OR REPLACE TABLE consumpation_SCH.DIM_LOAN
(
    LOAN_DIM_KEY NUMBER AUTOINCREMENT,
    loan_id NUMBER,
    account_id NUMBER,
    Loan_Date date,
    amount NUMBER,
    DURATION NUMBER,
    PAYMENTS NUMBER,
    STATUS TEXT,
    _STG_FILE_NAME VARCHAR,
    _STG_FILE_LOAD_TS TIMESTAMP,
    _STG_FILE_MD5 VARCHAR,
    _COPY_DATA_TS TIMESTAMP
);

MERGE INTO consumpation_SCH.DIM_LOAN  AS TARGET
USING 
(
    SELECT *
    FROM LOAN_SCH_STM
    WHERE METADATA$ACTION = 'INSERT'
) AS SOURCE

ON TARGET.LOAN_ID = TRY_TO_NUMBER(SOURCE.LOAN_ID)

WHEN MATCHED THEN
    UPDATE SET
        TARGET.account_id        = TRY_TO_NUMBER(SOURCE.account_id),
        TARGET.Loan_Date       = SOURCE.Date,
        TARGET.Amount         = TRY_TO_NUMBER(SOURCE.Amount),
        TARGET.DURATION     = TRY_TO_NUMBER(SOURCE.DURATION),
        TARGET.PAYMENTS    = TRY_TO_NUMBER(SOURCE.PAYMENTS),
        TARGET.STATUS     = SOURCE.STATUS,
        TARGET._STG_FILE_NAME   = SOURCE._STG_FILE_NAME,
        TARGET._STG_FILE_LOAD_TS = SOURCE._STG_FILE_LOAD_TS,
        TARGET._STG_FILE_MD5    = SOURCE._STG_FILE_MD5,
        TARGET._COPY_DATA_TS    = SOURCE._COPY_DATA_TS

WHEN NOT MATCHED THEN
    INSERT
    (
        LOAN_ID,
        account_id,
        Loan_Date,
        Amount,
        DURATION,
        PAYMENTS,
        STATUS,
        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS
    )
    VALUES
    (
        TRY_TO_NUMBER(SOURCE.LOAN_ID),
        TRY_TO_NUMBER(SOURCE.account_id),
        TRY_TO_DATE(SOURCE.Date),
        TRY_TO_NUMBER(SOURCE.Amount),
        TRY_TO_NUMBER(SOURCE.DURATION),
        TRY_TO_NUMBER(SOURCE.PAYMENTS),
        SOURCE.STATUS,
        SOURCE._STG_FILE_NAME,
        SOURCE._STG_FILE_LOAD_TS,
        SOURCE._STG_FILE_MD5,
        SOURCE._COPY_DATA_TS
    );
    

    
SELECT *from CONSUMPATION_SCH.DIM_LOAN