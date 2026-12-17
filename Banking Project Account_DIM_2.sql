------------------ Need to create the Staging Layer ---------- 

USE database BANKING;
USE SCHEMA STAGING_LAYER;


-------------------- Creating staging tables for all the tables ------------------------------- 

create or replace table STAGING_LAYER.account (
    account_id text,
    district_id text,
    frequency text,
    date  DATE,
    account_type text,
    -- audit columns for tracking & debugging
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
)
comment = 'This is the Account stage/raw table where data will be copied from internal stage using copy command. This is as-is data represetation from the source accounts. All the columns are text data type except the audit columns that are added for traceability.'

CREATE Or replace STREAM STM_account
on TABLE STAGING_LAYER.account
Comment = 'This is streming table it will help us to create the CDC mechanism'

COPY INTO STAGING_LAYER.account (
    account_id,
    district_id,
    frequency,
    date,
    account_type,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        t.$1::TEXT AS account_id,
        t.$2::TEXT AS district_id,
        t.$3::TEXT AS frequency,
        TO_DATE(t.$4::TEXT, 'YYMMDD') AS date,
        t.$5::TEXT AS account_type,
        METADATA$FILENAME AS _stg_file_name,
        METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts,
        METADATA$FILE_CONTENT_KEY AS _stg_file_md5,
        CURRENT_TIMESTAMP AS _copy_data_ts
    FROM @STAGE_CSV (
        FILE_FORMAT => 'CSV1',
        PATTERN => '.*account 1\.csv'
    ) t
);


Select *from STAGING_LAYER.account


---- Create Schema Clean_SCH
Create schema consumpation_SCH

CREATE OR REPLACE TABLE consumpation_SCH.DIM_ACCOUNT (
    ACCOUNT_DIM_KEY NUMBER AUTOINCREMENT,
    ACCOUNT_ID NUMBER,
    DISTRICT_ID NUMBER,
    FREQUENCY VARCHAR,
    ACCOUNT_DATE DATE,
    ACCOUNT_TYPE VARCHAR,
    _STG_FILE_NAME VARCHAR,
    _STG_FILE_LOAD_TS TIMESTAMP,
    _STG_FILE_MD5 VARCHAR,
    _COPY_DATA_TS TIMESTAMP
);

Select *from STAGING_LAYER.STM_account

----------- Copy the data using merge operator ------------

MERGE INTO CONSUMPATION_SCH.DIM_ACCOUNT AS TARGET
USING
(
    SELECT
        account_id,
        district_id,
        frequency,
        date as account_date,
        account_type,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts,
        METADATA$ACTION,
        METADATA$ISUPDATE
    FROM STAGING_LAYER.STM_ACCOUNT
    WHERE METADATA$ACTION = 'INSERT'
) AS SOURCE

ON TARGET.ACCOUNT_ID = TRY_TO_NUMBER(SOURCE.account_id)

WHEN MATCHED THEN
    UPDATE SET
        TARGET.DISTRICT_ID        = TRY_TO_NUMBER(SOURCE.district_id),
        TARGET.FREQUENCY          = SOURCE.frequency,
        TARGET.ACCOUNT_DATE       = SOURCE.account_date,
        TARGET.ACCOUNT_TYPE       = SOURCE.account_type,
        TARGET._STG_FILE_NAME     = SOURCE._stg_file_name,
        TARGET._STG_FILE_LOAD_TS  = SOURCE._stg_file_load_ts,
        TARGET._STG_FILE_MD5      = SOURCE._stg_file_md5,
        TARGET._COPY_DATA_TS      = SOURCE._copy_data_ts

WHEN NOT MATCHED THEN
    INSERT
    (
        ACCOUNT_ID,
        DISTRICT_ID,
        FREQUENCY,
        ACCOUNT_DATE,
        ACCOUNT_TYPE,
        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS
    )
    VALUES
    (
        TRY_TO_NUMBER(SOURCE.account_id),
        TRY_TO_NUMBER(SOURCE.district_id),
        SOURCE.frequency,
        SOURCE.account_date,
        SOURCE.account_type,
        SOURCE._stg_file_name,
        SOURCE._stg_file_load_ts,
        SOURCE._stg_file_md5,
        SOURCE._copy_data_ts
    );


    Select *from CONSUMPATION_SCH.DIM_ACCOUNT