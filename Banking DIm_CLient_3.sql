CREATE OR REPLACE TABLE STAGING_LAYER.CLIENT (
    CLIENT_ID TEXT,
    BIRTH_NUMBER NUMBER,
    DISTRICT_ID TEXT,
    _STG_FILE_NAME TEXT,
    _STG_FILE_LOAD_TS TIMESTAMP,
    _STG_FILE_MD5 TEXT,
    _COPY_DATA_TS TIMESTAMP
);

CREATE STREAM STM_Client
on TABLE STAGING_LAYER.Client
Comment = 'This is streming table it will help us to create the CDC mechanism'


Copy into STAGING_LAYER.CLIENT
        (
        CLIENT_ID ,
        BIRTH_NUMBER ,
        DISTRICT_ID,
        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS
        )
        from 
        (
     Select 
     t.$1::text as client_id,
     t.$2::NUMBER as birth_number, 
     t.$3::text as district_id,
     METADATA$FILENAME as _stg_file_name,
     METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts, 
     METADATA$FILE_CONTENT_KEY AS _stg_file_md5, 
     CURRENT_TIMESTAMP AS _copy_data_ts 
from 
      @STAGE_CSV      
      (FILE_FORMAT => 'CSV2', PATTERN => '.*client 1\.csv' ) AS t
      );   --- client 1.csv



CREATE Or replace table Consumpation_SCH.Client_DIM 
(
ACCOUNT_CILENT_KEY NUMBER AUTOINCREMENT,
client_id NUMBER,
Birth_Number Number, 
District_id Number,
_stg_file_name TEXT,
_stg_file_load_ts TIMESTAMP,
_stg_file_md5 TEXT,
_copy_data_ts TIMESTAMP
)


MERGE INTO CONSUMPATION_SCH.CLIENT_DIM AS TARGET
USING 
(
    SELECT *
    FROM STAGING_LAYER.STM_CLIENT
    WHERE METADATA$ACTION = 'INSERT'
) AS SOURCE

ON TARGET.CLIENT_ID = TRY_TO_NUMBER(SOURCE.CLIENT_ID)

WHEN MATCHED THEN
    UPDATE SET
        TARGET.DISTRICT_ID       = TRY_TO_NUMBER(SOURCE.DISTRICT_ID),
        TARGET.BIRTH_NUMBER      = TRY_TO_NUMBER(SOURCE.BIRTH_NUMBER),
        TARGET._STG_FILE_NAME    = SOURCE._STG_FILE_NAME,
        TARGET._STG_FILE_LOAD_TS = SOURCE._STG_FILE_LOAD_TS,
        TARGET._STG_FILE_MD5     = SOURCE._STG_FILE_MD5,
        TARGET._COPY_DATA_TS     = SOURCE._COPY_DATA_TS

WHEN NOT MATCHED THEN
    INSERT
    (
        CLIENT_ID,
        BIRTH_NUMBER,
        DISTRICT_ID,
        _STG_FILE_NAME,
        _STG_FILE_LOAD_TS,
        _STG_FILE_MD5,
        _COPY_DATA_TS
    )
    VALUES
    (
        TRY_TO_NUMBER(SOURCE.CLIENT_ID),
        TRY_TO_NUMBER(SOURCE.BIRTH_NUMBER),
        TRY_TO_NUMBER(SOURCE.DISTRICT_ID),
        SOURCE._STG_FILE_NAME,
        SOURCE._STG_FILE_LOAD_TS,
        SOURCE._STG_FILE_MD5,
        SOURCE._COPY_DATA_TS
    );



Select *from CONSUMPATION_SCH.CLIENT_DIM