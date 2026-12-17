Create database Banking;
CREATE SCHEMA Staging_layer;

----- Create file format with delimiter of , ---- 

CREATE or replace File format CSV1 
Type = 'CSV'
SKIP_Header =1 
RECORD_DELIMITER='\n'
FIELD_DELIMITER=','

DESC File format CSV1

Create or replace Stage STAGE_CSV
File_format=CSV1

------ Account details --------------------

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
FROM @STAGE_CSV
    (FILE_FORMAT => 'CSV1',
     PATTERN => '.*account 1\.csv') AS t;




----disp_id,client_id,account_id,type ---- 
---- DISP_ID this is Comma delimiter---------

select 
        t.$1::text as disp_id,
        t.$2::text as client_id,
        t.$3::text as account_id,
        t.$4::text AS type,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
  FROM @STAGE_CSV
    (FILE_FORMAT => 'CSV1',
     PATTERN => '.*disp 1\.csv') AS t;

------------------------ THIS IS Distrcit Table ---------------- this is also comma delimiter

SELECT 
      t.$1::NUMBER AS district_id, 
      t.$2::TEXT AS district_name, 
      t.$3::TEXT AS region, 
      t.$4::NUMBER AS population, 
      t.$5::NUMBER AS municipalities_499, 
      t.$6::NUMBER AS municipalities_499_1999, 
      t.$7::NUMBER AS municipalities_2000_9999, 
      t.$8::NUMBER AS municipalities_10000_plus, 
      t.$9::NUMBER AS cities, t.$10::NUMBER(5,2) AS urban_inhabitants_percent,
      t.$11::NUMBER AS average_salary, 
      t.$12::NUMBER(3,2) AS unemployment_rate_1995, 
      t.$13::NUMBER(3,2) AS unemployment_rate_1996, 
      t.$14::NUMBER AS entrepreneurs_per_1000,
      t.$15::NUMBER AS crimes_1995, 
      t.$16::NUMBER AS crimes_1996, 
      METADATA$FILENAME AS _stg_file_name, 
      METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts, 
      METADATA$FILE_CONTENT_KEY AS _stg_file_md5, 
      CURRENT_TIMESTAMP AS _copy_data_ts 
      FROM @STAGE_CSV ( FILE_FORMAT => 'CSV1', PATTERN => '.*district 1\.csv' ) AS t;


-----order_id,account_id,Bank_to,account_to, amount ----- 

--- Order table -------- This is comma delimiter ---- 

Select 
      t.$1::text as order_id,
      t.$2::text as account_id,
      t.$3::text as Bank_to,
      t.$4::text as account_to, 
      t.$5::NUMBER as amount,
      METADATA$FILENAME as _stg_file_name,
      METADATA$FILE_LAST_MODIFIED AS _stg_file_load_ts, 
      METADATA$FILE_CONTENT_KEY AS _stg_file_md5, 
      CURRENT_TIMESTAMP AS _copy_data_ts 
      FROM @STAGE_CSV ( FILE_FORMAT => 'CSV1', PATTERN => '.*order 1\.csv' ) AS t;


-----------------Transaction delimite data ---------------- 

---- Columns - trans_id,account_id,Date,Type,operation,amount,balance,Purpose,bank,account_partern_id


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
     FROM @STAGE_CSV ( FILE_FORMAT => 'CSV1', PATTERN => '.*trnx_16 1\.csv' ) AS t;


-----Semicolon Delimite ------------------- 

CREATE OR REPLACE FILE FORMAT CSV2
TYPE = 'CSV'
SKIP_HEADER = 1
RECORD_DELIMITER = '\n'
FIELD_DELIMITER = ';'
FIELD_OPTIONALLY_ENCLOSED_BY = '"';


DESC File format CSV2

---- client table ------------------- 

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
      (FILE_FORMAT => 'CSV2', PATTERN => '.*client 1\.csv' ) AS t;   --- client 1.csv
      

------ Loan table -------------------------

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
      (FILE_FORMAT => 'CSV2', PATTERN => '.*loan 1\.csv' ) AS t;   --- loan 1 , client 1.csv
    

--------- CARD details ----------- 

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
      (FILE_FORMAT => 'CSV3', PATTERN => '.*card 1\.csv' ) AS t;


CREATE OR REPLACE FILE FORMAT CSV3
TYPE = 'CSV'
SKIP_HEADER = 1
RECORD_DELIMITER = '\n'
FIELD_DELIMITER = ';'
FIELD_OPTIONALLY_ENCLOSED_BY = none
DATE_FORMAT ='YY-MM-DD';

Desc FILE FORMAT CSV3




----- Do this whole procudure in single dynamic procudure (SP)





