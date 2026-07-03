# HR Analytics Dashboard
An end-to-end HR analytics project that models synthetic workforce data in Snowflake using SQL and CTEs, performs exploratory data analysis (EDA), and delivers interactive hiring, turnover, and retention dashboards in Looker Studio.

# Overview
- **Extracted** and structured synthetic HR data with key workforce attributes for analysis
- **Transformed** and validated datasets in Snowflake SQL to ensure analytical consistency
- **Loaded** curated data into Looker Studio to build interactive workforce dashboards
- **Performed exploratory data analysis (EDA)** to uncover patterns in hiring, turnover, tenure, and employee sentiment

# Architecture
<img width="800" height="500" alt="ETL Pipeline and EDA Process" src="https://github.com/user-attachments/assets/cc32f3b8-a95e-4c87-bcef-cf149adb0967" />

# Pipeline Flow
- **Extract:** Generate and structure synthetic HR data with workforce attributes (demographics, hiring, tenure, exit feedback)
- **Transform:** Clean, standardize, and model data in Snowflake using SQL and CTEs for analytical consistency
- **Load**: Store curated datasets in Snowflake tables for reporting and analysis
- **Validate:** Perform data quality checks to ensure completeness and accuracy
- **EDA:** Conduct exploratory data analysis to identify patterns in hiring, turnover, tenure, and sentiment
- **Visualize:** Connect Snowflake to Looker Studio to build an interactive HR dashboard

# Prerequisites
- Snowflake account with SQL access
- Google / Looker Studio account
- SQL knowledge for data modeling

# Quick Start
## 1. Prepare Dataset
<img width="178" height="41" alt="Excel files" src="https://github.com/user-attachments/assets/a1c0c60c-6a66-4b90-bc70-ce2639552fff" />
## 2. Load & Transform:
- This section shows the SQL pipeline used to preprocess synthetic HR data, build analytical views, generate tenure calculations, create a master calendar, and perform exit survey sentiment analysis using Snowflake Cortex.

### Data Information

| Column Name           | Description                                                                 |
|-----------------------|-----------------------------------------------------------------------------|
| ORIGINAL_HIRE_DATE     | The date when the employee was first hired.                                 |
| LAST_HIRE_DATE         | The date when the employee transferred to another position/department, or same as ORIGINAL_HIRE_DATE if no transfer occurred. |
| SYN_CLIENT_NAME        | Synthetic (fake) name of the employee's client.                             |
| SYN_EMPLOYEE_ID        | Synthetic (fake) employee ID.                                               |

-- =====================================================================
-- TURNOVER DASHBOARD PIPELINE  —  BigQuery (GoogleSQL) version
-- Rewritten from Snowflake to run in the FREE BigQuery SANDBOX (no billing).
--
-- WHY THIS LOOKS DIFFERENT FROM YOUR SNOWFLAKE SCRIPT:
--   The sandbox blocks DML (UPDATE / INSERT / DELETE / MERGE) and in-place
--   ALTER ... ADD COLUMN. So every "change the data" step is rewritten as a
--   CREATE TABLE AS SELECT (a fresh table) or folded into a VIEW. Same result,
--   no billing required.
--
-- BEFORE YOU RUN — adjust these names to match YOUR project:
--   Project : looker-studio-501021
--   Dataset : Headcount
--   Raw employee upload : Headcount.Employee_Data
--   Raw exit survey     : Headcount.Exit_Survey
--
-- TWO THINGS I COULDN'T CARRY OVER 1:1 (see notes lower down):
--   1) SNOWFLAKE.CORTEX.SENTIMENT()  -> no free equivalent in the sandbox.
--   2) Sandbox tables/views auto-expire after 60 days (just re-run the script).
-- =====================================================================


-- =====================================================================
-- STEP 1 — CLEAN BASE TABLE  (replaces your ALTER ADD COLUMN + UPDATE)
-- ---------------------------------------------------------------------
-- Snowflake did:
--     ALTER TABLE ... ADD COLUMN COUNTRY STRING;
--     UPDATE ... SET YEAR(ORIGINAL_HIRE_DATE_CLEANED)=2020 WHERE YEAR<=2020;
-- Both are DML/ALTER -> blocked. We bake both into one CTAS instead.
--
-- NOTE ON DATA TYPES: this assumes ORIGINAL_HIRE_DATE_CLEANED is a DATE.
--   If auto-detect loaded your dates as STRING (e.g. "03/15/2021"), wrap them:
--     PARSE_DATE('%m/%d/%Y', ORIGINAL_HIRE_DATE_CLEANED)
--   and do the same anywhere EXTRACT()/DATE_DIFF() is used on a date.
--
-- NOTE ON COUNTRY: if your uploaded table ALREADY has a COUNTRY column,
--   delete the "CAST(NULL AS STRING) AS COUNTRY" line to avoid a duplicate.
-- =====================================================================

-- ====== ADD COUNTRY COLUMN ====== ----
ALTER TABLE TURNOVER_DASHBOARD.PUBLIC.SYNTHETIC_EMPLOYEE_DATA
ADD COLUMN COUNTRY STRING;

CREATE OR REPLACE TABLE `looker-studio-501021.Headcount.Employee_Data_Clean` AS
SELECT
  * EXCEPT (ORIGINAL_HIRE_DATE_CLEANED),
  -- floor the year at 2020, keep month/day (2016-03-10 -> 2020-03-10)
  CASE
    WHEN EXTRACT(YEAR FROM ORIGINAL_HIRE_DATE_CLEANED) <= 2020
      THEN DATE(
             2020,
             EXTRACT(MONTH FROM ORIGINAL_HIRE_DATE_CLEANED),
             EXTRACT(DAY   FROM ORIGINAL_HIRE_DATE_CLEANED)
           )
    ELSE ORIGINAL_HIRE_DATE_CLEANED
  END AS ORIGINAL_HIRE_DATE_CLEANED,
FROM `looker-studio-501021.Headcount.Employee_Data`;
-- edit the date because there were many old hires with 1900 formats


-- =====================================================================
-- STEP 2 — SELECTED / FILTERED EMPLOYEES  (= your EMPLOYEE_DATA view)
-- =====================================================================
CREATE OR REPLACE VIEW `looker-studio-501021.Headcount.Employee_Data_Selected` AS
WITH temp AS (
  SELECT
    SYN_CLIENT_NAME, SYN_COMPANY_GROUP, CITY, STATE, COUNTRY, SYN_EMPLOYEE_ID,
    EMPLOYER_ID              AS SYN_EMPLOYER_ID,
    SYN_LOCATION_CODE, POSITION_CODE_HOME, POSITION_HOME,
    EE_TYPE_CODE, EE_TYPE, EE_TYPE_CLASS_CODE, EE_TYPE_CLASS,
    EE_STATUS_CODE, EE_STATUS,
    SYNTHETIC_EMPLOYEE_NAME  AS SYN_EMPLOYEE_NAME,
    ORIGINAL_HIRE_DATE, OLD_POSITION, LAST_HIRE_DATE, NEW_POSITION,
    EE_TERMINATION_DATE, TERMINATION_REASON, EMPLOYEE_POSITION,
    POSITION_CODE_HOME_COM,
    SYN_LOCATION_HOME_CODE   AS SYN_FACILITY_HOME,
    TERMINATION_TYPE
  FROM `looker-studio-501021.Headcount.Employee_Data_Clean`
  WHERE ORIGINAL_HIRE_DATE >= DATE '2020-01-01'   -- was '01/01/2020'
)
SELECT *
FROM temp
WHERE (EE_STATUS_CODE = 'A' AND EE_TERMINATION_DATE IS NULL)
   OR (EE_STATUS_CODE = 'L')
   OR (EE_STATUS_CODE = 'T' AND EE_TERMINATION_DATE IS NOT NULL);


-- quick test (unchanged logic)
-- SELECT * FROM `looker-studio-501021.Headcount.Employee_Data_Selected`
-- WHERE SYN_EMPLOYEE_NAME LIKE '%Chelsea Krueger%';


-- =====================================================================
-- STEP 3 — TENURE + MONTHLY CENSUS  (= EMPLOYEE_DATA_WT_TENURE_CAL)
-- ---------------------------------------------------------------------
-- Snowflake -> BigQuery function map used below:
--   DATEDIFF(DAY,a,b)              -> DATE_DIFF(b, a, DAY)     (args swap!)
--   DATEDIFF(month,a,b)           -> DATE_DIFF(b, a, MONTH)
--   DATEADD(month,n,d)            -> DATE_ADD(d, INTERVAL n MONTH)
--   DATEADD(DAY,-30,CURRENT_DATE) -> DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
--   TO_CHAR(d,'YYYY-MM')          -> FORMAT_DATE('%Y-%m', d)
--   DATE_TRUNC('MONTH', d)        -> DATE_TRUNC(d, MONTH)      (args swap!)
--   FLATTEN(ARRAY_GENERATE_RANGE) -> UNNEST(GENERATE_ARRAY(...))
--   TABLE(...) g ... g.VALUE      -> UNNEST(...) AS g ... g
-- =====================================================================
CREATE OR REPLACE VIEW `looker-studio-501021.Headcount.Employee_Data_WT_Tenure_Cal` AS
WITH temp AS (
  SELECT
    SYN_CLIENT_NAME, SYN_COMPANY_GROUP, CITY, STATE, COUNTRY, SYN_EMPLOYEE_ID,
    SYN_EMPLOYER_ID, SYN_LOCATION_CODE, POSITION_CODE_HOME, POSITION_HOME,
    EE_TYPE_CODE, EE_TYPE, EE_TYPE_CLASS_CODE, EE_TYPE_CLASS,
    EE_STATUS_CODE, EE_STATUS, SYN_EMPLOYEE_NAME,
    ORIGINAL_HIRE_DATE, LAST_HIRE_DATE,
    CASE WHEN ORIGINAL_HIRE_DATE <> LAST_HIRE_DATE
         THEN LAST_HIRE_DATE ELSE NULL END              AS TRANSFERRED_DATE,
    NEW_POSITION,
    CASE WHEN ORIGINAL_HIRE_DATE = LAST_HIRE_DATE
         THEN ORIGINAL_HIRE_DATE ELSE NULL END          AS AS_IS_ORIGINAL_HIRE_DATE,
    OLD_POSITION, EE_TERMINATION_DATE, TERMINATION_REASON,
    EMPLOYEE_POSITION, POSITION_CODE_HOME_COM, SYN_FACILITY_HOME, TERMINATION_TYPE
  FROM `looker-studio-501021.Headcount.Employee_Data_Selected`
),
tenure_calculation AS (
  SELECT *,
    CASE
      WHEN EE_TERMINATION_DATE IS NULL AND AS_IS_ORIGINAL_HIRE_DATE IS NOT NULL
        THEN DATE_DIFF(CURRENT_DATE(), AS_IS_ORIGINAL_HIRE_DATE, DAY) / 365
      WHEN EE_TERMINATION_DATE IS NULL AND AS_IS_ORIGINAL_HIRE_DATE IS NULL
        THEN DATE_DIFF(CURRENT_DATE(), TRANSFERRED_DATE, DAY) / 365
      ELSE NULL
    END AS ACTIVE_TENURE_IN_YEARS,
    CASE
      WHEN EE_TERMINATION_DATE IS NOT NULL AND AS_IS_ORIGINAL_HIRE_DATE IS NOT NULL
        THEN DATE_DIFF(EE_TERMINATION_DATE, AS_IS_ORIGINAL_HIRE_DATE, DAY) / 365
      WHEN EE_TERMINATION_DATE IS NOT NULL AND AS_IS_ORIGINAL_HIRE_DATE IS NULL
        THEN DATE_DIFF(EE_TERMINATION_DATE, TRANSFERRED_DATE, DAY) / 365
      ELSE NULL
    END AS TERMED_TENURE_IN_YEARS
  FROM temp
),
static_head_count AS (
  SELECT COUNT(DISTINCT SYN_EMPLOYEE_NAME) AS HEADCOUNT
  FROM tenure_calculation
),
combine_headcount AS (
  SELECT a.*, t.HEADCOUNT
  FROM tenure_calculation a
  CROSS JOIN static_head_count t
),
hired_within_last_month AS (
  SELECT COUNT(DISTINCT SYN_EMPLOYEE_NAME) AS HIRED_WITHIN_LAST_MONTH
  FROM combine_headcount
  WHERE ORIGINAL_HIRE_DATE >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
),
combine AS (
  SELECT a.*,
         t.HIRED_WITHIN_LAST_MONTH,
         ROUND((t.HIRED_WITHIN_LAST_MONTH / a.HEADCOUNT) * 100, 2) AS HIRED_INCREASE
  FROM combine_headcount a
  CROSS JOIN hired_within_last_month t
),
-- one row per employee per month from hire month -> term month (or today)
master_calendar AS (
  SELECT DISTINCT
    e.SYN_EMPLOYEE_NAME,
    FORMAT_DATE('%Y-%m', DATE_ADD(e.ORIGINAL_HIRE_DATE, INTERVAL g MONTH)) AS YEAR_MONTH,
    EXTRACT(YEAR FROM DATE_ADD(e.ORIGINAL_HIRE_DATE, INTERVAL g MONTH))    AS CALENDAR_YEAR,
    DATE_TRUNC(DATE_ADD(e.ORIGINAL_HIRE_DATE, INTERVAL g MONTH), MONTH)    AS FULL_DATE
  FROM combine e
  CROSS JOIN UNNEST(GENERATE_ARRAY(
    0,
    DATE_DIFF(COALESCE(e.EE_TERMINATION_DATE, CURRENT_DATE()), e.ORIGINAL_HIRE_DATE, MONTH)
  )) AS g
),
flag AS (
  SELECT DISTINCT
    a.*,
    t.FULL_DATE,
    t.CALENDAR_YEAR,
    CASE
      WHEN a.EE_TERMINATION_DATE IS NULL
       AND DATE_TRUNC(a.ORIGINAL_HIRE_DATE, MONTH) = DATE_TRUNC(t.FULL_DATE, MONTH)
      THEN 1 ELSE 0
    END AS flag
  FROM combine a
  JOIN master_calendar t
    ON t.SYN_EMPLOYEE_NAME = a.SYN_EMPLOYEE_NAME
)
SELECT DISTINCT *,
  ROW_NUMBER() OVER (
    PARTITION BY SYN_EMPLOYEE_NAME, FULL_DATE
    ORDER BY SYN_EMPLOYEE_NAME, FULL_DATE
  ) AS DISTINCT_FLAG
FROM flag
QUALIFY DISTINCT_FLAG = 1;


-- test one person (fixed the stray ";" that was before WHERE in your script)
-- SELECT DISTINCT *
-- FROM `looker-studio-501021.Headcount.Employee_Data_WT_Tenure_Cal`
-- WHERE SYN_EMPLOYEE_NAME = 'Adam Jones'
-- ORDER BY FULL_DATE;


-- =====================================================================
-- STEP 4 — MASTER CALENDAR  (dates from 1980-01-01 to today)
-- ---------------------------------------------------------------------
-- Your Snowflake used WITH RECURSIVE. BigQuery has GENERATE_DATE_ARRAY,
-- which is simpler AND scans far less data (good for the free 1 TB/month).
-- Also: BigQuery CREATE VIEW does NOT take a (column list) after the name,
-- so the column names come from the SELECT aliases instead.
-- =====================================================================
CREATE OR REPLACE VIEW `looker-studio-501021.Headcount.Master_Calendar` AS
SELECT
  CALENDAR_DATE,
  EXTRACT(YEAR    FROM CALENDAR_DATE)                 AS CALENDAR_YEAR,
  EXTRACT(QUARTER FROM CALENDAR_DATE)                 AS CALENDAR_QUARTER,
  EXTRACT(MONTH   FROM CALENDAR_DATE)                 AS CALENDAR_MONTH,
  EXTRACT(DAY     FROM CALENDAR_DATE)                 AS CALENDAR_DAY,
  FORMAT_DATE('%Y-%m', CALENDAR_DATE)                 AS YEAR_MONTH,
  EXTRACT(WEEK    FROM CALENDAR_DATE)                 AS CALENDAR_WEEK,
  CASE WHEN EXTRACT(DAYOFWEEK FROM CALENDAR_DATE) IN (1, 7)  -- 1=Sun, 7=Sat
       THEN 'Weekend' ELSE 'Weekday' END              AS WEEKDAY_WEEKEND,
  FORMAT_DATE('%Y-%m-%d', CALENDAR_DATE)              AS CALENDAR_DATE_STR
FROM UNNEST(GENERATE_DATE_ARRAY(DATE '1980-01-01', CURRENT_DATE())) AS CALENDAR_DATE
ORDER BY CALENDAR_DATE;


-- =====================================================================
-- STEP 5 — EXIT SURVEY ANALYSIS  (semantic / reason breakdown)
-- ---------------------------------------------------------------------
-- Changes vs Snowflake:
--   * The name-masking UPDATE (Jessica -> supervisor) was DML -> blocked.
--     We apply the REGEXP_REPLACE INLINE in the view instead (no UPDATE).
--   * LATERAL SPLIT_TO_TABLE(col,';') f ... f.value
--         -> CROSS JOIN UNNEST(SPLIT(col,';')) AS reason_raw
--   * SNOWFLAKE.CORTEX.SENTIMENT(...) has NO free sandbox equivalent.
--     It's left as a NULL placeholder column — see the note under the file.
--   * ALTER ACCOUNT SET CORTEX_ENABLED_CROSS_REGION -> removed (no equivalent).
-- =====================================================================
CREATE OR REPLACE VIEW `looker-studio-501021.Headcount.Exit_Survey_Analysis` AS
WITH temp AS (
  SELECT DISTINCT
    ID, COMPLETION_DATE, EMAIL, SYN_COMPANY_NAME, LOCATION,
    SYN_FIRST_NAME, SYN_LAST_NAME, POSITION, SYN_SUPERVISOR_NAME,
    WHAT_IS_THE_REASON_THAT_MADE_YOU_DECIDE_TO_LEAVE,
    TRIM(reason_raw) AS REASON_TO_LEAVE,          -- one reason per row
    PLEASE_RATE_THE_LEADERSHIP_QUALITIES_OF_UPPER_MANAGEMENT_LOCAL_AND_CORPORATE,
    -- mask the supervisor's real name inline (was a separate UPDATE)
    REGEXP_REPLACE(COMMENTS_TO_QUESTION_12, r'(?i)\bjessica\b', 'supervisor')
      AS COMMENTS_TO_QUESTION_12,
    REASON, REASON_GROUP
  FROM `looker-studio-501021.Headcount.Exit_Survey`,
       UNNEST(SPLIT(WHAT_IS_THE_REASON_THAT_MADE_YOU_DECIDE_TO_LEAVE, ';')) AS reason_raw
),
scored AS (
  SELECT
    *,
    -- keyword sentiment: (# positive words) - (# negative words)
    (
      (SELECT COUNT(*) FROM UNNEST(
        ['good','great','excellent','happy','love','helpful','support',
         'positive','satisfied','appreciate','enjoy','respect','fair','flexible']) w
       WHERE REGEXP_CONTAINS(LOWER(COMMENTS_TO_QUESTION_12), CONCAT(r'\b', w)))
      -
      (SELECT COUNT(*) FROM UNNEST(
        ['bad','poor','terrible','unhappy','hate','toxic','negative','frustrat',
         'disappoint','rude','unfair','stress','micromanage','lack','worst','ignore']) w
       WHERE REGEXP_CONTAINS(LOWER(COMMENTS_TO_QUESTION_12), CONCAT(r'\b', w)))
    ) AS COMMENTS_SENTIMENT_SCORE
  FROM temp
)
SELECT
  *,
  CASE
    WHEN COMMENTS_SENTIMENT_SCORE > 0 THEN 'positive'
    WHEN COMMENTS_SENTIMENT_SCORE < 0 THEN 'negative'
    ELSE 'neutral'
  END AS COMMENTS_SENTIMENT_LABEL
FROM scored
WHERE LENGTH(REASON_TO_LEAVE) >= 1               -- drop empty reasons
ORDER BY SYN_FIRST_NAME, SYN_LAST_NAME;

-- SELECT * FROM `looker-studio-501021.Headcount.Exit_Survey_Analysis`;
