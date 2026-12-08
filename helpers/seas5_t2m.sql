-- Table for the `seas5_t2m` dataset (SEAS5 2 m temperature, ensemble mean).
--
-- The pipeline's write role cannot create tables in the `public` schema, so
-- this has to be run once per database by a role that can, before the first
-- `seas5_t2m` run. The CREATE TABLE statement is the one the code generates
-- (`dataset_table` in src/utils/database_utils.py). A test keeps the two the same.
--
-- Usage: psql ... -v write_role=<pipeline write role> -f helpers/seas5_t2m.sql

CREATE TABLE public.seas5_t2m (
	iso3 CHAR(3), 
	pcode VARCHAR, 
	valid_date DATE, 
	issued_date DATE, 
	leadtime INTEGER, 
	adm_level INTEGER, 
	mean REAL, 
	median REAL, 
	min REAL, 
	max REAL, 
	count INTEGER, 
	sum REAL, 
	std REAL, 
	CONSTRAINT seas5_t2m_valid_date_leadtime_pcode_key UNIQUE NULLS NOT DISTINCT (valid_date, pcode, leadtime), 
	CONSTRAINT check_min_max CHECK (min <= max), 
	CONSTRAINT check_mean CHECK (mean between min AND max), 
	CONSTRAINT check_median CHECK (median between min AND max), 
	CONSTRAINT check_std CHECK (std >= 0), 
	CONSTRAINT check_count CHECK (count >= 0), 
	CONSTRAINT check_adm_level CHECK (adm_level between 0 AND 4), 
	CONSTRAINT check_iso3 CHECK (iso3 ~ '^[A-Z]{3}$'), 
	CONSTRAINT check_leadtime_betwen_0_6 CHECK (leadtime between 0 AND 6), 
	CONSTRAINT check_valid_date CHECK (valid_date >= issued_date), 
	CONSTRAINT check_leadtime_equals_months_diff CHECK (leadtime = EXTRACT(YEAR FROM AGE(valid_date, issued_date)) * 12 +EXTRACT(MONTH FROM AGE(valid_date, issued_date)))
);

-- The same privileges the write role has on `seas5`
GRANT INSERT, UPDATE ON public.seas5_t2m TO :"write_role";
