-- 1. Who may read what. Groups are account groups.
GRANT USE CATALOG ON CATALOG kirana_dev TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kirana_dev.gold TO `analysts`;
GRANT USE SCHEMA ON SCHEMA kirana_dev.silver TO `analysts`;
GRANT SELECT ON TABLE kirana_dev.silver.customers TO `analysts`;      -- emails are masked below

-- 2. Mark personal data. 'pii' must exist as a governed tag.
ALTER TABLE kirana_dev.silver.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE kirana_dev.silver.customers ALTER COLUMN name  SET TAGS ('pii' = 'name');

-- 3. One policy for the whole catalog
CREATE OR REPLACE FUNCTION kirana_dev.governance.redact(v STRING) RETURNS STRING RETURN '[REDACTED]';
CREATE POLICY mask_pii ON CATALOG kirana_dev
COMMENT 'Redact personal data for everyone except approved readers'
COLUMN MASK kirana_dev.governance.redact
TO `account users` EXCEPT `pii-readers`
FOR TABLES MATCH COLUMNS has_tag('pii') AS c ON COLUMN c;

-- 4. Acceptance, run as the test user: only [REDACTED]
SELECT DISTINCT email FROM kirana_dev.silver.customers;
