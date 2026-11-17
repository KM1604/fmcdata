/*
Export file to "120. datagroup - fmcusa churches.csv"
NULL values must be blank, sist import treats NULL as str
*/

WITH email AS(
    SELECT 
        *,
        ROW_NUMBER() OVER (PARTITION BY ch_id ORDER BY ch_email.eff_date DESC) AS n
    FROM ch_email
),

phone AS(
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY ch_id ORDER BY eff_date DESC) AS n
    FROM ch_phone
),

mailing AS(
    SELECT 
        *,
        ROW_NUMBER() OVER (PARTITION BY ch_id ORDER BY eff_date DESC) AS n
    FROM ch_address
),

lead_pastor AS(
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY conferenceMegMac.church_id ORDER BY [date]) AS n
    FROM conferenceMegMac
    WHERE 1=1
        AND lead_pastor_yn = 'Y'
),

stat AS(
    SELECT 
        *,
        ROW_NUMBER() OVER (PARTITION BY ch_id ORDER BY eff_date DESC) AS n
    FROM ch_status
)

SELECT
    NULL AS id,
    NULL AS external_id,
    CASE 
        WHEN churches.church_num > 99999 THEN TRIM(STR(churches.church_num))
        ELSE CONCAT('0', TRIM(STR(churches.church_num)))
        END AS church_id_str,
    churches.church_num AS church_id_int,
    churches.church_name AS church_name,
    CONCAT(
        churches.church_name,
        ' (',
        CASE 
            WHEN churches.church_num > 99999 THEN TRIM(STR(churches.church_num))
            ELSE CONCAT('0', TRIM(STR(churches.church_num)))
        END,
        ')'
        ) AS church_name_and_id,
    email.ch_email AS church_email,
    phone.ch_phone AS church_phone,
    lead_pastor.minister_id AS lead_pastor_id,
    lead_pastor.minister_name AS lead_pastor_name,
    mailing.ch_add1 AS church_add_line_1,
    mailing.ch_add2 AS church_add_line_2,
    mailing.ch_city AS church_city,
    mailing.ch_state AS church_state,
    mailing.ch_postal AS church_postal_code,
    stat.ch_status AS church_status
FROM churches
LEFT JOIN email ON 1=1
    AND email.ch_id = churches.church_num
    AND email.n=1
LEFT JOIN phone ON 1=1
    AND phone.ch_id = churches.church_num
    AND phone.n=1
LEFT JOIN lead_pastor ON 1=1
    AND lead_pastor.church_id = churches.church_num
    AND lead_pastor.n=1
LEFT JOIN mailing ON 1=1
    AND mailing.ch_id = churches.church_num
    AND mailing.n=1
LEFT JOIN stat ON 1=1
    AND stat.ch_id = churches.church_num
    AND stat.n=1
WHERE 1=1
ORDER BY church_num ASC